/**
 * IP 归属地解析：三源加权投票。
 *
 * 实测结论（决定权重的原因）：
 * - ip-api、geojs 互相一致率高，权重 1；
 * - countries.dev 对同一批 IP 常给出与另外两源不同的国家（US 被判成 CA/SG），权重降到 0.5，
 *   使它无法单独推翻两家一致的结果，也无法在只有它自己时达到多数阈值。
 *
 * 单个节点多次归属失败后（node.gf 达到 SINGLE_SOURCE_AFTER_ROUNDS）降级为
 * 「任一源有结果即采纳」，达到 MAX_ATTEMPTS_PER_NODE 仍失败则放行测速、地区留空，
 * 避免节点永久滞留在待归属状态。
 */

import { GEO } from '../config.js';
import { fetchWithTimeout } from '../lib/net.js';

export const SOURCE_WEIGHTS = Object.freeze({
  'ip-api': 1,
  geojs: 1,
  'countries.dev': 0.5,
});

const CLOUDFLARE_PATTERN = /AS13335|cloudflare/i;

function normalizeCode(value) {
  const code = String(value ?? '').trim().toUpperCase();
  return /^[A-Z]{2}$/.test(code) && code !== 'UN' ? code : null;
}

async function queryIpApi(ips, { fetchImpl, timeoutMs }) {
  const out = { answers: new Map(), blocked: new Set(), status: 'ok' };
  try {
    const response = await fetchWithTimeout(
      `${GEO.ENDPOINTS.IP_API}?fields=status,message,country,countryCode,as,isp,org,query`,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(ips),
      },
      timeoutMs,
      fetchImpl
    );
    if (!response.ok) {
      out.status = response.status === 429 ? 'rate_limited' : 'error';
      return out;
    }
    const data = await response.json();
    if (!Array.isArray(data)) {
      out.status = 'error';
      return out;
    }
    const requested = new Set(ips);
    data.forEach((item, index) => {
      const ip = item && requested.has(item.query) ? item.query : ips[index];
      if (!ip || !item || item.status !== 'success') return;
      const provider = `${item.as || ''} ${item.isp || ''} ${item.org || ''}`;
      if (CLOUDFLARE_PATTERN.test(provider)) {
        out.blocked.add(ip);
        return;
      }
      const code = normalizeCode(item.countryCode);
      if (code) out.answers.set(ip, { code, name: item.country || '' });
    });
  } catch (error) {
    out.status = 'error';
  }
  return out;
}

async function queryCountriesDev(ips, { fetchImpl, timeoutMs }) {
  const out = { answers: new Map(), status: 'ok' };
  try {
    const response = await fetchWithTimeout(
      GEO.ENDPOINTS.COUNTRIES_DEV,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(ips),
      },
      timeoutMs,
      fetchImpl
    );
    if (!response.ok) {
      out.status = response.status === 429 ? 'rate_limited' : 'error';
      return out;
    }
    const data = await response.json();
    if (!Array.isArray(data)) {
      out.status = 'error';
      return out;
    }
    const requested = new Set(ips);
    for (const item of data) {
      const ip = item && item.ip;
      if (!ip || !requested.has(ip)) continue;
      const code = normalizeCode(item.countryCode);
      if (code) out.answers.set(ip, { code, name: (item.country && item.country.name) || '' });
    }
  } catch (error) {
    out.status = 'error';
  }
  return out;
}

async function queryGeoJs(ips, { fetchImpl, timeoutMs }) {
  const out = { answers: new Map(), status: 'ok' };
  try {
    const url = `${GEO.ENDPOINTS.GEOJS}${encodeURIComponent(ips.join(','))}`;
    const response = await fetchWithTimeout(url, {}, timeoutMs, fetchImpl);
    if (!response.ok) {
      out.status = response.status === 429 ? 'rate_limited' : 'error';
      return out;
    }
    const data = await response.json();
    const items = Array.isArray(data) ? data : [data];
    const requested = new Set(ips);
    for (const item of items) {
      const ip = item && item.ip;
      if (!ip || !requested.has(ip)) continue;
      const code = normalizeCode(item.country);
      if (code) out.answers.set(ip, { code, name: item.name || '' });
    }
  } catch (error) {
    out.status = 'error';
  }
  return out;
}

/**
 * 加权投票。answers 形如 [{ source, code, name }]。
 * 达到阈值且严格领先第二名才采纳；平票或权重不足返回 null。
 */
export function vote(answers, options = {}) {
  const {
    degraded = false,
    minMajority = GEO.MIN_WEIGHT_MAJORITY,
    minSingle = GEO.MIN_WEIGHT_SINGLE,
  } = options;

  const tally = new Map();
  for (const answer of answers || []) {
    const weight = SOURCE_WEIGHTS[answer?.source] ?? 0;
    const code = normalizeCode(answer?.code);
    if (!weight || !code) continue;
    const entry = tally.get(code) || { weight: 0, name: '' };
    entry.weight += weight;
    if (!entry.name && answer.name) entry.name = answer.name;
    tally.set(code, entry);
  }
  if (tally.size === 0) return null;

  const ranked = [...tally.entries()].sort(
    (left, right) => right[1].weight - left[1].weight || left[0].localeCompare(right[0])
  );
  const [code, top] = ranked[0];
  const runnerUp = ranked[1] ? ranked[1][1].weight : 0;
  const threshold = degraded ? minSingle : minMajority;

  if (top.weight < threshold || runnerUp >= top.weight) return null;
  return { code, name: top.name, weight: top.weight };
}

/** 查询一批 IP 的三源原始答案，不做投票（投票按节点各自的降级状态进行）。 */
export async function lookupBatch(ips, options = {}) {
  const { fetchImpl = fetch, timeoutMs = GEO.TIMEOUT_MS } = options;
  const [ipApi, countriesDev, geojs] = await Promise.all([
    queryIpApi(ips, { fetchImpl, timeoutMs }),
    queryCountriesDev(ips, { fetchImpl, timeoutMs }),
    queryGeoJs(ips, { fetchImpl, timeoutMs }),
  ]);

  const answers = new Map();
  for (const ip of ips) {
    const list = [];
    const primary = ipApi.answers.get(ip);
    if (primary) list.push({ source: 'ip-api', ...primary });
    const secondary = geojs.answers.get(ip);
    if (secondary) list.push({ source: 'geojs', ...secondary });
    const tertiary = countriesDev.answers.get(ip);
    if (tertiary) list.push({ source: 'countries.dev', ...tertiary });
    answers.set(ip, list);
  }

  const statuses = {
    'ip-api': ipApi.status,
    'countries.dev': countriesDev.status,
    geojs: geojs.status,
  };
  const totalFailure = ipApi.blocked.size === 0 && Object.values(statuses).every(status => status !== 'ok');

  return { answers, blocked: ipApi.blocked, statuses, totalFailure };
}

// 源整体故障后的冷却（实例内状态）：避免每轮 cron 都去打已经挂掉的三个接口。
let cooldownUntil = 0;

export function isCoolingDown(now) {
  return now < cooldownUntil;
}

export function noteSourceFailure(now) {
  cooldownUntil = now + GEO.FAILURE_COOLDOWN_MS;
}

export function resetSourceFailure() {
  cooldownUntil = 0;
}

export function resetGeoRuntime() {
  cooldownUntil = 0;
}
