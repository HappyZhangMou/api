/**
 * 节点模型与状态文档。
 *
 * 状态文档是 KV 里的单个 JSON：
 *   { version, upstreamHash, lastUpstreamAt, updatedAt, nodes: { "1.2.3.4:443": node } }
 *
 * 节点生命周期：
 *   new（待归属） → geo（待测速） → done（已测速，可输出）
 *                              ↘ skip（Cloudflare / 中国大陆 / 连续失败，不再处理）
 *
 * 输出行格式：1.2.3.4:443#US美国|211.0MB/s（无地区时省略 #地区）。
 */

import { LIMITS, SPEED } from '../config.js';
import { countryCodeOf, formatRegion } from '../lib/countries.js';
import { formatMbps } from '../lib/format.js';
import { parseEndpoint } from '../lib/ip.js';

export const STATUS = Object.freeze({ NEW: 'new', GEO: 'geo', DONE: 'done', SKIP: 'skip' });
export const SKIP_REASON = Object.freeze({ CLOUDFLARE: 'cf', CHINA: 'cn', DEAD: 'dead' });
export const DEAD_RETRY_MS = 24 * 60 * 60 * 1000;

const STATUS_TAGS = new Set(['待测速', '未处理', 'Cloudflare', 'CLOUDFLARE']);
const SPEED_SUFFIX = /^(.*?)[|+]\s*(\d+(?:\.\d+)?)\s*MB\/s(?:\s*@\s*(\d{13}))?\s*(?:\([^)]*\))?$/i;
const SKIP_PRIORITY = { [STATUS.SKIP]: 0, [STATUS.NEW]: 1, [STATUS.GEO]: 2, [STATUS.DONE]: 3 };

export function createState() {
  return { version: 2, upstreamHash: null, lastUpstreamAt: 0, updatedAt: 0, nodes: {} };
}

export function createNode(endpoint) {
  return {
    hostname: endpoint.hostname,
    port: endpoint.port,
    key: endpoint.key,
    isIp: endpoint.isIp,
    st: STATUS.NEW,
    region: null,
    mbps: null,
    at: 0,
    gf: 0,
    sf: 0,
    why: null,
  };
}

/** 解析旧版文本缓存中的一行，无法识别为 IP 端点时返回 null。 */
export function parseLegacyLine(rawLine) {
  const line = String(rawLine ?? '').trim();
  if (!line || line.startsWith('#')) return null;

  let base = line;
  let mbps = null;
  let at = 0;
  const speed = line.match(SPEED_SUFFIX);
  if (speed) {
    base = speed[1];
    mbps = Number(speed[2]);
    at = speed[3] ? Number(speed[3]) : 0;
  }

  const hashIndex = base.indexOf('#');
  const endpointText = (hashIndex >= 0 ? base.slice(0, hashIndex) : base).trim();
  const tags = hashIndex >= 0
    ? base.slice(hashIndex + 1).split('#').map(tag => tag.trim()).filter(Boolean)
    : [];

  const endpoint = parseEndpoint(endpointText);
  if (!endpoint || !endpoint.isIp) return null;

  const node = createNode(endpoint);
  for (const tag of tags) {
    if (STATUS_TAGS.has(tag)) continue;
    const code = countryCodeOf(tag);
    if (code) {
      node.region = formatRegion(code, tag.slice(2));
      break;
    }
  }

  if (countryCodeOf(node.region) === 'CN') {
    node.st = STATUS.SKIP;
    node.why = SKIP_REASON.CHINA;
  } else if (mbps !== null) {
    node.st = STATUS.DONE;
    node.mbps = mbps;
    node.at = at;
  } else if (tags.includes('Cloudflare') || tags.includes('CLOUDFLARE')) {
    node.st = STATUS.SKIP;
    node.why = SKIP_REASON.CLOUDFLARE;
  } else if (node.region) {
    node.st = STATUS.GEO;
  } else {
    // 旧版过期复测会剥离 #地区，留下无地区的 #待测速；重新归属以补回地区。
    node.st = STATUS.NEW;
  }

  return node;
}

/** 把旧版文本缓存整体转换为状态文档。 */
export function parseLegacyState(text) {
  const state = createState();
  const stats = { parsed: 0, dropped: 0 };
  for (const line of String(text ?? '').split('\n')) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith('#')) continue;
    const node = parseLegacyLine(trimmed);
    if (!node) {
      stats.dropped++;
      continue;
    }
    state.nodes[node.key] = node;
    stats.parsed++;
  }
  return { state, stats };
}

function normalizeNode(key, node) {
  if (!node || typeof node !== 'object') return null;
  const endpoint = parseEndpoint(String(node.key || key || ''));
  if (!endpoint) return null;
  // Number(null) 为 0，未测速节点会被误当成「0 速度」，必须显式保留 null。
  const rawMbps = node.mbps;
  const mbps = rawMbps === null || rawMbps === undefined || rawMbps === '' ? null : Number(rawMbps);
  return {
    hostname: endpoint.hostname,
    port: endpoint.port,
    key: endpoint.key,
    isIp: endpoint.isIp,
    st: Object.values(STATUS).includes(node.st) ? node.st : STATUS.NEW,
    region: typeof node.region === 'string' && node.region ? node.region : null,
    mbps: Number.isFinite(mbps) ? mbps : null,
    at: Number(node.at) || 0,
    gf: Number(node.gf) || 0,
    sf: Number(node.sf) || 0,
    why: typeof node.why === 'string' ? node.why : null,
  };
}

/** 校验并规整状态文档，结构损坏时返回 null。 */
export function normalizeState(raw) {
  let parsed = raw;
  if (typeof raw === 'string') {
    try {
      parsed = JSON.parse(raw);
    } catch {
      return null;
    }
  }
  if (!parsed || typeof parsed !== 'object' || !parsed.nodes || typeof parsed.nodes !== 'object') {
    return null;
  }

  const state = createState();
  state.upstreamHash = typeof parsed.upstreamHash === 'string' ? parsed.upstreamHash : null;
  state.lastUpstreamAt = Number(parsed.lastUpstreamAt) || 0;
  state.updatedAt = Number(parsed.updatedAt) || 0;
  for (const [key, node] of Object.entries(parsed.nodes)) {
    const normalized = normalizeNode(key, node);
    if (normalized) state.nodes[normalized.key] = normalized;
  }
  return state;
}

export function serializeNode(node) {
  const region = node.region ? `#${node.region}` : '';
  return `${node.key}${region}|${formatMbps(node.mbps)}MB/s`;
}

/** 只有「已测速且达到门槛」的节点才对外输出。 */
export function isServable(node, minMbps = SPEED.MIN_MBPS) {
  return node.st === STATUS.DONE && Number.isFinite(node.mbps) && node.mbps >= minMbps;
}

/** 测速结果过期需要复测；复测完成前节点仍照常输出，避免输出抖动。 */
export function isStale(node, now, ttlMs = SPEED.RESULT_TTL_MS) {
  return node.st === STATUS.DONE && (!node.at || now - node.at >= ttlMs);
}

export function outputLines(state, minMbps = SPEED.MIN_MBPS) {
  return Object.values(state.nodes)
    .filter(node => isServable(node, minMbps))
    .sort((left, right) => right.mbps - left.mbps || left.key.localeCompare(right.key))
    .map(serializeNode);
}

export function countByStatus(state, now = Date.now()) {
  const counts = { total: 0, new: 0, geo: 0, done: 0, skip: 0, servable: 0, stale: 0 };
  for (const node of Object.values(state.nodes)) {
    counts.total++;
    counts[node.st]++;
    if (isServable(node)) counts.servable++;
    if (isStale(node, now)) counts.stale++;
  }
  return counts;
}

/** 把所有节点重置为待归属（丢弃地区与测速结果）。 */
export function resetNodes(state) {
  let count = 0;
  for (const node of Object.values(state.nodes)) {
    state.nodes[node.key] = createNode(node);
    count++;
  }
  return count;
}

/**
 * 把上游端点集合合并进状态文档：
 * - 新增端点进入待归属；
 * - 仍在订阅里的节点保留已有结果；
 * - 已测速达标的节点即使上游不再提供也保留（上游在轮换，丢弃会让输出反复抖动），
 *   由定期复测决定去留；
 * - 其余已消失的节点（未测速、待测速、已跳过）直接清理；
 * - 长期判定为不可用的节点在 DEAD_RETRY_MS 之后重新排队一次。
 */
export function mergeUpstream(state, endpoints, options = {}) {
  const { now = Date.now(), resetAll = false, prune = true, deadRetryMs = DEAD_RETRY_MS } = options;
  const result = { added: 0, kept: 0, removed: 0, requeued: 0, dropped: 0 };
  const next = {};
  const seen = new Set();

  for (const endpoint of endpoints) {
    if (seen.has(endpoint.key)) continue;
    seen.add(endpoint.key);

    const existing = state.nodes[endpoint.key];
    if (!existing) {
      next[endpoint.key] = createNode(endpoint);
      result.added++;
      continue;
    }
    if (resetAll) {
      next[endpoint.key] = createNode(endpoint);
      result.requeued++;
      continue;
    }
    if (existing.st === STATUS.SKIP && existing.why === SKIP_REASON.DEAD && now - existing.at >= deadRetryMs) {
      next[endpoint.key] = createNode(endpoint);
      result.requeued++;
      continue;
    }
    next[endpoint.key] = existing;
    result.kept++;
  }

  // prune=false（部分上游拉取失败）时保留未出现在本次结果里的节点，避免临时故障误删。
  for (const [key, node] of Object.entries(state.nodes)) {
    if (seen.has(key)) continue;
    if (!prune || isServable(node)) {
      next[key] = node;
      continue;
    }
    result.removed++;
  }

  state.nodes = next;
  result.dropped = enforceNodeLimit(state);
  return result;
}

/** 节点数超限时按「最不重要优先」丢弃，避免 KV 值无限增长。 */
export function enforceNodeLimit(state, max = LIMITS.MAX_NODES) {
  const nodes = Object.values(state.nodes);
  if (nodes.length <= max) return 0;
  const ordered = [...nodes].sort(
    (left, right) => (SKIP_PRIORITY[left.st] ?? 0) - (SKIP_PRIORITY[right.st] ?? 0) || left.at - right.at
  );
  const dropCount = nodes.length - max;
  for (let i = 0; i < dropCount; i++) delete state.nodes[ordered[i].key];
  return dropCount;
}

/** 节点离开输出、回到待测速队列：保留归属，丢弃速度与失败计数。 */
export function requeueNode(node) {
  node.st = STATUS.GEO;
  node.mbps = null;
  node.at = 0;
  node.sf = 0;
  node.why = null;
  return node;
}

/**
 * 接纳一个刚达标的节点进入输出。调用前需先写入 node.mbps。
 * 1. 输出里有过期节点 → 替换其中速度最慢的一个；
 * 2. 输出未达上限 → 直接加入；
 * 3. 输出已达上限 → 只有比最慢的输出节点更快时才替换它，否则回到待测速队列。
 * 被替换的节点回到待测速队列，保留归属、丢弃速度。
 */
export function admitNode(state, node, options = {}) {
  const {
    minMbps = SPEED.MIN_MBPS,
    maxOutput = SPEED.MAX_OUTPUT,
    now = Date.now(),
    ttlMs = SPEED.RESULT_TTL_MS,
  } = options;

  const others = Object.values(state.nodes).filter(
    other => other.key !== node.key && isServable(other, minMbps)
  );
  const bySlowest = (left, right) => left.mbps - right.mbps || left.key.localeCompare(right.key);

  let evicted = null;
  const expired = others.filter(other => isStale(other, now, ttlMs)).sort(bySlowest);
  if (expired.length > 0) {
    evicted = expired[0];
  } else if (others.length > 0 && others.length >= maxOutput) {
    const slowest = [...others].sort(bySlowest)[0];
    if (!(node.mbps > slowest.mbps)) {
      requeueNode(node);
      return { admitted: false, evicted: null };
    }
    evicted = slowest;
  }

  if (evicted) requeueNode(evicted);
  node.st = STATUS.DONE;
  return { admitted: true, evicted };
}

/**
 * 迁移：旧版本会把达标节点误判为不可用（0 KB/s 累计 3 次即永久淘汰），
 * 这里把仍带有达标历史速度的不可用节点恢复为已测速状态。
 * at 保持原值，因此它们会被视为过期：进入复测队列，也可被新的合格节点替换。
 */
export function restoreQualifiedDead(state, options = {}) {
  const { minMbps = SPEED.MIN_MBPS } = options;
  let restored = 0;
  for (const node of Object.values(state.nodes)) {
    if (node.st !== STATUS.SKIP || node.why !== SKIP_REASON.DEAD) continue;
    if (!Number.isFinite(node.mbps) || node.mbps < minMbps) continue;
    node.st = STATUS.DONE;
    node.why = null;
    node.sf = 0;
    node.at = 0;
    restored++;
  }
  return restored;
}
