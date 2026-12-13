/** 上游订阅拉取与合并。 */

import { UPSTREAM } from '../config.js';
import { parseEndpoint } from '../lib/ip.js';
import { fetchWithTimeout, mapWithConcurrency } from '../lib/net.js';
import { sha256Hex } from '../lib/util.js';
import { createState, mergeUpstream } from './model.js';
import { loadLinks, loadState, saveState } from './store.js';

export function parseLinks(text) {
  return String(text ?? '')
    .split('\n')
    .map(line => line.trim())
    .filter(line => line && !line.startsWith('#'));
}

/** 从订阅正文提取 IP 端点，优选域名与无法解析的行一律剔除。 */
export function extractEndpoints(text) {
  const endpoints = new Map();
  let skipped = 0;

  for (const line of String(text ?? '').split('\n')) {
    const hashIndex = line.indexOf('#');
    const content = (hashIndex >= 0 ? line.slice(0, hashIndex) : line).trim();
    if (!content) continue;

    const endpoint = parseEndpoint(content);
    if (!endpoint || !endpoint.isIp) {
      skipped++;
      continue;
    }
    endpoints.set(endpoint.key, endpoint);
  }

  return { endpoints: [...endpoints.values()], skipped };
}

export async function fetchUpstream(urls, options = {}) {
  const { budget = null, fetchImpl = fetch } = options;
  const targets = urls.slice(0, UPSTREAM.MAX_SOURCES);
  const errors = [];
  const endpoints = new Map();
  let successCount = 0;
  let skipped = 0;

  if (urls.length > targets.length) {
    errors.push(`# 已跳过 ${urls.length - targets.length} 个上游链接（单次拉取预算 ${UPSTREAM.MAX_SOURCES}）`);
  }

  const fetched = await mapWithConcurrency(targets, UPSTREAM.CONCURRENCY, async url => {
    if (budget && budget.exhausted()) return { error: `# 已跳过（预算耗尽）: ${url}` };
    if (budget) budget.spend(1);
    try {
      const response = await fetchWithTimeout(
        url,
        { headers: { 'User-Agent': UPSTREAM.USER_AGENT }, cf: { cacheTtl: UPSTREAM.EDGE_CACHE_TTL_S } },
        UPSTREAM.TIMEOUT_MS,
        fetchImpl
      );
      if (!response.ok) return { error: `# Error: HTTP ${response.status} for ${url}` };
      return { text: await response.text() };
    } catch (error) {
      return { error: `# Error fetching ${url}: ${error.message}` };
    }
  });

  for (const item of fetched) {
    if (item.error) {
      errors.push(item.error);
      continue;
    }
    successCount++;
    const extracted = extractEndpoints(item.text);
    skipped += extracted.skipped;
    for (const endpoint of extracted.endpoints) endpoints.set(endpoint.key, endpoint);
  }

  return { endpoints: [...endpoints.values()], errors, successCount, skipped };
}

/**
 * 拉取上游并合并进状态文档。
 * 默认只在端点集合变化时才改动节点；resetAll=true 时全部重新排队。
 */
export async function refreshUpstream(env, options = {}) {
  const {
    force = false,
    resetAll = false,
    budget = null,
    fetchImpl = fetch,
    now = Date.now,
    writeIntervalMs,
    state: providedState,
  } = options;

  const urls = parseLinks(await loadLinks(env));
  if (urls.length === 0) {
    throw new Error('未配置上游链接：请先在管理页保存 links');
  }

  const upstream = await fetchUpstream(urls, { budget, fetchImpl });
  if (upstream.successCount === 0) {
    throw new Error(upstream.errors.join('\n') || '所有上游链接都拉取失败');
  }

  const hash = await sha256Hex(upstream.endpoints.map(endpoint => endpoint.key).sort().join('\n'));
  // 调用方已读过状态时直接复用，避免重复的 KV 读取。
  const state = providedState ?? (await loadState(env)) ?? createState();
  const hashChanged = state.upstreamHash !== hash;
  // 有链接拉取失败时不清理「本次结果里没出现」的节点，避免上游临时故障误删。
  const prune = upstream.errors.length === 0;

  let merge = { added: 0, kept: 0, removed: 0, requeued: 0, dropped: 0 };
  if (force || resetAll || hashChanged) {
    merge = mergeUpstream(state, upstream.endpoints, { now: now(), resetAll, prune });
    state.upstreamHash = hash;
  }

  state.lastUpstreamAt = now();
  state.updatedAt = now();
  await saveState(env, state, { intervalMs: writeIntervalMs });

  return {
    state,
    hash,
    hashChanged,
    ...merge,
    skipped: upstream.skipped,
    errors: upstream.errors,
  };
}
