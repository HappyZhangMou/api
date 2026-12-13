/**
 * KV 读写封装。
 *
 * - 读路径（loadState）永不写入：旧版文本缓存只在内存里转换，写入留给流水线。
 * - 写路径（saveState）串行化并保证同 key 最小写入间隔，且内容未变化时不写，
 *   以适配 Free 计划每天 1000 次写入的额度。
 */

import { BUDGET, KV_KEYS } from '../config.js';
import { sleep } from '../lib/util.js';
import { normalizeState, parseLegacyState } from './model.js';

/** 状态对象 → 最近一次已持久化的 JSON，用于跳过无变化的写入。 */
const persisted = new WeakMap();
let writeChain = Promise.resolve();
let lastWriteAt = 0;

export async function loadLinks(env) {
  return (await env.LINKS_KV.get(KV_KEYS.LINKS)) || '';
}

export async function saveLinks(env, links) {
  await env.LINKS_KV.put(KV_KEYS.LINKS, String(links ?? ''));
}

/**
 * 读取状态文档；不存在时把旧版文本缓存转换为状态文档（仅内存，不落盘）。
 * 两种来源都没有时返回 null。
 */
export async function loadState(env) {
  const raw = await env.LINKS_KV.get(KV_KEYS.STATE);
  if (raw !== null && raw !== undefined) {
    const state = normalizeState(raw);
    if (state) {
      // 记录规整后的序列化结果：内容未变化时 saveState 不会产生写入。
      persisted.set(state, JSON.stringify(state));
      return state;
    }
    console.error('[Store] 状态文档损坏，回退到旧版缓存');
  }

  const legacy = await env.LINKS_KV.get(KV_KEYS.LEGACY_CACHE);
  if (!legacy) return null;

  const { state, stats } = parseLegacyState(legacy);
  console.log(`[Store] 从旧版缓存转换 ${stats.parsed} 个节点，丢弃 ${stats.dropped} 行`);
  persisted.set(state, null);
  return state;
}

/** 内容未变化时返回 false，不产生 KV 写入。 */
export async function saveState(env, state, options = {}) {
  const { intervalMs = BUDGET.MIN_WRITE_INTERVAL_MS } = options;
  const serialized = JSON.stringify(state);
  if (persisted.get(state) === serialized) return false;

  const run = async () => {
    const wait = intervalMs - (Date.now() - lastWriteAt);
    if (wait > 0) await sleep(wait);
    await env.LINKS_KV.put(KV_KEYS.STATE, serialized);
    lastWriteAt = Date.now();
    persisted.set(state, serialized);
    return true;
  };

  const task = writeChain.then(run, run);
  writeChain = task.catch(() => {});
  return task;
}

/** 测试用：清空写入节流状态。 */
export function resetStoreRuntime() {
  writeChain = Promise.resolve();
  lastWriteAt = 0;
}
