/**
 * 流水线编排：上游拉取 → 归属解析 → 下载测速 → 持久化。
 *
 * 约束：
 * - 单轮受时间与外部子请求数双预算限制，预算耗尽即停，剩余工作留给下一轮；
 * - 只有状态真正发生变化时才写 KV（Free 计划每天 1000 次写入）。
 */

import { BUDGET, CRON, GEO } from '../config.js';
import { formatRegion } from '../lib/countries.js';
import { createBudget } from '../lib/util.js';
import { isCoolingDown, lookupBatch, noteSourceFailure, resetSourceFailure, vote } from './geo.js';
import { SKIP_REASON, STATUS, countByStatus, restoreQualifiedDead } from './model.js';
import { runSpeedPhase } from './speed.js';
import { loadState, saveState } from './store.js';
import { refreshUpstream } from './upstream.js';

const UPSTREAM_REFRESH_MS = CRON.REFRESH_EVERY_HOURS * 60 * 60 * 1000;

/** 归属阶段：把待归属节点解析为地区，或判定为应跳过的节点。 */
export async function runGeoPhase(state, options = {}) {
  const { budget = null, fetchImpl = fetch, now = Date.now, logger = console } = options;
  const stats = { batches: 0, resolved: 0, skipped: 0, released: 0, deferred: 0, changed: false };

  // 待归属节点；已测速但缺地区的节点（旧版过期复测剥离了地区）也一并回填，速度保持不变。
  const pending = Object.values(state.nodes)
    .filter(
      node =>
        node.st === STATUS.NEW ||
        (node.st === STATUS.DONE && !node.region && node.gf < GEO.MAX_ATTEMPTS_PER_NODE)
    )
    .sort((left, right) => left.key.localeCompare(right.key))
    .slice(0, GEO.MAX_PER_RUN);
  if (pending.length === 0) return stats;

  const timestamp = now();
  if (isCoolingDown(timestamp)) {
    stats.deferred = pending.length;
    return stats;
  }

  const byIp = new Map();
  for (const node of pending) {
    const group = byIp.get(node.hostname) || [];
    group.push(node);
    byIp.set(node.hostname, group);
  }
  const ips = [...byIp.keys()];
  const deferFrom = index => {
    for (let i = index; i < ips.length; i++) stats.deferred += byIp.get(ips[i]).length;
  };

  for (let index = 0; index < ips.length; index += GEO.BATCH_SIZE) {
    if ((budget && budget.exhausted()) || (budget && budget.subrequestsLeft < GEO.SOURCES_PER_BATCH)) {
      deferFrom(index);
      break;
    }
    if (budget) budget.spend(GEO.SOURCES_PER_BATCH);

    const batch = ips.slice(index, index + GEO.BATCH_SIZE);
    const lookup = await lookupBatch(batch, { fetchImpl });
    stats.batches++;

    if (lookup.totalFailure) {
      noteSourceFailure(now());
      logger.warn(`[Geo] 三个归属源全部失败：${JSON.stringify(lookup.statuses)}，冷却 ${GEO.FAILURE_COOLDOWN_MS / 60000} 分钟`);
      deferFrom(index);
      break;
    }
    resetSourceFailure();

    for (const ip of batch) {
      const answers = lookup.answers.get(ip) || [];
      for (const node of byIp.get(ip)) {
        applyGeoResult(node, answers, lookup.blocked.has(ip), timestamp, stats, logger);
      }
    }
  }

  return stats;
}

function applyGeoResult(node, answers, isCloudflare, timestamp, stats, logger) {
  if (isCloudflare) {
    node.st = STATUS.SKIP;
    node.why = SKIP_REASON.CLOUDFLARE;
    node.at = timestamp;
    stats.skipped++;
    stats.changed = true;
    return;
  }

  const winner = vote(answers, { degraded: node.gf >= GEO.SINGLE_SOURCE_AFTER_ROUNDS });
  if (winner) {
    if (winner.code === 'CN') {
      node.st = STATUS.SKIP;
      node.why = SKIP_REASON.CHINA;
      node.at = timestamp;
      stats.skipped++;
    } else {
      node.region = formatRegion(winner.code, winner.name);
      node.gf = 0;
      // 已测速节点只补地区，不回到待测速队列。
      if (node.st !== STATUS.DONE) node.st = STATUS.GEO;
      stats.resolved++;
    }
    stats.changed = true;
    return;
  }

  node.gf += 1;
  // 失败次数必须落盘，否则跨 invocation 计数丢失、节点永远到不了上限。
  stats.changed = true;
  if (node.gf < GEO.MAX_ATTEMPTS_PER_NODE) {
    stats.deferred++;
    return;
  }
  if (node.st === STATUS.DONE) {
    // 已测速节点放弃回填地区，继续按无地区输出，不再重试。
    logger.warn(`[Geo] ${node.key} 归属失败 ${node.gf} 次，保持无地区输出`);
    stats.deferred++;
    return;
  }
  // 长期无法确认归属：放行测速，地区留空，避免节点永久滞留。
  logger.warn(`[Geo] ${node.key} 归属失败 ${node.gf} 次，放行测速（地区留空）`);
  node.st = STATUS.GEO;
  node.region = null;
  stats.released++;
}

/**
 * 执行一轮流水线。
 * forceUpstream=true 时立即重新拉取上游；否则仅在上次拉取超过 8 小时后刷新。
 */
export async function runPipeline(env, options = {}) {
  const {
    budgetMs = BUDGET.HTTP_RUN_MS,
    maxSubrequests = BUDGET.SUBREQUESTS,
    forceUpstream = false,
    fetchImpl = fetch,
    now = Date.now,
    writeIntervalMs,
    logger = console,
  } = options;

  const budget = createBudget(budgetMs, maxSubrequests);
  const stats = { upstream: null, geo: null, speed: null, changed: false, counts: null, error: null };

  let state = await loadState(env);
  const upstreamDue = !state || now() - state.lastUpstreamAt >= UPSTREAM_REFRESH_MS;

  if (forceUpstream || upstreamDue) {
    try {
      const refreshed = await refreshUpstream(env, { budget, fetchImpl, now, writeIntervalMs, state });
      state = refreshed.state;
      stats.upstream = {
        hashChanged: refreshed.hashChanged,
        added: refreshed.added,
        removed: refreshed.removed,
        requeued: refreshed.requeued,
        kept: refreshed.kept,
        skipped: refreshed.skipped,
        errors: refreshed.errors,
      };
      logger.log(`[Upstream] 新增 ${refreshed.added}，保留 ${refreshed.kept}，移除 ${refreshed.removed}，域名剔除 ${refreshed.skipped}`);
    } catch (error) {
      logger.error('[Upstream] 刷新失败：', error.message);
      stats.upstream = { error: error.message };
      if (!state) {
        stats.error = error.message;
        return stats;
      }
    }
  }

  if (!state) {
    stats.error = '尚未初始化：请先在管理页保存上游链接';
    return stats;
  }

  stats.geo = await runGeoPhase(state, { budget, fetchImpl, now, logger });

  // 迁移：把被旧版本误判为不可用、但历史速度达标的节点恢复进输出（幂等，仅首次生效）。
  stats.restored = restoreQualifiedDead(state);
  if (stats.restored > 0) {
    logger.log(`[Pipeline] 恢复 ${stats.restored} 个曾达标但被误判为不可用的节点`);
  }

  stats.speed = await runSpeedPhase(state, { budget, fetchImpl, now, logger });

  stats.changed = Boolean(stats.geo.changed || stats.speed.changed || stats.restored > 0);
  if (stats.changed) {
    state.updatedAt = now();
    await saveState(env, state, { intervalMs: writeIntervalMs });
  }

  stats.counts = countByStatus(state, now());
  stats.elapsedMs = budget.elapsedMs;
  logger.log(
    `[Pipeline] 归属 +${stats.geo.resolved}（跳过 ${stats.geo.skipped}，放行 ${stats.geo.released}，延后 ${stats.geo.deferred}），` +
      `测速 +${stats.speed.ok}（准入 ${stats.speed.admitted}，替换 ${stats.speed.evicted}，保留 ${stats.speed.kept}，` +
      `淘汰 ${stats.speed.dead}，延后 ${stats.speed.deferred}），耗时 ${stats.elapsedMs}ms`
  );
  return stats;
}
