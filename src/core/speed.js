/**
 * 下载测速：调用外部测速站，由其实际下载目标并返回吞吐。
 *
 * 判定口径：
 * - 达到门槛 → 采用本轮实测速度；
 * - 速度 0 且 TCP 不通 → 判定不可用；
 * - 速度偏低或测出 0 速度 → 计入节点失败次数，连续 MAX_FAILS 轮才淘汰
 *   （测速站限流时会返回「0 KB/s」而不是 503，直接判死会批量误删）；
 * - 超时 / 429 / 5xx / 非 JSON 属于测速站自身故障，不计入节点失败。
 */

import { SPEED } from '../config.js';
import { formatMbps } from '../lib/format.js';
import { fetchWithTimeout } from '../lib/net.js';
import { sleep } from '../lib/util.js';
import { SKIP_REASON, STATUS, isStale } from './model.js';

export function parseSpeedToMbps(text) {
  const match = String(text ?? '').match(/(\d+(?:\.\d+)?)\s*(GB\/s|MB\/s|KB\/s|B\/s)/i);
  if (!match) return null;
  const value = Number(match[1]);
  if (!Number.isFinite(value)) return null;
  const unit = match[2].toUpperCase();
  const scale =
    unit === 'GB/S' ? 1024 : unit === 'MB/S' ? 1 : unit === 'KB/S' ? 1 / 1024 : 1 / (1024 * 1024);
  return value * scale;
}

/** 返回 { mbps, role, tcpOk } 或 { error, transient, rateLimited }。 */
export async function measureDownloadSpeed(endpoint, options = {}) {
  const { fetchImpl = fetch, timeoutMs = SPEED.TIMEOUT_MS, now = Date.now } = options;
  if (!endpoint || !Number.isInteger(endpoint.port) || endpoint.port < 1 || endpoint.port > 65535) {
    return { error: '端口无效', transient: false, rateLimited: false };
  }

  const target = `${endpoint.hostname}:${endpoint.port}`;
  const url = `${SPEED.API_URL}?ip=${encodeURIComponent(target)}&_t=${now()}`;

  let response;
  try {
    response = await fetchWithTimeout(url, { headers: { Accept: 'application/json' } }, timeoutMs, fetchImpl);
  } catch (error) {
    return { error: `测速站请求失败: ${error.message}`, transient: true, rateLimited: false };
  }
  if (!response.ok) {
    const rateLimited = response.status === 429 || response.status === 503;
    const transient = rateLimited || response.status >= 500 || response.status === 408;
    return { error: `测速站 HTTP ${response.status}`, transient, rateLimited };
  }

  let data;
  try {
    data = await response.json();
  } catch (error) {
    return { error: '测速站返回非 JSON', transient: true, rateLimited: false };
  }

  const raw = data ? (data.downloadSpeed ?? data['实际下载测速']) : null;
  if (raw === undefined || raw === null || raw === '') {
    return { error: '测速站未返回下载速度', transient: true, rateLimited: false };
  }
  const mbps = parseSpeedToMbps(raw);
  if (mbps === null) {
    return { error: `无法解析下载速度: ${raw}`, transient: true, rateLimited: false };
  }

  return {
    mbps,
    role: (data.roleInfo && data.roleInfo.role) || null,
    tcpOk: !!(data.proxyInfo && data.proxyInfo.tcpOk),
  };
}

export function evaluateSpeed(speed, minMbps = SPEED.MIN_MBPS) {
  if (!speed || speed.error) {
    return { kind: 'transient', why: (speed && speed.error) || '未知错误', mbps: null };
  }
  if (speed.mbps >= minMbps) {
    return { kind: 'ok', why: null, mbps: speed.mbps };
  }
  if (speed.mbps <= 0 && !speed.tcpOk) {
    return { kind: 'dead', why: `TCP 不通（role=${speed.role || '未知'}）`, mbps: speed.mbps };
  }
  return {
    kind: 'slow',
    why: speed.mbps <= 0
      ? `速度 0（role=${speed.role || '未知'}）`
      : `速度 ${formatMbps(speed.mbps)}MB/s < ${minMbps}`,
    mbps: speed.mbps,
  };
}

// 熔断器（实例内状态）：遇到 429/503 立刻暂停请求，等配额恢复后继续本轮。
let circuitOpenUntil = 0;

/** 距离熔断恢复还需等待的毫秒数，已恢复时为 0。 */
export function circuitWaitMs(now) {
  return Math.max(0, circuitOpenUntil - now);
}

export function tripCircuit(reason, now) {
  circuitOpenUntil = now + SPEED.CIRCUIT_COOLDOWN_MS;
  console.warn(`[Speed] 熔断 ${SPEED.CIRCUIT_COOLDOWN_MS / 1000}s：${reason}`);
}

export function resetSpeedRuntime() {
  circuitOpenUntil = 0;
}

/**
 * 测速阶段：先测「待测速」节点，再复测结果已过期的成品节点。
 * 复测完成前节点保持原速度对外输出，因此不会造成输出抖动。
 */
export async function runSpeedPhase(state, options = {}) {
  const {
    budget = null,
    fetchImpl = fetch,
    now = Date.now,
    minMbps = SPEED.MIN_MBPS,
    dryRun = SPEED.DRY_RUN,
    intervalMs = SPEED.REQUEST_INTERVAL_MS,
    sleepImpl = sleep,
    logger = console,
  } = options;

  const stats = { measured: 0, ok: 0, slow: 0, dead: 0, transient: 0, deferred: 0, degraded: false, changed: false };

  const timestamp = now();
  const nodes = Object.values(state.nodes);
  const targets = [
    ...nodes.filter(node => node.st === STATUS.GEO),
    ...nodes.filter(node => isStale(node, timestamp)),
  ].slice(0, SPEED.MAX_PER_RUN);
  if (targets.length === 0) return stats;

  const results = [];
  let circuitWaits = 0;
  for (const node of targets) {
    if (budget && budget.exhausted()) {
      results.push({ node, kind: 'deferred', why: '预算耗尽', mbps: null });
      continue;
    }

    // 熔断期内等待配额恢复再继续；预算不够等（或已连续等待多次）则本轮剩余节点延后。
    const waitMs = circuitWaitMs(now());
    if (waitMs > 0) {
      if (circuitWaits >= SPEED.MAX_CIRCUIT_WAITS || (budget && budget.timeLeft < waitMs + SPEED.TIMEOUT_MS)) {
        results.push({ node, kind: 'deferred', why: '熔断中', mbps: null });
        continue;
      }
      circuitWaits += 1;
      logger.log(`[Speed] 等待熔断恢复 ${Math.ceil(waitMs / 1000)}s`);
      await sleepImpl(waitMs + 100);
      if (circuitWaitMs(now()) > 0) {
        results.push({ node, kind: 'deferred', why: '熔断中', mbps: null });
        continue;
      }
    }

    if (budget) budget.spend(1);
    const speed = await measureDownloadSpeed(node, { fetchImpl, now });
    stats.measured++;
    if (speed.error && speed.rateLimited) {
      tripCircuit(speed.error, now());
      results.push({ node, kind: 'deferred', why: speed.error, mbps: null });
      continue;
    }
    results.push({ node, ...evaluateSpeed(speed, minMbps) });
    if (intervalMs > 0) await sleepImpl(intervalMs);
  }

  const measured = results.filter(result => result.kind !== 'deferred' && result.kind !== 'transient');
  const zeroCount = measured.filter(result => result.mbps === 0).length;
  stats.degraded =
    measured.length >= SPEED.DEGRADED_MIN_SAMPLES && zeroCount / measured.length >= SPEED.DEGRADED_ZERO_RATIO;
  if (stats.degraded) {
    logger.warn(`[Speed] 本轮 ${zeroCount}/${measured.length} 个目标测出 0 速度，判定测速站异常，不计入节点失败`);
  }

  for (const result of results) {
    const node = result.node;
    if (result.kind === 'deferred') {
      stats.deferred++;
    } else if (result.kind === 'transient') {
      stats.transient++;
      logger.warn(`[Speed] 测速站故障，跳过 ${node.key} → ${result.why}`);
    } else if (result.kind === 'ok') {
      node.st = STATUS.DONE;
      node.mbps = result.mbps;
      node.at = timestamp;
      node.sf = 0;
      node.why = null;
      stats.ok++;
      stats.changed = true;
    } else if (stats.degraded) {
      // 整轮大面积 0 速度 = 测速站异常，本轮不对任何节点下结论。
      stats.deferred++;
    } else if (result.kind === 'dead') {
      if (dryRun) {
        logger.log(`[Speed][DRY-RUN] 将淘汰 ${node.key} → ${result.why}`);
        stats.deferred++;
      } else {
        markDead(node, timestamp, result.why, logger);
        stats.dead++;
        stats.changed = true;
      }
    } else {
      node.sf += 1;
      stats.changed = true;
      if (node.sf >= SPEED.MAX_FAILS) {
        markDead(node, timestamp, `连续 ${node.sf} 轮：${result.why}`, logger);
        stats.dead++;
      } else {
        logger.log(`[Speed] 待复测 ${node.key}（第 ${node.sf}/${SPEED.MAX_FAILS} 次：${result.why}）`);
        stats.slow++;
      }
    }
  }

  return stats;
}

function markDead(node, timestamp, why, logger) {
  logger.log(`[Speed] 淘汰 ${node.key} → ${why}`);
  node.st = STATUS.SKIP;
  node.why = SKIP_REASON.DEAD;
  node.at = timestamp;
  node.sf = 0;
}
