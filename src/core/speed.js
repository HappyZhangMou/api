/**
 * 下载测速：调用外部测速站，由其实际下载目标并返回吞吐。
 *
 * 判定口径：
 * - 达到门槛 → 采用本轮实测速度；
 * - 速度偏低或测不出速度 → 计入节点失败次数，连续 MAX_FAILS 轮才淘汰；
 * - 两次确认「速度 0 且 TCP 不通」→ 判定不可用；
 * - 超时 / 429 / 5xx / 非 JSON 属于测速站自身故障，不计入节点失败。
 */

import { SPEED } from '../config.js';
import { formatMbps } from '../lib/format.js';
import { fetchWithTimeout } from '../lib/net.js';
import { sleep } from '../lib/util.js';
import { SKIP_REASON, STATUS, admitNode, isServable, isStale } from './model.js';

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
 * 测速阶段：先测「待测速」节点，再复测结果已过期的输出节点。
 *
 * 判定规则（实测依据：同一节点单次读数波动可达 2.4 倍，0 KB/s 在正常间隔下不复现）：
 * - 0 KB/s 读数不可靠：等待后重测一次，两次都失败才下结论；
 * - 两次都「0 KB/s 且 TCP 不通」才判定不可用；任一次连通即视为「测不出速度」，计入失败次数；
 * - 输出中的节点复测不达标时保留旧速度继续输出，直到被新的合格节点替换；
 * - 未在输出中的节点连续 MAX_FAILS 次失败才淘汰。
 */
export async function runSpeedPhase(state, options = {}) {
  const {
    budget = null,
    fetchImpl = fetch,
    now = Date.now,
    minMbps = SPEED.MIN_MBPS,
    maxOutput = SPEED.MAX_OUTPUT,
    dryRun = SPEED.DRY_RUN,
    intervalMs = SPEED.REQUEST_INTERVAL_MS,
    zeroRetryDelayMs = SPEED.ZERO_RETRY_DELAY_MS,
    sleepImpl = sleep,
    logger = console,
  } = options;

  const stats = {
    measured: 0,
    retried: 0,
    ok: 0,
    admitted: 0,
    evicted: 0,
    rejected: 0,
    kept: 0,
    slow: 0,
    dead: 0,
    transient: 0,
    deferred: 0,
    degraded: false,
    changed: false,
  };

  const timestamp = now();
  const nodes = Object.values(state.nodes);
  const targets = [
    ...nodes.filter(node => node.st === STATUS.GEO),
    ...nodes.filter(node => isStale(node, timestamp)),
  ].slice(0, SPEED.MAX_PER_RUN);
  if (targets.length === 0) return stats;

  // 测量开始前是否已在输出中：决定结果应用顺序（先刷新输出节点，再接纳新节点）。
  const wasInOutput = new Map(targets.map(node => [node.key, isServable(node, minMbps)]));

  let circuitWaits = 0;
  const waitOutCircuit = async () => {
    const waitMs = circuitWaitMs(now());
    if (waitMs <= 0) return true;
    if (circuitWaits >= SPEED.MAX_CIRCUIT_WAITS) return false;
    if (budget && budget.timeLeft < waitMs + SPEED.TIMEOUT_MS) return false;
    circuitWaits += 1;
    logger.log(`[Speed] 等待熔断恢复 ${Math.ceil(waitMs / 1000)}s`);
    await sleepImpl(waitMs + 100);
    return circuitWaitMs(now()) <= 0;
  };

  const results = [];
  for (const node of targets) {
    if (budget && budget.exhausted()) {
      results.push({ node, kind: 'deferred', why: '预算耗尽', mbps: null });
      continue;
    }
    if (!(await waitOutCircuit())) {
      results.push({ node, kind: 'deferred', why: '熔断中', mbps: null });
      continue;
    }

    if (budget) budget.spend(1);
    let speed = await measureDownloadSpeed(node, { fetchImpl, now });
    stats.measured++;
    if (speed.error && speed.rateLimited) {
      tripCircuit(speed.error, now());
      results.push({ node, kind: 'deferred', why: speed.error, mbps: null });
      continue;
    }

    if (!speed.error && speed.mbps <= 0) {
      // 0 KB/s 读数不可靠：等待后重测一次；熔断中或预算不足时不下结论，留给下一轮。
      if (budget && budget.exhausted()) {
        results.push({ node, kind: 'deferred', why: '0 KB/s 且预算不足无法重测', mbps: null });
        continue;
      }
      if (!(await waitOutCircuit())) {
        results.push({ node, kind: 'deferred', why: '0 KB/s 且熔断中无法重测', mbps: null });
        continue;
      }
      budget?.spend(1);
      await sleepImpl(zeroRetryDelayMs);
      const second = await measureDownloadSpeed(node, { fetchImpl, now });
      stats.retried++;
      if (second.error && second.rateLimited) {
        tripCircuit(second.error, now());
        results.push({ node, kind: 'deferred', why: second.error, mbps: null });
        continue;
      }
      // 两次都不通才算不可用；任一次连通即视为「测不出速度」。
      speed = second.error ? second : { ...second, tcpOk: speed.tcpOk || second.tcpOk };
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

  // 先应用输出节点的结果（刷新或保留），再接纳新节点：复测达标的节点不再是过期节点，不参与替换。
  const ordered = [
    ...results.filter(result => wasInOutput.get(result.node.key)),
    ...results.filter(result => !wasInOutput.get(result.node.key)),
  ];

  for (const result of ordered) {
    const node = result.node;
    const inOutput = wasInOutput.get(node.key) === true;

    if (result.kind === 'deferred') {
      stats.deferred++;
    } else if (result.kind === 'transient') {
      stats.transient++;
      logger.warn(`[Speed] 测速站故障，跳过 ${node.key} → ${result.why}`);
    } else if (result.kind === 'ok') {
      node.sf = 0;
      node.why = null;
      stats.changed = true;
      if (inOutput) {
        node.st = STATUS.DONE;
        node.mbps = result.mbps;
        node.at = timestamp;
        stats.ok++;
      } else {
        node.mbps = result.mbps;
        const outcome = admitNode(state, node, { minMbps, maxOutput, now: timestamp });
        if (outcome.admitted) {
          node.at = timestamp;
          stats.ok++;
          stats.admitted++;
          if (outcome.evicted) {
            stats.evicted++;
            logger.log(`[Speed] ${outcome.evicted.key} 被 ${node.key} 替换，回到待测速队列`);
          }
        } else {
          stats.rejected++;
          logger.log(`[Speed] ${node.key}（${formatMbps(result.mbps)}MB/s）未超过输出最慢节点，回到待测速队列`);
        }
      }
    } else if (stats.degraded) {
      // 整轮大面积 0 速度 = 测速站异常：本轮不对失败结果下结论，达标结果照常采用。
      stats.deferred++;
    } else if (result.kind === 'dead') {
      if (inOutput) {
        // 输出中的节点不因复测失败而离开输出：保留旧速度，等待被新的合格节点替换。
        stats.kept++;
        logger.log(`[Speed] ${node.key} 复测不可用（${result.why}），保留旧速度 ${formatMbps(node.mbps)}MB/s 继续输出`);
      } else if (dryRun) {
        logger.log(`[Speed][DRY-RUN] 将淘汰 ${node.key} → ${result.why}`);
        stats.deferred++;
      } else {
        markDead(node, timestamp, result.why, logger);
        stats.dead++;
        stats.changed = true;
      }
    } else {
      if (inOutput) {
        // 保留旧速度与旧时间戳：节点仍是过期状态，可被新的合格节点替换。
        stats.kept++;
        logger.log(`[Speed] ${node.key} 复测不达标（${result.why}），保留旧速度 ${formatMbps(node.mbps)}MB/s 继续输出`);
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
  }

  return stats;
}

function markDead(node, timestamp, why, logger) {
  logger.log(`[Speed] 淘汰 ${node.key} → ${why}`);
  node.st = STATUS.SKIP;
  node.why = SKIP_REASON.DEAD;
  // 清除历史速度：避免 restoreQualifiedDead 把已确认不可用的节点再次恢复进输出。
  node.mbps = null;
  node.at = timestamp;
  node.sf = 0;
}
