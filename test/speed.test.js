import assert from 'node:assert/strict';
import test from 'node:test';

import { SPEED } from '../src/config.js';
import { STATUS, createNode, createState } from '../src/core/model.js';
import {
  evaluateSpeed,
  measureDownloadSpeed,
  parseSpeedToMbps,
  resetSpeedRuntime,
  runSpeedPhase,
} from '../src/core/speed.js';
import { parseEndpoint } from '../src/lib/ip.js';
import { createBudget } from '../src/lib/util.js';
import { jsonResponse, silentLogger, speedFetch } from './helpers.js';

test('parseSpeedToMbps 统一换算为 MB/s', () => {
  assert.equal(parseSpeedToMbps('176.61 MB/s'), 176.61);
  assert.equal(parseSpeedToMbps('1 GB/s'), 1024);
  assert.equal(parseSpeedToMbps('540.6 KB/s'), 540.6 / 1024);
  assert.equal(parseSpeedToMbps('0 KB/s'), 0);
  assert.equal(parseSpeedToMbps('12 B/s'), 12 / (1024 * 1024));
  assert.equal(parseSpeedToMbps('未知'), null);
  assert.equal(parseSpeedToMbps(null), null);
});

test('evaluateSpeed 按实测速度判定', () => {
  assert.equal(evaluateSpeed({ mbps: 120, tcpOk: true }, 40).kind, 'ok');
  assert.equal(evaluateSpeed({ mbps: 39.9, tcpOk: true }, 40).kind, 'slow');
  assert.equal(evaluateSpeed({ mbps: 0, tcpOk: true }, 40).kind, 'slow');
  assert.equal(evaluateSpeed({ mbps: 0, tcpOk: false }, 40).kind, 'dead');
  assert.equal(evaluateSpeed({ error: '测速站 HTTP 503', transient: true }, 40).kind, 'transient');
});

test('measureDownloadSpeed 解析响应并区分站点故障', async () => {
  const ok = await measureDownloadSpeed(parseEndpoint('1.2.3.4:443'), {
    fetchImpl: speedFetch({ '1.2.3.4:443': { downloadSpeed: '90.65 MB/s', tcpOk: true, role: '节点 | Proxyip' } }),
  });
  assert.equal(ok.mbps, 90.65);
  assert.equal(ok.tcpOk, true);
  assert.equal(ok.role, '节点 | Proxyip');

  const rateLimited = await measureDownloadSpeed(parseEndpoint('1.2.3.4:443'), {
    fetchImpl: speedFetch({ '1.2.3.4:443': { status: 503 } }),
  });
  assert.equal(rateLimited.rateLimited, true);
  assert.equal(rateLimited.transient, true);

  const timeout = await measureDownloadSpeed(parseEndpoint('1.2.3.4:443'), {
    fetchImpl: () => Promise.reject(new Error('aborted')),
  });
  assert.equal(timeout.transient, true);

  const noSpeed = await measureDownloadSpeed(parseEndpoint('1.2.3.4:443'), {
    fetchImpl: async () => jsonResponse({ roleInfo: { role: 'x' } }),
  });
  assert.equal(noSpeed.transient, true);

  const invalidPort = await measureDownloadSpeed({ hostname: '1.2.3.4', port: 0 }, { fetchImpl: async () => {
    throw new Error('should not be called');
  } });
  assert.equal(invalidPort.transient, false);
});

function stateWithNodes(entries) {
  const state = createState();
  for (const [key, overrides] of Object.entries(entries)) {
    state.nodes[key] = { ...createNode(parseEndpoint(key)), ...overrides };
  }
  return state;
}

const baseOptions = { intervalMs: 0, zeroRetryDelayMs: 0, logger: silentLogger() };

test('runSpeedPhase：达标节点写入速度，偏低节点累计失败后淘汰', async () => {
  resetSpeedRuntime();
  const state = stateWithNodes({
    '1.1.1.1:443': { st: STATUS.GEO },
    '2.2.2.2:443': { st: STATUS.GEO },
  });
  const fetchImpl = speedFetch({
    '1.1.1.1:443': { downloadSpeed: '120 MB/s' },
    '2.2.2.2:443': { downloadSpeed: '10 MB/s' },
  });

  const first = await runSpeedPhase(state, { ...baseOptions, fetchImpl, now: () => 5000 });
  assert.equal(first.ok, 1);
  assert.equal(first.slow, 1);
  assert.equal(state.nodes['1.1.1.1:443'].st, STATUS.DONE);
  assert.equal(state.nodes['1.1.1.1:443'].mbps, 120);
  assert.equal(state.nodes['1.1.1.1:443'].at, 5000);
  assert.equal(state.nodes['2.2.2.2:443'].st, STATUS.GEO);
  assert.equal(state.nodes['2.2.2.2:443'].sf, 1);

  await runSpeedPhase(state, { ...baseOptions, fetchImpl, now: () => 6000 });
  const third = await runSpeedPhase(state, { ...baseOptions, fetchImpl, now: () => 7000 });
  assert.equal(third.dead, 1);
  assert.equal(state.nodes['2.2.2.2:443'].st, STATUS.SKIP);
  assert.equal(state.nodes['2.2.2.2:443'].why, 'dead');
});

test('runSpeedPhase：两次确认「0 KB/s 且 TCP 不通」才淘汰', async () => {
  resetSpeedRuntime();
  const state = stateWithNodes({ '1.1.1.1:443': { st: STATUS.GEO } });
  const fetchImpl = speedFetch({ '1.1.1.1:443': { downloadSpeed: '0 KB/s', tcpOk: false } });

  const stats = await runSpeedPhase(state, { ...baseOptions, fetchImpl });
  assert.equal(stats.measured, 1);
  assert.equal(stats.retried, 1);
  assert.equal(stats.dead, 1);
  assert.equal(state.nodes['1.1.1.1:443'].st, STATUS.SKIP);
  assert.equal(state.nodes['1.1.1.1:443'].mbps, null);
});

test('runSpeedPhase：0 KB/s 重测后恢复速度则按实测结果判定', async () => {
  resetSpeedRuntime();
  const state = stateWithNodes({ '1.1.1.1:443': { st: STATUS.GEO } });
  const fetchImpl = speedFetch({
    '1.1.1.1:443': [{ downloadSpeed: '0 KB/s', tcpOk: true }, { downloadSpeed: '120 MB/s' }],
  });

  const stats = await runSpeedPhase(state, { ...baseOptions, fetchImpl, now: () => 5000 });
  assert.equal(stats.retried, 1);
  assert.equal(stats.ok, 1);
  assert.equal(stats.dead, 0);
  assert.equal(state.nodes['1.1.1.1:443'].st, STATUS.DONE);
  assert.equal(state.nodes['1.1.1.1:443'].mbps, 120);
});

test('runSpeedPhase：0 KB/s 两次都测不出但 TCP 连通，计为失败而非不可用', async () => {
  resetSpeedRuntime();
  const state = stateWithNodes({ '1.1.1.1:443': { st: STATUS.GEO } });
  const fetchImpl = speedFetch({ '1.1.1.1:443': { downloadSpeed: '0 KB/s', tcpOk: true } });

  const stats = await runSpeedPhase(state, { ...baseOptions, fetchImpl });
  assert.equal(stats.dead, 0);
  assert.equal(stats.slow, 1);
  assert.equal(state.nodes['1.1.1.1:443'].st, STATUS.GEO);
  assert.equal(state.nodes['1.1.1.1:443'].sf, 1);
});

test('runSpeedPhase：0 KB/s 但预算不足无法重测时延后', async () => {
  resetSpeedRuntime();
  const state = stateWithNodes({ '1.1.1.1:443': { st: STATUS.GEO } });
  const fetchImpl = speedFetch({ '1.1.1.1:443': { downloadSpeed: '0 KB/s', tcpOk: false } });

  const stats = await runSpeedPhase(state, { ...baseOptions, budget: createBudget(60000, 1), fetchImpl });
  assert.equal(stats.retried, 0);
  assert.equal(stats.deferred, 1);
  assert.equal(stats.dead, 0);
  assert.equal(state.nodes['1.1.1.1:443'].st, STATUS.GEO);
});

test('runSpeedPhase：整轮大面积 0 速度视为测速站异常，不计失败', async () => {
  resetSpeedRuntime();
  const entries = {};
  const results = {};
  for (let i = 1; i <= 6; i++) {
    entries[`1.1.1.${i}:443`] = { st: STATUS.GEO };
    results[`1.1.1.${i}:443`] = { downloadSpeed: '0 KB/s', tcpOk: true };
  }
  const state = stateWithNodes(entries);

  const stats = await runSpeedPhase(state, { ...baseOptions, fetchImpl: speedFetch(results) });
  assert.equal(stats.degraded, true);
  assert.equal(stats.dead, 0);
  assert.equal(stats.slow, 0);
  for (const node of Object.values(state.nodes)) {
    assert.equal(node.st, STATUS.GEO);
    assert.equal(node.sf, 0);
  }
});

test('runSpeedPhase：站点故障不计入节点失败', async () => {
  resetSpeedRuntime();
  const state = stateWithNodes({ '1.1.1.1:443': { st: STATUS.GEO } });
  const fetchImpl = speedFetch({ '1.1.1.1:443': { status: 500 } });

  const stats = await runSpeedPhase(state, { ...baseOptions, fetchImpl });
  assert.equal(stats.transient, 1);
  assert.equal(state.nodes['1.1.1.1:443'].sf, 0);
  assert.equal(state.nodes['1.1.1.1:443'].st, STATUS.GEO);
});

test('runSpeedPhase：429 触发熔断后等待配额恢复继续本轮', async () => {
  resetSpeedRuntime();
  const state = stateWithNodes({
    '1.1.1.1:443': { st: STATUS.GEO },
    '2.2.2.2:443': { st: STATUS.GEO },
  });
  const fetchImpl = speedFetch({
    '1.1.1.1:443': { status: 429 },
    '2.2.2.2:443': { downloadSpeed: '100 MB/s' },
  });

  let clock = 0;
  const slept = [];
  const stats = await runSpeedPhase(state, {
    ...baseOptions,
    fetchImpl,
    now: () => clock,
    sleepImpl: async ms => {
      slept.push(ms);
      clock += ms;
    },
  });

  assert.equal(stats.measured, 2);
  assert.equal(stats.ok, 1);
  assert.equal(stats.deferred, 1);
  assert.equal(state.nodes['2.2.2.2:443'].st, STATUS.DONE);
  assert.ok(slept.some(ms => ms >= SPEED.CIRCUIT_COOLDOWN_MS), '应等待熔断窗口');
  resetSpeedRuntime();
});

test('runSpeedPhase：熔断中且预算不够等待时剩余节点延后', async () => {
  resetSpeedRuntime();
  const state = stateWithNodes({
    '1.1.1.1:443': { st: STATUS.GEO },
    '2.2.2.2:443': { st: STATUS.GEO },
  });
  const fetchImpl = speedFetch({
    '1.1.1.1:443': { status: 429 },
    '2.2.2.2:443': { downloadSpeed: '100 MB/s' },
  });

  let clock = 0;
  const stats = await runSpeedPhase(state, {
    ...baseOptions,
    budget: createBudget(SPEED.CIRCUIT_COOLDOWN_MS + SPEED.TIMEOUT_MS - 1, 10),
    fetchImpl,
    now: () => clock,
    sleepImpl: async ms => {
      clock += ms;
    },
  });

  assert.equal(stats.measured, 1);
  assert.equal(stats.deferred, 2);
  assert.equal(state.nodes['2.2.2.2:443'].st, STATUS.GEO);
  resetSpeedRuntime();
});

test('runSpeedPhase：熔断期内新的一轮直接延后', async () => {
  resetSpeedRuntime();
  const state = stateWithNodes({ '1.1.1.1:443': { st: STATUS.GEO } });
  const fetchImpl = speedFetch({ '1.1.1.1:443': { status: 429 } });

  let clock = 0;
  const options = {
    ...baseOptions,
    fetchImpl,
    now: () => clock,
    sleepImpl: async ms => {
      clock += ms;
    },
  };

  await runSpeedPhase(state, options);
  const second = await runSpeedPhase(state, { ...options, budget: createBudget(1000, 10) });
  assert.equal(second.measured, 0);
  assert.equal(second.deferred, 1);
  resetSpeedRuntime();
});

test('runSpeedPhase：过期成品复测完成前保持原速度', async () => {
  resetSpeedRuntime();
  const now = 10_000_000_000;
  const state = stateWithNodes({
    '1.1.1.1:443': { st: STATUS.DONE, mbps: 300, at: now - SPEED.RESULT_TTL_MS - 1 },
    '2.2.2.2:443': { st: STATUS.DONE, mbps: 200, at: now - 1000 },
  });
  const fetchImpl = speedFetch({ '1.1.1.1:443': { downloadSpeed: '80 MB/s' } });

  const stats = await runSpeedPhase(state, { ...baseOptions, fetchImpl, now: () => now });
  assert.equal(stats.measured, 1);
  assert.equal(state.nodes['1.1.1.1:443'].mbps, 80);
  assert.equal(state.nodes['2.2.2.2:443'].mbps, 200);
  assert.equal(state.nodes['2.2.2.2:443'].at, now - 1000);
});

test('runSpeedPhase：输出中的节点复测不达标时保留旧速度继续输出', async () => {
  resetSpeedRuntime();
  const now = 10_000_000_000;
  const state = stateWithNodes({
    '1.1.1.1:443': { st: STATUS.DONE, mbps: 300, at: now - SPEED.RESULT_TTL_MS - 1 },
  });
  const fetchImpl = speedFetch({ '1.1.1.1:443': { downloadSpeed: '5 MB/s' } });

  const stats = await runSpeedPhase(state, { ...baseOptions, fetchImpl, now: () => now });
  assert.equal(stats.kept, 1);
  assert.equal(stats.slow, 0);
  assert.equal(state.nodes['1.1.1.1:443'].mbps, 300);
  assert.equal(state.nodes['1.1.1.1:443'].at, now - SPEED.RESULT_TTL_MS - 1);
  assert.equal(state.nodes['1.1.1.1:443'].sf, 0);
  assert.equal(state.nodes['1.1.1.1:443'].st, STATUS.DONE);
});

test('runSpeedPhase：输出中的节点复测不可用时仍保留旧速度', async () => {
  resetSpeedRuntime();
  const now = 10_000_000_000;
  const state = stateWithNodes({
    '1.1.1.1:443': { st: STATUS.DONE, mbps: 300, at: now - SPEED.RESULT_TTL_MS - 1 },
  });
  const fetchImpl = speedFetch({ '1.1.1.1:443': { downloadSpeed: '0 KB/s', tcpOk: false } });

  const stats = await runSpeedPhase(state, { ...baseOptions, fetchImpl, now: () => now });
  assert.equal(stats.kept, 1);
  assert.equal(stats.dead, 0);
  assert.equal(state.nodes['1.1.1.1:443'].st, STATUS.DONE);
  assert.equal(state.nodes['1.1.1.1:443'].mbps, 300);
});

test('runSpeedPhase：输出中的节点复测达标后刷新速度且不再过期', async () => {
  resetSpeedRuntime();
  const now = 10_000_000_000;
  const state = stateWithNodes({
    '1.1.1.1:443': { st: STATUS.DONE, mbps: 300, at: now - SPEED.RESULT_TTL_MS - 1 },
  });
  const fetchImpl = speedFetch({ '1.1.1.1:443': { downloadSpeed: '80 MB/s' } });

  const stats = await runSpeedPhase(state, { ...baseOptions, fetchImpl, now: () => now });
  assert.equal(stats.ok, 1);
  assert.equal(stats.admitted, 0);
  assert.equal(stats.evicted, 0);
  assert.equal(state.nodes['1.1.1.1:443'].mbps, 80);
  assert.equal(state.nodes['1.1.1.1:443'].at, now);
});

test('runSpeedPhase：新合格节点替换最慢的过期节点', async () => {
  resetSpeedRuntime();
  const now = 10_000_000_000;
  const staleAt = now - SPEED.RESULT_TTL_MS - 1;
  const state = stateWithNodes({
    '1.1.1.1:443': { st: STATUS.DONE, mbps: 300, at: staleAt },
    '2.2.2.2:443': { st: STATUS.DONE, mbps: 120, at: staleAt },
    '3.3.3.3:443': { st: STATUS.GEO },
  });
  const fetchImpl = speedFetch({
    '1.1.1.1:443': { downloadSpeed: '5 MB/s' },
    '2.2.2.2:443': { downloadSpeed: '5 MB/s' },
    '3.3.3.3:443': { downloadSpeed: '60 MB/s' },
  });

  const stats = await runSpeedPhase(state, { ...baseOptions, fetchImpl, now: () => now });
  assert.equal(stats.admitted, 1);
  assert.equal(stats.evicted, 1);
  // 最慢的过期节点 2.2.2.2（120）被替换，回到待测速队列且速度清空
  assert.equal(state.nodes['2.2.2.2:443'].st, STATUS.GEO);
  assert.equal(state.nodes['2.2.2.2:443'].mbps, null);
  assert.equal(state.nodes['2.2.2.2:443'].region !== undefined, true);
  // 较快的 1.1.1.1 保留旧速度继续输出
  assert.equal(state.nodes['1.1.1.1:443'].st, STATUS.DONE);
  assert.equal(state.nodes['1.1.1.1:443'].mbps, 300);
  assert.equal(state.nodes['3.3.3.3:443'].st, STATUS.DONE);
  assert.equal(state.nodes['3.3.3.3:443'].mbps, 60);
});

test('runSpeedPhase：输出达上限时新节点必须更快才能替换最慢节点', async () => {
  resetSpeedRuntime();
  const now = 10_000_000_000;
  const entries = {};
  const results = {};
  for (let i = 1; i <= SPEED.MAX_OUTPUT; i++) {
    entries[`1.1.1.${i}:443`] = { st: STATUS.DONE, mbps: 100 + i, at: now };
    results[`1.1.1.${i}:443`] = { downloadSpeed: '5 MB/s' };
  }
  entries['9.9.9.9:443'] = { st: STATUS.GEO };
  results['9.9.9.9:443'] = { downloadSpeed: '50 MB/s' };
  const state = stateWithNodes(entries);

  const stats = await runSpeedPhase(state, { ...baseOptions, fetchImpl: speedFetch(results), now: () => now });
  assert.equal(stats.admitted, 0);
  assert.equal(stats.rejected, 1);
  assert.equal(stats.evicted, 0);
  assert.equal(state.nodes['9.9.9.9:443'].st, STATUS.GEO);
  assert.equal(state.nodes['9.9.9.9:443'].mbps, null);
  // 输出里的节点一个都没被换掉
  for (let i = 1; i <= SPEED.MAX_OUTPUT; i++) {
    assert.equal(state.nodes[`1.1.1.${i}:443`].st, STATUS.DONE);
  }
});

test('runSpeedPhase：预算耗尽时剩余节点延后', async () => {
  resetSpeedRuntime();
  const state = stateWithNodes({
    '1.1.1.1:443': { st: STATUS.GEO },
    '2.2.2.2:443': { st: STATUS.GEO },
  });
  const budget = createBudget(60000, 1);
  const fetchImpl = speedFetch({
    '1.1.1.1:443': { downloadSpeed: '120 MB/s' },
    '2.2.2.2:443': { downloadSpeed: '120 MB/s' },
  });

  const stats = await runSpeedPhase(state, { ...baseOptions, budget, fetchImpl });
  assert.equal(stats.measured, 1);
  assert.equal(stats.deferred, 1);
});
