import assert from 'node:assert/strict';
import test from 'node:test';

import {
  STATUS,
  admitNode,
  countByStatus,
  createNode,
  createState,
  enforceNodeLimit,
  isServable,
  isStale,
  mergeUpstream,
  normalizeState,
  outputLines,
  parseLegacyState,
  requeueNode,
  resetNodes,
  restoreQualifiedDead,
  serializeNode,
} from '../src/core/model.js';
import { SPEED } from '../src/config.js';
import { parseEndpoint } from '../src/lib/ip.js';

function endpoints(...keys) {
  return keys.map(key => parseEndpoint(key));
}

function node(key, overrides = {}) {
  return { ...createNode(parseEndpoint(key)), ...overrides };
}

test('旧版缓存整体转换：保留成品、待测速与跳过节点', () => {
  const legacy = [
    '64.64.253.246:443|135.5MB/s@1797171926401',
    '67.230.162.123:443#US美国|119.2MB/s@1797171923482',
    '109.120.130.45:8443#待测速',
    '74.211.103.140:443#US美国#待测速',
    '1.2.3.4:443#Cloudflare',
    '# Error fetching https://example.com: timeout',
    '',
  ].join('\n');

  const { state, stats } = parseLegacyState(legacy);
  assert.equal(stats.parsed, 5);
  assert.equal(stats.dropped, 0);

  const counts = countByStatus(state, 1797171926401);
  assert.equal(counts.total, 5);
  assert.equal(counts.done, 2);
  assert.equal(counts.geo, 1);
  assert.equal(counts.new, 1);
  assert.equal(counts.skip, 1);

  const lines = outputLines(state);
  assert.deepEqual(lines, [
    '64.64.253.246:443|135.5MB/s',
    '67.230.162.123:443#US美国|119.2MB/s',
  ]);
});

test('输出过滤：未达门槛的成品不输出，且不会补写地区', () => {
  const state = createState();
  state.nodes = {
    'a:443': node('1.1.1.1:443', { st: STATUS.DONE, mbps: 100, at: 1, region: 'US美国' }),
    'b:443': node('2.2.2.2:443', { st: STATUS.DONE, mbps: 39.9, at: 1 }),
    'c:443': node('3.3.3.3:443', { st: STATUS.GEO }),
  };
  const lines = outputLines(state, 40);
  assert.deepEqual(lines, ['1.1.1.1:443#US美国|100MB/s']);
  assert.equal(isServable(state.nodes['b:443'], 40), false);
  assert.equal(isServable(state.nodes['c:443'], 40), false);
});

test('输出按速度降序，同速按端点排序', () => {
  const state = createState();
  state.nodes = {
    'a:443': node('1.1.1.1:443', { st: STATUS.DONE, mbps: 50, at: 1 }),
    'b:443': node('2.2.2.2:443', { st: STATUS.DONE, mbps: 300, at: 1 }),
    'c:443': node('3.3.3.3:443', { st: STATUS.DONE, mbps: 50, at: 1 }),
  };
  assert.deepEqual(outputLines(state), ['2.2.2.2:443|300MB/s', '1.1.1.1:443|50MB/s', '3.3.3.3:443|50MB/s']);
});

test('过期判定：无时间戳视为过期，过期不影响输出', () => {
  const now = 1_000_000_000_000;
  const fresh = node('1.1.1.1:443', { st: STATUS.DONE, mbps: 100, at: now - 60_000 });
  const stale = node('2.2.2.2:443', { st: STATUS.DONE, mbps: 100, at: now - 31 * 60_000 });
  const legacy = node('3.3.3.3:443', { st: STATUS.DONE, mbps: 100, at: 0 });

  assert.equal(isStale(fresh, now), false);
  assert.equal(isStale(stale, now), true);
  assert.equal(isStale(legacy, now), true);
  assert.equal(isServable(stale), true);

  const state = createState();
  state.nodes = { [fresh.key]: fresh, [stale.key]: stale, [legacy.key]: legacy };
  assert.equal(outputLines(state).length, 3);
  assert.equal(countByStatus(state, now).stale, 2);
});

test('serializeNode 保留一位小数与无地区形态', () => {
  assert.equal(serializeNode(node('1.1.1.1:443', { st: STATUS.DONE, mbps: 211 })), '1.1.1.1:443|211MB/s');
  assert.equal(
    serializeNode(node('1.1.1.1:443', { st: STATUS.DONE, mbps: 211.04, region: 'US美国' })),
    '1.1.1.1:443#US美国|211.0MB/s'
  );
  assert.equal(serializeNode(node('1.1.1.1:443', { st: STATUS.DONE, mbps: 0.5 })), '1.1.1.1:443|0.5MB/s');
});

test('mergeUpstream：新增、保留、移除与去重', () => {
  const state = createState();
  state.nodes = {
    '1.1.1.1:443': node('1.1.1.1:443', { st: STATUS.NEW }),
    '2.2.2.2:443': node('2.2.2.2:443', { st: STATUS.NEW }),
  };

  const result = mergeUpstream(state, endpoints('2.2.2.2:443', '3.3.3.3:443', '3.3.3.3:443'), { now: 10 });
  assert.deepEqual(result, { added: 1, kept: 1, removed: 1, requeued: 0, dropped: 0 });
  assert.equal(state.nodes['1.1.1.1:443'], undefined);
  assert.equal(state.nodes['2.2.2.2:443'].st, STATUS.NEW);
  assert.equal(state.nodes['3.3.3.3:443'].st, STATUS.NEW);
});

test('mergeUpstream：上游轮换时保留已测速节点，清理未测速节点', () => {
  const state = createState();
  state.nodes = {
    '1.1.1.1:443': node('1.1.1.1:443', { st: STATUS.DONE, mbps: 100, at: 1 }),
    '2.2.2.2:443': node('2.2.2.2:443', { st: STATUS.GEO }),
    '3.3.3.3:443': node('3.3.3.3:443', { st: STATUS.NEW }),
    '4.4.4.4:443': node('4.4.4.4:443', { st: STATUS.SKIP, why: 'dead', at: 1 }),
  };

  const result = mergeUpstream(state, endpoints('5.5.5.5:443'), { now: 10 });
  assert.equal(result.removed, 3);
  assert.equal(result.added, 1);
  assert.deepEqual(Object.keys(state.nodes).sort(), ['1.1.1.1:443', '5.5.5.5:443']);
  assert.equal(state.nodes['1.1.1.1:443'].mbps, 100);
});

test('mergeUpstream：prune=false 时保留未出现的节点', () => {
  const state = createState();
  state.nodes = { '1.1.1.1:443': node('1.1.1.1:443', { st: STATUS.NEW }) };

  const result = mergeUpstream(state, endpoints('3.3.3.3:443'), { now: 10, prune: false });
  assert.equal(result.removed, 0);
  assert.equal(state.nodes['1.1.1.1:443'].st, STATUS.NEW);
  assert.equal(state.nodes['3.3.3.3:443'].st, STATUS.NEW);
});

test('mergeUpstream：resetAll 重新排队但保留端点', () => {
  const state = createState();
  state.nodes = { '1.1.1.1:443': node('1.1.1.1:443', { st: STATUS.DONE, mbps: 100, at: 1, region: 'US美国' }) };

  const result = mergeUpstream(state, endpoints('1.1.1.1:443'), { now: 10, resetAll: true });
  assert.equal(result.requeued, 1);
  assert.equal(state.nodes['1.1.1.1:443'].st, STATUS.NEW);
  assert.equal(state.nodes['1.1.1.1:443'].region, null);
  assert.equal(state.nodes['1.1.1.1:443'].mbps, null);
});

test('mergeUpstream：长期不可用节点到期后重新排队一次', () => {
  const state = createState();
  const dead = node('1.1.1.1:443', { st: STATUS.SKIP, why: 'dead', at: 0 });
  state.nodes = { '1.1.1.1:443': dead };

  const early = mergeUpstream(state, endpoints('1.1.1.1:443'), { now: 1000 });
  assert.equal(early.requeued, 0);
  assert.equal(state.nodes['1.1.1.1:443'].st, STATUS.SKIP);

  const later = mergeUpstream(state, endpoints('1.1.1.1:443'), { now: 25 * 60 * 60 * 1000 });
  assert.equal(later.requeued, 1);
  assert.equal(state.nodes['1.1.1.1:443'].st, STATUS.NEW);
});

test('resetNodes 清空归属与测速结果', () => {
  const state = createState();
  state.nodes = {
    '1.1.1.1:443': node('1.1.1.1:443', { st: STATUS.DONE, mbps: 100, at: 1, region: 'US美国', sf: 2 }),
    '2.2.2.2:443': node('2.2.2.2:443', { st: STATUS.SKIP, why: 'cn', at: 1 }),
  };
  assert.equal(resetNodes(state), 2);
  for (const item of Object.values(state.nodes)) {
    assert.equal(item.st, STATUS.NEW);
    assert.equal(item.region, null);
    assert.equal(item.mbps, null);
    assert.equal(item.sf, 0);
    assert.equal(item.why, null);
  }
});

test('normalizeState 容忍非法字段与损坏文档', () => {
  assert.equal(normalizeState('not json'), null);
  assert.equal(normalizeState({ nodes: null }), null);

  const state = normalizeState({
    version: 2,
    nodes: {
      '1.1.1.1:443': { st: 'weird', mbps: 'abc', region: 42, key: '1.1.1.1:443' },
      bad: { key: 'not-an-endpoint' },
    },
  });
  assert.equal(Object.keys(state.nodes).length, 1);
  const only = state.nodes['1.1.1.1:443'];
  assert.equal(only.st, STATUS.NEW);
  assert.equal(only.mbps, null);
  assert.equal(only.region, null);
});

test('normalizeState 往返后内容一致', () => {
  const state = createState();
  state.upstreamHash = 'abc';
  state.nodes = { '1.1.1.1:443': node('1.1.1.1:443', { st: STATUS.DONE, mbps: 100.5, at: 5, region: 'US美国' }) };
  const roundTripped = normalizeState(JSON.stringify(state));
  assert.deepEqual(roundTripped, state);
});

test('enforceNodeLimit 优先丢弃已跳过与最旧的节点', () => {
  const state = createState();
  state.nodes = {
    '1.1.1.1:443': node('1.1.1.1:443', { st: STATUS.DONE, mbps: 100, at: 3 }),
    '2.2.2.2:443': node('2.2.2.2:443', { st: STATUS.NEW, at: 2 }),
    '3.3.3.3:443': node('3.3.3.3:443', { st: STATUS.SKIP, why: 'dead', at: 1 }),
  };
  assert.equal(enforceNodeLimit(state, 2), 1);
  assert.equal(state.nodes['3.3.3.3:443'], undefined);
  assert.equal(Object.keys(state.nodes).length, 2);
  assert.equal(enforceNodeLimit(state, 5), 0);
});

test('normalizeState 保留未测速节点的 mbps: null', () => {
  const state = normalizeState({
    nodes: {
      '1.1.1.1:443': { key: '1.1.1.1:443', st: STATUS.GEO, mbps: null, at: 0 },
      '2.2.2.2:443': { key: '2.2.2.2:443', st: STATUS.GEO },
      '3.3.3.3:443': { key: '3.3.3.3:443', st: STATUS.DONE, mbps: 0, at: 5 },
    },
  });
  assert.equal(state.nodes['1.1.1.1:443'].mbps, null);
  assert.equal(state.nodes['2.2.2.2:443'].mbps, null);
  assert.equal(state.nodes['3.3.3.3:443'].mbps, 0);
  assert.equal(isServable(state.nodes['1.1.1.1:443']), false);
});

test('requeueNode 保留归属，丢弃速度与失败计数', () => {
  const item = node('1.1.1.1:443', {
    st: STATUS.DONE,
    mbps: 180,
    at: 12345,
    sf: 2,
    why: 'dead',
    region: 'US美国',
  });
  requeueNode(item);
  assert.equal(item.st, STATUS.GEO);
  assert.equal(item.mbps, null);
  assert.equal(item.at, 0);
  assert.equal(item.sf, 0);
  assert.equal(item.why, null);
  assert.equal(item.region, 'US美国');
});

test('admitNode：输出未达上限时直接加入', () => {
  const now = 10_000;
  const state = createState();
  state.nodes = {
    '1.1.1.1:443': node('1.1.1.1:443', { st: STATUS.DONE, mbps: 100, at: now }),
  };
  const candidate = node('2.2.2.2:443', { st: STATUS.GEO, mbps: 50 });
  state.nodes[candidate.key] = candidate;

  const outcome = admitNode(state, candidate, { maxOutput: 30, now, ttlMs: 1000 });
  assert.deepEqual(outcome, { admitted: true, evicted: null });
  assert.equal(candidate.st, STATUS.DONE);
  assert.equal(candidate.mbps, 50);
});

test('admitNode：替换最慢的过期节点，被替换者回到待测速队列', () => {
  const now = 10_000;
  const staleAt = now - 2000;
  const state = createState();
  state.nodes = {
    '1.1.1.1:443': node('1.1.1.1:443', { st: STATUS.DONE, mbps: 300, at: staleAt }),
    '2.2.2.2:443': node('2.2.2.2:443', { st: STATUS.DONE, mbps: 120, at: staleAt }),
  };
  const candidate = node('3.3.3.3:443', { st: STATUS.GEO, mbps: 45, region: 'US美国' });
  state.nodes[candidate.key] = candidate;

  const outcome = admitNode(state, candidate, { maxOutput: 30, now, ttlMs: 1000 });
  assert.equal(outcome.admitted, true);
  assert.equal(outcome.evicted.key, '2.2.2.2:443');
  assert.equal(candidate.st, STATUS.DONE);
  // 被替换者保留归属但丢弃速度与失败计数
  const evicted = state.nodes['2.2.2.2:443'];
  assert.equal(evicted.st, STATUS.GEO);
  assert.equal(evicted.mbps, null);
  assert.equal(evicted.at, 0);
  assert.equal(evicted.sf, 0);
  // 较快的过期节点不受影响
  assert.equal(state.nodes['1.1.1.1:443'].st, STATUS.DONE);
  assert.equal(state.nodes['1.1.1.1:443'].mbps, 300);
});

test('admitNode：已达上限时必须比最慢输出更快，否则回到待测速队列', () => {
  const now = 10_000;
  const state = createState();
  state.nodes = {
    '1.1.1.1:443': node('1.1.1.1:443', { st: STATUS.DONE, mbps: 100, at: now }),
    '2.2.2.2:443': node('2.2.2.2:443', { st: STATUS.DONE, mbps: 60, at: now }),
  };
  const slower = node('3.3.3.3:443', { st: STATUS.GEO, mbps: 60 });
  state.nodes[slower.key] = slower;

  const rejected = admitNode(state, slower, { maxOutput: 2, now, ttlMs: 1000 });
  assert.deepEqual(rejected, { admitted: false, evicted: null });
  assert.equal(slower.st, STATUS.GEO);
  assert.equal(slower.mbps, null);
  assert.equal(state.nodes['2.2.2.2:443'].st, STATUS.DONE);

  const faster = node('4.4.4.4:443', { st: STATUS.GEO, mbps: 61 });
  state.nodes[faster.key] = faster;
  const admitted = admitNode(state, faster, { maxOutput: 2, now, ttlMs: 1000 });
  assert.equal(admitted.admitted, true);
  assert.equal(admitted.evicted.key, '2.2.2.2:443');
  assert.equal(state.nodes['2.2.2.2:443'].st, STATUS.GEO);
  assert.equal(faster.st, STATUS.DONE);
});

test('restoreQualifiedDead：只恢复曾达标的不可用节点，且幂等', () => {
  const state = createState();
  state.nodes = {
    '1.1.1.1:443': node('1.1.1.1:443', { st: STATUS.SKIP, why: 'dead', mbps: 128.2, at: 999, sf: 3 }),
    '2.2.2.2:443': node('2.2.2.1:443', { st: STATUS.SKIP, why: 'dead', mbps: 5, at: 999 }),
    '3.3.3.3:443': node('3.3.3.3:443', { st: STATUS.SKIP, why: 'cn', mbps: 300, at: 999 }),
    '4.4.4.4:443': node('4.4.4.4:443', { st: STATUS.SKIP, why: 'dead', mbps: null, at: 999 }),
  };

  assert.equal(restoreQualifiedDead(state, { minMbps: SPEED.MIN_MBPS }), 1);
  const restored = state.nodes['1.1.1.1:443'];
  assert.equal(restored.st, STATUS.DONE);
  assert.equal(restored.why, null);
  assert.equal(restored.sf, 0);
  assert.equal(restored.mbps, 128.2);
  // at 归零 → 视为过期，进入复测队列，也可被新的合格节点替换
  assert.equal(isStale(restored, 12345), true);
  assert.equal(isServable(restored), true);

  assert.equal(state.nodes['2.2.2.2:443'].st, STATUS.SKIP);
  assert.equal(state.nodes['3.3.3.3:443'].st, STATUS.SKIP);
  assert.equal(state.nodes['4.4.4.4:443'].st, STATUS.SKIP);
  // 幂等：再次调用不产生新的恢复
  assert.equal(restoreQualifiedDead(state, { minMbps: SPEED.MIN_MBPS }), 0);
});
