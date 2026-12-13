import assert from 'node:assert/strict';
import test from 'node:test';

import { GEO } from '../src/config.js';
import { lookupBatch, resetGeoRuntime, vote } from '../src/core/geo.js';
import { createNode, createState, STATUS } from '../src/core/model.js';
import { runGeoPhase } from '../src/core/pipeline.js';
import { parseEndpoint } from '../src/lib/ip.js';
import { createBudget } from '../src/lib/util.js';
import { geoFetch, silentLogger } from './helpers.js';

const IP = '67.230.162.123';
const CF_IP = '1.1.1.1';

test('vote：两家一致即可采纳', () => {
  const winner = vote([
    { source: 'ip-api', code: 'US', name: 'United States' },
    { source: 'geojs', code: 'US', name: 'United States' },
    { source: 'countries.dev', code: 'CA', name: 'Canada' },
  ]);
  assert.equal(winner.code, 'US');
  assert.equal(winner.weight, 2);
});

test('vote：countries.dev 无法推翻两家一致', () => {
  const winner = vote([
    { source: 'ip-api', code: 'US' },
    { source: 'geojs', code: 'US' },
    { source: 'countries.dev', code: 'SG' },
  ]);
  assert.equal(winner.code, 'US');
});

test('vote：仅 countries.dev 有结果时达不到多数', () => {
  assert.equal(
    vote([
      { source: 'countries.dev', code: 'SE' },
      { source: 'ip-api', code: null },
    ]),
    null
  );
});

test('vote：降级后单源即可采纳', () => {
  const winner = vote([{ source: 'countries.dev', code: 'SE' }], { degraded: true });
  assert.equal(winner.code, 'SE');
  assert.equal(winner.weight, 0.5);
});

test('vote：两家互相矛盾且无第三家支持时不采纳', () => {
  assert.equal(
    vote([
      { source: 'ip-api', code: 'US' },
      { source: 'geojs', code: 'SG' },
    ]),
    null
  );
  const third = vote([
    { source: 'ip-api', code: 'US' },
    { source: 'geojs', code: 'SG' },
    { source: 'countries.dev', code: 'US' },
  ]);
  assert.equal(third.code, 'US');
  assert.equal(third.weight, 1.5);
});

test('vote：忽略未知源与非法代码', () => {
  assert.equal(vote([]), null);
  assert.equal(vote([{ source: 'unknown', code: 'US' }]), null);
  assert.equal(vote([{ source: 'ip-api', code: 'UN' }]), null);
  assert.equal(vote([{ source: 'ip-api', code: 'USA' }]), null);
});

test('lookupBatch：汇总三源答案并识别 Cloudflare', async () => {
  const fetchImpl = geoFetch({
    ipApi: {
      [IP]: { countryCode: 'US', as: 'AS25820 IT7', isp: 'IT7', org: 'Cluster Logic', country: 'United States' },
      [CF_IP]: { countryCode: 'AU', as: 'AS13335 Cloudflare, Inc.', isp: 'Cloudflare', org: '' },
    },
    countriesDev: { [IP]: 'CA' },
    geojs: { [IP]: 'US' },
  });

  const lookup = await lookupBatch([IP, CF_IP], { fetchImpl });
  assert.equal(lookup.blocked.has(CF_IP), true);
  assert.deepEqual(lookup.answers.get(IP).map(answer => answer.source).sort(), [
    'countries.dev',
    'geojs',
    'ip-api',
  ]);
  assert.equal(lookup.totalFailure, false);
  assert.deepEqual(lookup.statuses, { 'ip-api': 'ok', 'countries.dev': 'ok', geojs: 'ok' });
});

test('lookupBatch：某源失败时不影响其他源', async () => {
  const fetchImpl = geoFetch(
    { ipApi: { [IP]: { countryCode: 'US' } }, geojs: { [IP]: 'US' } },
    { countriesDev: 429 }
  );
  const lookup = await lookupBatch([IP], { fetchImpl });
  assert.equal(lookup.statuses['countries.dev'], 'rate_limited');
  assert.equal(lookup.totalFailure, false);
  assert.equal(lookup.answers.get(IP).length, 2);
});

test('lookupBatch：三源全部失败时标记 totalFailure', async () => {
  const fetchImpl = geoFetch({}, { ipApi: 429, countriesDev: 500, geojs: 429 });
  const lookup = await lookupBatch([IP], { fetchImpl });
  assert.equal(lookup.totalFailure, true);
});

function stateWith(...keys) {
  const state = createState();
  for (const key of keys) state.nodes[key] = createNode(parseEndpoint(key));
  return state;
}

test('runGeoPhase：归属成功后进入待测速并写入地区', async () => {
  resetGeoRuntime();
  const state = stateWith(`${IP}:443`);
  const fetchImpl = geoFetch({
    ipApi: { [IP]: { countryCode: 'US', country: 'United States' } },
    geojs: { [IP]: 'US' },
    countriesDev: { [IP]: 'CA' },
  });

  const stats = await runGeoPhase(state, { fetchImpl, logger: silentLogger() });
  const node = state.nodes[`${IP}:443`];
  assert.equal(node.st, STATUS.GEO);
  assert.equal(node.region, 'US美国');
  assert.equal(stats.resolved, 1);
  assert.equal(stats.changed, true);
});

test('runGeoPhase：中国大陆与 Cloudflare 节点被跳过', async () => {
  resetGeoRuntime();
  const state = stateWith(`${IP}:443`, `${CF_IP}:443`);
  const fetchImpl = geoFetch({
    ipApi: {
      [IP]: { countryCode: 'CN', country: 'China' },
      [CF_IP]: { countryCode: 'AU', as: 'AS13335 Cloudflare, Inc.' },
    },
    geojs: { [IP]: 'CN' },
  });

  const stats = await runGeoPhase(state, { fetchImpl, logger: silentLogger() });
  assert.equal(state.nodes[`${IP}:443`].st, STATUS.SKIP);
  assert.equal(state.nodes[`${IP}:443`].why, 'cn');
  assert.equal(state.nodes[`${CF_IP}:443`].st, STATUS.SKIP);
  assert.equal(state.nodes[`${CF_IP}:443`].why, 'cf');
  assert.equal(stats.skipped, 2);
});

test('runGeoPhase：已测速但缺地区的节点只回填地区，不重新排队', async () => {
  resetGeoRuntime();
  const state = createState();
  state.nodes[`${IP}:443`] = {
    ...createNode(parseEndpoint(`${IP}:443`)),
    st: STATUS.DONE,
    mbps: 211,
    at: 1000,
  };
  const fetchImpl = geoFetch({
    ipApi: { [IP]: { countryCode: 'US', country: 'United States' } },
    geojs: { [IP]: 'US' },
  });

  const stats = await runGeoPhase(state, { fetchImpl, now: () => 5000, logger: silentLogger() });
  const node = state.nodes[`${IP}:443`];
  assert.equal(node.st, STATUS.DONE);
  assert.equal(node.region, 'US美国');
  assert.equal(node.mbps, 211);
  assert.equal(node.at, 1000);
  assert.equal(stats.resolved, 1);
});

test('runGeoPhase：长期无法确认归属的节点最终放行测速', async () => {
  resetGeoRuntime();
  const state = stateWith(`${IP}:443`);
  // ip-api 与 geojs 互相矛盾，countries.dev 权重不足以打破平票。
  const fetchImpl = geoFetch({
    ipApi: { [IP]: { countryCode: 'US' } },
    geojs: { [IP]: 'SG' },
  });

  for (let round = 0; round < GEO.MAX_ATTEMPTS_PER_NODE; round++) {
    const stats = await runGeoPhase(state, { fetchImpl, now: () => round * 1000, logger: silentLogger() });
    assert.equal(stats.resolved, 0);
  }

  const node = state.nodes[`${IP}:443`];
  assert.equal(node.st, STATUS.GEO);
  assert.equal(node.region, null);
  assert.equal(node.gf, GEO.MAX_ATTEMPTS_PER_NODE);
});

test('runGeoPhase：已测速节点回填失败达到上限后不再重试', async () => {
  resetGeoRuntime();
  const state = createState();
  state.nodes[`${IP}:443`] = {
    ...createNode(parseEndpoint(`${IP}:443`)),
    st: STATUS.DONE,
    mbps: 211,
    at: 1000,
    gf: GEO.MAX_ATTEMPTS_PER_NODE,
  };
  const fetchImpl = geoFetch({ ipApi: { [IP]: { countryCode: 'US' } }, geojs: { [IP]: 'US' } });

  const stats = await runGeoPhase(state, { fetchImpl, logger: silentLogger() });
  assert.equal(stats.batches, 0);
  assert.equal(stats.deferred, 0);
  assert.equal(state.nodes[`${IP}:443`].region, null);
});

test('runGeoPhase：三源全挂时进入冷却且不消耗节点失败次数', async () => {
  resetGeoRuntime();
  const state = stateWith(`${IP}:443`);
  const failing = geoFetch({}, { ipApi: 429, countriesDev: 500, geojs: 500 });

  const first = await runGeoPhase(state, { fetchImpl: failing, now: () => 1000, logger: silentLogger() });
  assert.equal(first.batches, 1);
  assert.equal(state.nodes[`${IP}:443`].gf, 0);

  const second = await runGeoPhase(state, { fetchImpl: failing, now: () => 2000, logger: silentLogger() });
  assert.equal(second.batches, 0);
  assert.equal(second.deferred, 1);

  resetGeoRuntime();
});

test('runGeoPhase：子请求预算不足时整批延后', async () => {
  resetGeoRuntime();
  const state = stateWith('1.1.1.1:443', '2.2.2.2:443', '3.3.3.3:443');
  const budget = createBudget(60000, 2);
  const fetchImpl = geoFetch({
    ipApi: { '1.1.1.1': { countryCode: 'US' } },
    geojs: { '1.1.1.1': 'US' },
  });

  const stats = await runGeoPhase(state, { budget, fetchImpl, logger: silentLogger() });
  assert.equal(stats.batches, 0);
  assert.equal(stats.deferred, 3);
});
