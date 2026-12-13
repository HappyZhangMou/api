import assert from 'node:assert/strict';
import test from 'node:test';

import { KV_KEYS } from '../src/config.js';
import { resetGeoRuntime } from '../src/core/geo.js';
import { STATUS, countByStatus, createState, outputLines } from '../src/core/model.js';
import { runPipeline } from '../src/core/pipeline.js';
import { resetSpeedRuntime } from '../src/core/speed.js';
import { loadState, resetStoreRuntime, saveState } from '../src/core/store.js';
import { extractEndpoints, fetchUpstream, parseLinks, refreshUpstream } from '../src/core/upstream.js';
import { parseEndpoint } from '../src/lib/ip.js';
import { createEnv, silentLogger } from './helpers.js';

const LINKS = 'https://a.example/list\n# 注释\n\nhttps://b.example/list\n';

function upstreamFetch(bodies) {
  return async resource => {
    const url = String(resource);
    const body = bodies[url];
    if (body === undefined) throw new Error(`unexpected upstream url: ${url}`);
    if (typeof body === 'number') return { ok: false, status: body, async text() { return ''; } };
    return { ok: true, status: 200, async text() { return body; } };
  };
}

function combinedFetch({ upstream, geo, speed }) {
  return async (resource, options = {}) => {
    const url = String(resource);
    if (url.includes('ip-api.com') || url.includes('countries.dev') || url.includes('geojs.io')) {
      return geo(resource, options);
    }
    if (url.includes('/api/diag')) return speed(resource, options);
    return upstream(resource, options);
  };
}

test('parseLinks 忽略空行与注释', () => {
  assert.deepEqual(parseLinks(LINKS), ['https://a.example/list', 'https://b.example/list']);
  assert.deepEqual(parseLinks(''), []);
});

test('extractEndpoints 只保留 IP 端点并去重', () => {
  const text = [
    '1.2.3.4:443',
    '1.2.3.4:443',
    '5.6.7.8:8443#备注',
    'cf.example.com:443',
    '2606:4700::1',
    '节点 9.9.9.9:443 延迟 50ms',
    '',
  ].join('\n');

  const { endpoints, skipped } = extractEndpoints(text);
  assert.deepEqual(endpoints.map(endpoint => endpoint.key), ['1.2.3.4:443', '5.6.7.8:8443', '[2606:4700::1]:443']);
  assert.equal(skipped, 2);
});

test('fetchUpstream 合并多个订阅并报告失败链接', async () => {
  const fetchImpl = upstreamFetch({
    'https://a.example/list': '1.2.3.4:443\n5.6.7.8:443\n',
    'https://b.example/list': '1.2.3.4:443\n9.9.9.9:443\n',
  });

  const result = await fetchUpstream(['https://a.example/list', 'https://b.example/list', 'https://c.example/list'], {
    fetchImpl,
  });
  assert.equal(result.successCount, 2);
  assert.deepEqual(result.endpoints.map(endpoint => endpoint.key).sort(), ['1.2.3.4:443', '5.6.7.8:443', '9.9.9.9:443']);
  assert.equal(result.errors.length, 1);
  assert.match(result.errors[0], /Error fetching https:\/\/c\.example\/list/);
});

test('refreshUpstream 首次拉取写入状态文档', async () => {
  resetStoreRuntime();
  const env = createEnv({ [KV_KEYS.LINKS]: LINKS });
  const fetchImpl = upstreamFetch({
    'https://a.example/list': '1.2.3.4:443\n',
    'https://b.example/list': '5.6.7.8:443\n',
  });

  const result = await refreshUpstream(env, { fetchImpl, now: () => 1000, writeIntervalMs: 0 });
  assert.equal(result.added, 2);
  assert.equal(result.hashChanged, true);
  assert.equal(env.LINKS_KV.stats.puts, 1);

  const state = await loadState(env);
  assert.equal(countByStatus(state).total, 2);
  assert.equal(state.lastUpstreamAt, 1000);
});

test('refreshUpstream 上游未变化时不改动节点', async () => {
  resetStoreRuntime();
  const env = createEnv({ [KV_KEYS.LINKS]: LINKS });
  const fetchImpl = upstreamFetch({
    'https://a.example/list': '1.2.3.4:443\n',
    'https://b.example/list': '5.6.7.8:443\n',
  });

  await refreshUpstream(env, { fetchImpl, now: () => 1000, writeIntervalMs: 0 });
  const state = await loadState(env);
  state.nodes['1.2.3.4:443'].st = STATUS.DONE;
  state.nodes['1.2.3.4:443'].mbps = 100;
  state.nodes['1.2.3.4:443'].at = 1000;
  await saveState(env, state, { intervalMs: 0 });

  const again = await refreshUpstream(env, { fetchImpl, now: () => 2000, writeIntervalMs: 0 });
  assert.equal(again.hashChanged, false);
  assert.equal(again.added, 0);
  const reloaded = await loadState(env);
  assert.equal(reloaded.nodes['1.2.3.4:443'].st, STATUS.DONE);
  assert.equal(reloaded.nodes['1.2.3.4:443'].mbps, 100);
});

test('refreshUpstream 部分链接失败时不清理已有节点', async () => {
  resetStoreRuntime();
  const env = createEnv({ [KV_KEYS.LINKS]: LINKS });
  const good = upstreamFetch({
    'https://a.example/list': '1.2.3.4:443\n',
    'https://b.example/list': '5.6.7.8:443\n',
  });
  await refreshUpstream(env, { fetchImpl: good, now: () => 1000, writeIntervalMs: 0 });

  const partial = upstreamFetch({
    'https://a.example/list': '1.2.3.4:443\n',
    'https://b.example/list': 500,
  });
  const result = await refreshUpstream(env, { fetchImpl: partial, now: () => 2000, writeIntervalMs: 0 });
  assert.equal(result.errors.length, 1);

  const state = await loadState(env);
  assert.equal(Object.keys(state.nodes).length, 2);
  assert.ok(state.nodes['5.6.7.8:443']);
});

test('refreshUpstream 全部失败时抛错且不写状态', async () => {
  resetStoreRuntime();
  const env = createEnv({ [KV_KEYS.LINKS]: LINKS });
  const failing = upstreamFetch({ 'https://a.example/list': 500, 'https://b.example/list': 500 });

  await assert.rejects(() => refreshUpstream(env, { fetchImpl: failing, writeIntervalMs: 0 }), /HTTP 500/);
  assert.equal(env.LINKS_KV.stats.puts, 0);
});

test('refreshUpstream 未配置链接时报错', async () => {
  resetStoreRuntime();
  const env = createEnv({});
  await assert.rejects(() => refreshUpstream(env, { fetchImpl: upstreamFetch({}), writeIntervalMs: 0 }), /未配置上游链接/);
});

test('runPipeline：归属 → 测速 → 持久化，读回结果一致', async () => {
  resetStoreRuntime();
  resetGeoRuntime();
  resetSpeedRuntime();

  const env = createEnv({ [KV_KEYS.LINKS]: 'https://a.example/list\n' });
  const fetchImpl = combinedFetch({
    upstream: upstreamFetch({ 'https://a.example/list': '1.2.3.4:443\n5.6.7.8:443\n' }),
    geo: async (resource, options) => {
      if (String(resource).includes('ip-api.com')) {
        return {
          ok: true,
          status: 200,
          async json() {
            return JSON.parse(options.body).map(ip => ({
              status: 'success',
              query: ip,
              countryCode: 'US',
              country: 'United States',
              as: 'AS1',
            }));
          },
        };
      }
      if (String(resource).includes('geojs.io')) {
        return {
          ok: true,
          status: 200,
          async json() {
            const ips = decodeURIComponent(String(resource).split('ip=')[1]).split(',');
            return ips.map(ip => ({ ip, country: 'US', name: 'United States' }));
          },
        };
      }
      return { ok: true, status: 200, async json() { return []; } };
    },
    speed: async resource => {
      const target = new URL(String(resource)).searchParams.get('ip');
      return {
        ok: true,
        status: 200,
        async json() {
          return {
            downloadSpeed: target === '1.2.3.4:443' ? '120 MB/s' : '10 MB/s',
            proxyInfo: { tcpOk: true },
            roleInfo: { role: '节点 | Proxyip' },
          };
        },
      };
    },
  });

  const stats = await runPipeline(env, {
    forceUpstream: true,
    fetchImpl,
    now: () => 10_000,
    writeIntervalMs: 0,
    logger: silentLogger(),
  });

  assert.equal(stats.geo.resolved, 2);
  assert.equal(stats.speed.ok, 1);
  assert.equal(stats.speed.slow, 1);
  assert.equal(stats.counts.servable, 1);

  const state = await loadState(env);
  assert.deepEqual(outputLines(state), ['1.2.3.4:443#US美国|120MB/s']);
  assert.equal(state.nodes['5.6.7.8:443'].st, STATUS.GEO);
  assert.equal(state.nodes['5.6.7.8:443'].sf, 1);
});

test('runPipeline：无变化时不写 KV', async () => {
  resetStoreRuntime();
  resetGeoRuntime();
  resetSpeedRuntime();

  const env = createEnv({});
  const state = createState();
  state.lastUpstreamAt = Date.now();
  state.nodes['1.2.3.4:443'] = {
    hostname: '1.2.3.4',
    port: 443,
    key: '1.2.3.4:443',
    isIp: true,
    st: STATUS.DONE,
    region: 'US美国',
    mbps: 100,
    at: Date.now(),
    gf: 0,
    sf: 0,
    why: null,
  };
  await saveState(env, state, { intervalMs: 0 });
  const writesBefore = env.LINKS_KV.stats.puts;

  const stats = await runPipeline(env, { fetchImpl: async () => { throw new Error('不应发起外部请求'); }, writeIntervalMs: 0, logger: silentLogger() });
  assert.equal(stats.changed, false);
  assert.equal(env.LINKS_KV.stats.puts, writesBefore);
  assert.equal(stats.counts.servable, 1);
});

test('runPipeline：上游拉取失败但已有状态时继续处理', async () => {
  resetStoreRuntime();
  resetGeoRuntime();
  resetSpeedRuntime();

  const env = createEnv({ [KV_KEYS.LINKS]: 'https://a.example/list\n' });
  const state = createState();
  state.lastUpstreamAt = 0;
  state.nodes['9.9.9.9:443'] = {
    hostname: '9.9.9.9',
    port: 443,
    key: '9.9.9.9:443',
    isIp: true,
    st: STATUS.NEW,
    region: null,
    mbps: null,
    at: 0,
    gf: 0,
    sf: 0,
    why: null,
  };
  await saveState(env, state, { intervalMs: 0 });

  const stats = await runPipeline(env, {
    fetchImpl: async () => { throw new Error('network down'); },
    writeIntervalMs: 0,
    logger: silentLogger(),
  });

  assert.match(stats.upstream.error, /network down/);
  assert.equal(stats.error, null);
  assert.equal(stats.counts.total, 1);
});

test('端点解析结果可直接作为节点键', () => {
  assert.equal(parseEndpoint('1.2.3.4:443').key, '1.2.3.4:443');
});
