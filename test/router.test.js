import assert from 'node:assert/strict';
import test from 'node:test';

import { KV_KEYS } from '../src/config.js';
import { resetGeoRuntime } from '../src/core/geo.js';
import { STATUS, createNode, createState } from '../src/core/model.js';
import { resetSpeedRuntime } from '../src/core/speed.js';
import { resetStoreRuntime, saveState } from '../src/core/store.js';
import { handleRequest } from '../src/http/router.js';
import { parseEndpoint } from '../src/lib/ip.js';
import { createEnv } from './helpers.js';

const LEGACY_CACHE = [
  '64.64.253.246:443|135.5MB/s@1797171926401',
  '67.230.162.123:443#US美国|119.2MB/s@1797171923482',
  '109.120.130.45:8443#待测速',
  '74.211.103.140:443#US美国#待测速',
  '1.2.3.4:443#Cloudflare',
].join('\n');

function request(path, options = {}) {
  return new Request(`https://api.example${path}`, options);
}

function setup(initial = {}) {
  resetStoreRuntime();
  resetGeoRuntime();
  resetSpeedRuntime();
  return createEnv(initial);
}

test('GET /fetch：兼容旧版缓存，输出成品行且不写 KV', async () => {
  const env = setup({ [KV_KEYS.LEGACY_CACHE]: LEGACY_CACHE });

  const response = await handleRequest(request('/fetch'), env);
  const body = await response.text();

  assert.equal(response.status, 200);
  assert.equal(response.headers.get('X-Cache-Status'), 'HIT');
  assert.equal(response.headers.get('X-Output-Count'), '2');
  assert.equal(response.headers.get('X-Pending-Count'), '2');
  assert.deepEqual(body.split('\n'), [
    '64.64.253.246:443|135.5MB/s',
    '67.230.162.123:443#US美国|119.2MB/s',
  ]);
  assert.equal(env.LINKS_KV.stats.puts, 0);
});

test('GET /fetch：无状态时返回空正文与 MISS', async () => {
  const env = setup();
  const response = await handleRequest(request('/fetch'), env);
  assert.equal(response.status, 200);
  assert.equal(await response.text(), '');
  assert.equal(response.headers.get('X-Cache-Status'), 'MISS');
  assert.equal(env.LINKS_KV.stats.puts, 0);
});

test('GET /status：返回各状态计数与当前配置', async () => {
  const env = setup({ [KV_KEYS.LEGACY_CACHE]: LEGACY_CACHE, [KV_KEYS.LINKS]: 'https://a.example/list\n' });

  const response = await handleRequest(request('/status'), env);
  const body = await response.json();

  assert.equal(body.ok, true);
  assert.equal(body.counts.total, 5);
  assert.equal(body.counts.done, 2);
  assert.equal(body.counts.servable, 2);
  assert.equal(body.upstream.links, 1);
  assert.equal(body.config.minMbps, 40);
  assert.equal(env.LINKS_KV.stats.puts, 0);
});

test('根路径：浏览器返回管理页，命令行返回订阅内容', async () => {
  const env = setup({ [KV_KEYS.LEGACY_CACHE]: LEGACY_CACHE });

  const browser = await handleRequest(
    request('/', { headers: { Accept: 'text/html', 'User-Agent': 'Mozilla/5.0' } }),
    env
  );
  assert.match(browser.headers.get('Content-Type'), /text\/html/);
  const page = await browser.text();
  assert.match(page, /节点聚合管理/);
  assert.match(page, /1\.2\.3\.4:443#US美国\|211\.0MB\/s/);

  const cli = await handleRequest(request('/', { headers: { 'User-Agent': 'curl/8.0' } }), env);
  assert.match(cli.headers.get('Content-Type'), /text\/plain/);
  assert.match(await cli.text(), /^64\.64\.253\.246:443\|135\.5MB\/s/m);
});

test('POST /reprocess：重置全部节点并写回', async () => {
  const env = setup();
  const state = createState();
  state.nodes['1.1.1.1:443'] = {
    ...createNode(parseEndpoint('1.1.1.1:443')),
    st: STATUS.DONE,
    mbps: 100,
    at: 1,
    region: 'US美国',
  };
  await saveState(env, state, { intervalMs: 0 });
  const writesBefore = env.LINKS_KV.stats.puts;

  const response = await handleRequest(request('/reprocess', { method: 'POST' }), env);
  assert.equal(response.status, 200);
  assert.match(await response.text(), /1 个节点/);
  assert.equal(env.LINKS_KV.stats.puts, writesBefore + 1);

  const after = await handleRequest(request('/fetch'), env);
  assert.equal(await after.text(), '');
});

test('POST /save：保存链接，上游不可达时仍保留链接并返回 502', async () => {
  const env = setup();
  const response = await handleRequest(
    request('/save', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: 'links=' + encodeURIComponent('http://127.0.0.1:9/list'),
    }),
    env
  );

  assert.equal(response.status, 502);
  assert.match(await response.text(), /链接已保存/);
  assert.equal(env.LINKS_KV.store.get(KV_KEYS.LINKS), 'http://127.0.0.1:9/list');
});

test('写接口只接受 POST，未知路径返回 404', async () => {
  const env = setup();
  const getRefresh = await handleRequest(request('/refresh'), env);
  assert.equal(getRefresh.status, 404);

  const unknown = await handleRequest(request('/nope'), env);
  assert.equal(unknown.status, 404);

  const options = await handleRequest(request('/fetch', { method: 'OPTIONS' }), env);
  assert.equal(options.status, 200);
  assert.equal(options.headers.get('Access-Control-Allow-Origin'), '*');
});

test('缺少 KV 绑定时返回可读错误', async () => {
  const response = await handleRequest(request('/fetch'), {});
  assert.equal(response.status, 500);
  assert.match(await response.text(), /LINKS_KV/);
});
