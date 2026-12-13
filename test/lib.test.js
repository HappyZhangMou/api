import assert from 'node:assert/strict';
import test from 'node:test';

import { formatRegion } from '../src/lib/countries.js';
import { formatEndpoint, isValidIPv4, isValidIPv6, parseEndpoint } from '../src/lib/ip.js';
import { fetchWithTimeout, mapWithConcurrency } from '../src/lib/net.js';
import { createBudget } from '../src/lib/util.js';
import { createNode, parseLegacyLine } from '../src/core/model.js';

test('IPv4 校验', () => {
  assert.equal(isValidIPv4('1.2.3.4'), true);
  assert.equal(isValidIPv4('255.255.255.255'), true);
  assert.equal(isValidIPv4('256.1.1.1'), false);
  assert.equal(isValidIPv4('1.2.3'), false);
  assert.equal(isValidIPv4('01.2.3.4'), false);
  assert.equal(isValidIPv4('1.2.3.4 '), false);
});

test('IPv6 校验', () => {
  assert.equal(isValidIPv6('2606:4700::1'), true);
  assert.equal(isValidIPv6('::1'), true);
  assert.equal(isValidIPv6('1:2:3:4:5:6:7:8'), true);
  assert.equal(isValidIPv6('1:2:3:4:5:6:7:8:9'), false);
  assert.equal(isValidIPv6('1::2::3'), false);
  assert.equal(isValidIPv6('fe80::1%eth0'), true);
  assert.equal(isValidIPv6('example.com'), false);
});

test('parseEndpoint 只接受整串匹配', () => {
  assert.deepEqual(parseEndpoint('1.2.3.4:443'), {
    hostname: '1.2.3.4',
    port: 443,
    isIp: true,
    key: '1.2.3.4:443',
  });
  assert.equal(parseEndpoint('1.2.3.4').port, 443);
  assert.equal(parseEndpoint('[2606:4700::1]:8443').key, '[2606:4700::1]:8443');
  assert.equal(parseEndpoint('2606:4700::1').isIp, true);
  assert.equal(parseEndpoint('cf.example.com:443').isIp, false);
  // 旧实现用非锚定正则，会从这些行里误抓出 IP。
  assert.equal(parseEndpoint('节点 1.2.3.4:443 延迟 50ms'), null);
  assert.equal(parseEndpoint('1.2.3.4:443#US美国'), null);
});

test('parseEndpoint 拒绝非法端口与非法主机', () => {
  assert.equal(parseEndpoint('1.2.3.4:0'), null);
  assert.equal(parseEndpoint('1.2.3.4:65536'), null);
  assert.equal(parseEndpoint('1.2.3.4:abc'), null);
  assert.equal(parseEndpoint('999.1.1.1:443'), null);
  assert.equal(parseEndpoint('1.2.3.4.5:443'), null);
  assert.equal(parseEndpoint(''), null);
  assert.equal(parseEndpoint(null), null);
});

test('formatEndpoint 给 IPv6 加方括号', () => {
  assert.equal(formatEndpoint('1.2.3.4', 443), '1.2.3.4:443');
  assert.equal(formatEndpoint('2606:4700::1', 443), '[2606:4700::1]:443');
});

test('旧版缓存行解析：成品行有无地区都要能识别', () => {
  const withRegion = parseLegacyLine('67.230.162.123:443#US美国|211.0MB/s@1797168317956');
  assert.equal(withRegion.st, 'done');
  assert.equal(withRegion.region, 'US美国');
  assert.equal(withRegion.mbps, 211);
  assert.equal(withRegion.at, 1797168317956);

  const withoutRegion = parseLegacyLine('67.230.162.123:443|119.2MB/s@1797171923482');
  assert.equal(withoutRegion.st, 'done');
  assert.equal(withoutRegion.region, null);
  assert.equal(withoutRegion.mbps, 119.2);

  const plusSeparator = parseLegacyLine('1.2.3.4:443#JP日本+92MB/s');
  assert.equal(plusSeparator.st, 'done');
  assert.equal(plusSeparator.region, 'JP日本');
  assert.equal(plusSeparator.mbps, 92);
});

test('旧版缓存行解析：待处理标记与跳过原因', () => {
  assert.equal(parseLegacyLine('1.2.3.4:443#未处理').st, 'new');
  // 旧版「地区被剥离」的产物：无地区的 #待测速 重新归属以补回地区。
  assert.equal(parseLegacyLine('1.2.3.4:443#待测速').st, 'new');
  assert.equal(parseLegacyLine('1.2.3.4:443#US美国#待测速').st, 'geo');
  assert.equal(parseLegacyLine('1.2.3.4:443#US美国#待测速').region, 'US美国');
  assert.equal(parseLegacyLine('1.2.3.4:443#Cloudflare').why, 'cf');
  assert.equal(parseLegacyLine('1.2.3.4:443#CN中国#待测速').why, 'cn');
  assert.equal(parseLegacyLine('# Error: HTTP 500'), null);
  assert.equal(parseLegacyLine('cf.example.com:443#待测速'), null);
});

test('地区格式化', () => {
  assert.equal(formatRegion('us'), 'US美国');
  assert.equal(formatRegion('SE', 'Sweden'), 'SE瑞典');
  assert.equal(formatRegion('ZZ', 'Unknownland'), 'ZZUnknownland');
});

test('createBudget 同时受时间与子请求数限制', () => {
  const budget = createBudget(1000, 2);
  assert.equal(budget.exhausted(), false);
  budget.spend(2);
  assert.equal(budget.subrequestsLeft, 0);
  assert.equal(budget.exhausted(), true);

  const expired = createBudget(-1, 10);
  assert.equal(expired.timeExpired(), true);
  assert.equal(expired.exhausted(), true);
});

test('mapWithConcurrency 保持顺序且限制并发', async () => {
  let active = 0;
  let peak = 0;
  const items = [1, 2, 3, 4, 5, 6];
  const result = await mapWithConcurrency(items, 2, async item => {
    active++;
    peak = Math.max(peak, active);
    await new Promise(resolve => setTimeout(resolve, 5));
    active--;
    return item * 2;
  });
  assert.deepEqual(result, [2, 4, 6, 8, 10, 12]);
  assert.ok(peak <= 2, `并发峰值 ${peak} 超过上限`);
});

test('fetchWithTimeout 超时后中止请求', async () => {
  const slow = (resource, options) =>
    new Promise((resolve, reject) => {
      options.signal.addEventListener('abort', () => reject(new Error('aborted')));
    });
  await assert.rejects(() => fetchWithTimeout('https://example.test', {}, 10, slow), /aborted/);
});

test('fetchWithTimeout 成功后清理定时器', async () => {
  const response = await fetchWithTimeout('https://example.test', {}, 50, async () => ({ ok: true }));
  assert.equal(response.ok, true);
});

test('节点键即端点字符串', () => {
  // 裸 IPv6 无法区分地址与端口，一律按地址处理（默认端口 443），带端口必须写方括号。
  assert.equal(parseEndpoint('2606:4700::1:8443').key, '[2606:4700::1:8443]:443');
  const node = createNode(parseEndpoint('[2606:4700::1]:8443'));
  assert.equal(node.key, '[2606:4700::1]:8443');
  assert.equal(node.isIp, true);
});
