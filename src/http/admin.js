/**
 * 管理页：与当前实现保持一致（门槛、节奏、判定口径均从配置注入）。
 */

import { BUDGET, CRON, GEO, LIMITS, SPEED, UPSTREAM } from '../config.js';
import { DEAD_RETRY_MS } from '../core/model.js';
import { escapeHtml } from './respond.js';

const MINUTES_PER_RUN = Math.round(BUDGET.CRON_RUN_MS / 60000);

export function renderAdmin({ links = '', counts = null, lastUpstreamAt = 0, updatedAt = 0 } = {}) {
  const status = counts
    ? `共 ${counts.total} 个节点：可输出 ${counts.servable}，待归属 ${counts.new}，待测速 ${counts.geo}，` +
      `已跳过 ${counts.skip}，待复测 ${counts.stale}`
    : '尚未初始化，请先保存上游链接';
  const upstreamTime = lastUpstreamAt ? new Date(lastUpstreamAt).toISOString().replace('T', ' ').slice(0, 19) + ' UTC' : '从未';
  const stateTime = updatedAt ? new Date(updatedAt).toISOString().replace('T', ' ').slice(0, 19) + ' UTC' : '从未';

  return `<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>节点聚合管理</title>
<style>
  * { box-sizing: border-box; }
  body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; margin: 40px auto; padding: 20px; background: #f5f5f5; line-height: 1.6; max-width: 960px; }
  .container { background: #fff; padding: 30px; border-radius: 12px; box-shadow: 0 2px 10px rgba(0,0,0,.1); }
  h1 { margin-top: 0; color: #333; }
  .info, .status-box, .tips { padding: 15px; border-radius: 8px; margin-bottom: 20px; font-size: 14px; }
  .info { background: #e3f2fd; color: #1565c0; }
  .status-box { background: #f3e5f5; color: #6a1b9a; }
  .tips { background: #fff8e1; color: #5d4037; }
  code { background: #fff; padding: 2px 6px; border-radius: 4px; font-family: monospace; border: 1px solid #bbdefb; }
  .tips code { border-color: #ffe082; }
  textarea { width: 100%; height: 220px; font-family: monospace; font-size: 14px; padding: 12px; border: 1px solid #ddd; border-radius: 8px; resize: vertical; line-height: 1.5; }
  textarea:focus { outline: none; border-color: #2196f3; box-shadow: 0 0 0 3px rgba(33,150,243,.1); }
  .button-row { margin-top: 15px; display: flex; gap: 10px; align-items: center; flex-wrap: wrap; }
  button { padding: 12px 24px; cursor: pointer; background: #2196f3; color: #fff; border: none; border-radius: 8px; font-size: 15px; font-weight: 500; }
  button:hover { background: #1976d2; }
  button:disabled { background: #ccc; cursor: not-allowed; }
  .alt { background: #4caf50; }
  .alt:hover { background: #388e3c; }
  .warn { background: #ff9800; }
  .warn:hover { background: #f57c00; }
  .result { padding: 12px 16px; border-radius: 8px; font-size: 14px; display: none; white-space: pre-wrap; }
  .ok { background: #e8f5e9; color: #2e7d32; border: 1px solid #a5d6a7; }
  .err { background: #ffebee; color: #c62828; border: 1px solid #ef9a9a; }
  ul { margin: 10px 0; padding-left: 20px; }
  li { margin: 6px 0; }
  .meta { color: #777; font-size: 12px; margin-top: 8px; }
</style>
</head>
<body>
<div class="container">
  <h1>节点聚合管理</h1>

  <div class="info">
    <strong>订阅地址：</strong><code>/fetch</code>（或直接用 curl 访问根域名）<br>
    <strong>输出格式：</strong><code>1.2.3.4:443#US美国|211.0MB/s</code>，按速度从快到慢排序<br>
    <strong>状态查询：</strong><code>/status</code> 返回 JSON 统计
  </div>

  <div class="status-box">
    <strong>当前状态：</strong>${escapeHtml(status)}<br>
    <span class="meta">上次拉取上游：${escapeHtml(upstreamTime)} ｜ 状态更新：${escapeHtml(stateTime)}</span>
  </div>

  <p>上游订阅链接，每行一个（以 <code>#</code> 开头的行视为注释）：</p>
  <textarea id="links" placeholder="https://example.com/list1&#10;https://example.com/list2">${escapeHtml(links)}</textarea>

  <div class="button-row">
    <button onclick="save()" id="saveBtn">保存并拉取</button>
    <button onclick="post('/refresh', 'refreshBtn')" id="refreshBtn" class="alt">重新拉取上游</button>
    <button onclick="post('/process-now', 'processBtn')" id="processBtn" class="alt">立即处理一轮</button>
    <button onclick="post('/reprocess', 'reprocessBtn')" id="reprocessBtn" class="warn">全部重新处理</button>
    <button onclick="post('/reset', 'resetBtn')" id="resetBtn" class="warn">强制重建</button>
  </div>
  <div id="result" class="result"></div>

  <div class="tips">
    <h3>处理规则</h3>
    <ul>
      <li><strong>上游：</strong>最多同时拉取 ${UPSTREAM.MAX_SOURCES} 个链接、并发 ${UPSTREAM.CONCURRENCY}；只保留 IP 端点，优选域名与无法解析的行一律剔除；节点上限 ${LIMITS.MAX_NODES}。</li>
      <li><strong>归属：</strong>ip-api、GeoJS 权重 1，countries.dev 权重 0.5（实测该源常与另外两源冲突）；加权得分 ≥ ${GEO.MIN_WEIGHT_MAJORITY} 且严格领先才采纳。单节点失败 ${GEO.SINGLE_SOURCE_AFTER_ROUNDS} 轮后降级为单源，${GEO.MAX_ATTEMPTS_PER_NODE} 轮仍失败则放行测速、地区留空。</li>
      <li><strong>跳过：</strong>ip-api 判定为 Cloudflare（AS13335）的节点、以及归属为中国大陆的节点直接跳过。</li>
      <li><strong>测速：</strong>外部测速站串行请求，间隔 ${SPEED.REQUEST_INTERVAL_MS / 1000} 秒，每轮最多 ${SPEED.MAX_PER_RUN} 个；遇 429/503 立即熔断 ${SPEED.CIRCUIT_COOLDOWN_MS / 1000} 秒。</li>
      <li><strong>门槛：</strong>实测下载速度 ≥ ${SPEED.MIN_MBPS} MB/s 的节点才进入输出，输出上限 ${SPEED.MAX_OUTPUT} 个。</li>
      <li><strong>0 速度重测：</strong>单次 0 KB/s 读数不可靠（实测同一节点波动可达 2.4 倍），等待 ${SPEED.ZERO_RETRY_DELAY_MS / 1000} 秒后重测一次；两次都「0 KB/s 且 TCP 不通」才判定不可用，任一次连通只算「测不出速度」。</li>
      <li><strong>淘汰：</strong>未在输出中的节点连续 ${SPEED.MAX_FAILS} 轮失败才淘汰；淘汰即丢弃历史速度，${Math.round(DEAD_RETRY_MS / 3600000)} 小时后上游刷新时重新排队一次。</li>
      <li><strong>复测：</strong>测速结果超过 ${SPEED.RESULT_TTL_MS / 60000} 分钟后重新排队。复测完成前节点仍按原速度输出；复测不达标也不离开输出，保留旧速度与旧时间戳，直到被新的合格节点替换。</li>
      <li><strong>替换：</strong>新的合格节点优先替换输出中最慢的过期节点；没有过期节点且输出已达上限时，必须比最慢的输出节点更快才替换它，否则回到待测速队列。被替换的节点保留归属、丢弃速度。</li>
      <li><strong>节奏：</strong>每 ${CRON.EVERY_MINUTES} 分钟自动跑一轮（单轮限时 ${MINUTES_PER_RUN} 分钟），距上次拉取上游超过 ${CRON.REFRESH_EVERY_HOURS} 小时则顺带刷新上游。</li>
      <li><strong>读路径只读：</strong><code>/fetch</code> 与 <code>/status</code> 不写 KV、不调用外部接口，未完成节点留在后台继续处理。</li>
    </ul>
  </div>
</div>

<script>
  function show(message, ok) {
    var box = document.getElementById('result');
    box.textContent = message;
    box.className = 'result ' + (ok ? 'ok' : 'err');
    box.style.display = 'block';
  }

  function busy(id, state) {
    var buttons = document.querySelectorAll('button');
    for (var i = 0; i < buttons.length; i++) buttons[i].disabled = state;
    if (id) document.getElementById(id).disabled = state;
  }

  function post(path, id) {
    busy(id, true);
    fetch(path, { method: 'POST' })
      .then(function (res) { return res.text().then(function (body) { return { ok: res.ok, body: body }; }); })
      .then(function (r) { show(r.body || (r.ok ? '完成' : '失败'), r.ok); })
      .catch(function (e) { show('请求失败: ' + e.message, false); })
      .then(function () { busy(id, false); });
  }

  function save() {
    busy('saveBtn', true);
    fetch('/save', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: 'links=' + encodeURIComponent(document.getElementById('links').value)
    })
      .then(function (res) { return res.text().then(function (body) { return { ok: res.ok, body: body }; }); })
      .then(function (r) { show(r.body || (r.ok ? '已保存' : '保存失败'), r.ok); })
      .catch(function (e) { show('请求失败: ' + e.message, false); })
      .then(function () { busy('saveBtn', false); });
  }
</script>
</body>
</html>`;
}
