/**
 * HTTP 路由。
 *
 * 读路径（/fetch、/status、/、/admin）只读 KV，不写状态、不调用外部接口；
 * 写路径（/save、/refresh、/reprocess、/reset、/process-now）显式触发流水线。
 */

import { BUDGET, CRON, GEO, LIMITS, SPEED, UPSTREAM } from '../config.js';
import { isRunning, release, tryAcquire } from '../core/lock.js';
import { countByStatus, outputLines, resetNodes } from '../core/model.js';
import { runPipeline } from '../core/pipeline.js';
import { lookupBatch } from '../core/geo.js';
import { measureDownloadSpeed } from '../core/speed.js';
import { loadLinks, loadState, saveLinks, saveState } from '../core/store.js';
import { refreshUpstream } from '../core/upstream.js';
import { formatMbps } from '../lib/format.js';
import { parseEndpoint } from '../lib/ip.js';
import { createBudget } from '../lib/util.js';
import { renderAdmin } from './admin.js';
import { CORS_HEADERS, html, isBrowserRequest, json, text } from './respond.js';

export async function handleRequest(request, env, ctx) {
  if (!env || !env.LINKS_KV) {
    return text('Error: KV 绑定 "LINKS_KV" 未配置，请检查 wrangler.toml', { status: 500 });
  }

  const url = new URL(request.url);
  if (request.method === 'OPTIONS') {
    return new Response(null, { headers: CORS_HEADERS });
  }

  const path = url.pathname;
  const method = request.method;

  // 读路径：与旧版保持一致，不限制方法，便于各类客户端直接拉取。
  if (path === '/fetch') return handleFetch(env);
  if (path === '/status') return handleStatus(env);
  if (path === '/probe') return handleProbe(url);
  if (path === '/geo') return handleGeoProbe(url);

  if (path === '/save' && method === 'POST') return handleSave(request, env);
  if (path === '/refresh' && method === 'POST') return handleRefresh(env);
  if (path === '/process-now' && method === 'POST') return handleProcessNow(env);
  if (path === '/reprocess' && method === 'POST') return handleReprocess(env);
  if (path === '/reset' && method === 'POST') return handleReset(env);

  if (path === '/' || path === '') {
    return isBrowserRequest(request) ? handleAdmin(env) : handleFetch(env);
  }
  if (path === '/admin') return handleAdmin(env);

  return text('Not Found', { status: 404 });
}

async function handleFetch(env) {
  const state = await loadState(env);
  const lines = state ? outputLines(state) : [];
  const counts = state ? countByStatus(state) : null;
  const pending = counts ? counts.new + counts.geo : 0;

  return text(lines.join('\n'), {
    headers: {
      'Cache-Control': 'no-cache',
      'X-Cache-Status': state ? 'HIT' : 'MISS',
      'X-Output-Count': String(lines.length),
      'X-Pending-Count': String(pending),
    },
  });
}

async function handleStatus(env) {
  const [state, links] = await Promise.all([loadState(env), loadLinks(env)]);
  const counts = state ? countByStatus(state) : null;

  return json({
    ok: Boolean(state),
    counts,
    upstream: {
      links: links.split('\n').map(line => line.trim()).filter(line => line && !line.startsWith('#')).length,
      lastFetchedAt: state ? state.lastUpstreamAt || null : null,
      hash: state ? state.upstreamHash : null,
    },
    updatedAt: state ? state.updatedAt || null : null,
    pipeline: { running: isRunning() },
    config: {
      minMbps: SPEED.MIN_MBPS,
      maxOutput: SPEED.MAX_OUTPUT,
      speedTtlMinutes: SPEED.RESULT_TTL_MS / 60000,
      maxSpeedPerRun: SPEED.MAX_PER_RUN,
      maxGeoPerRun: GEO.MAX_PER_RUN,
      cronMinutes: CRON.EVERY_MINUTES,
      upstreamRefreshHours: CRON.REFRESH_EVERY_HOURS,
      cronBudgetSeconds: BUDGET.CRON_RUN_MS / 1000,
      maxNodes: LIMITS.MAX_NODES,
      maxUpstreamSources: UPSTREAM.MAX_SOURCES,
    },
  });
}

async function handleAdmin(env) {
  const [state, links] = await Promise.all([loadState(env), loadLinks(env)]);
  return html(
    renderAdmin({
      links,
      counts: state ? countByStatus(state) : null,
      lastUpstreamAt: state ? state.lastUpstreamAt : 0,
      updatedAt: state ? state.updatedAt : 0,
    })
  );
}

async function handleProbe(url) {
  const targets = url.searchParams.getAll('ip').slice(0, 5);
  if (targets.length === 0) {
    return text('用法：/probe?ip=1.2.3.4:443&ip=5.6.7.8:443');
  }

  const lines = [];
  for (const target of targets) {
    const endpoint = parseEndpoint(target);
    if (!endpoint) {
      lines.push(`${target}  解析失败`);
      continue;
    }
    const started = Date.now();
    const speed = await measureDownloadSpeed(endpoint);
    const cost = Date.now() - started;
    lines.push(
      speed.error
        ? `${target}  失败: ${speed.error}${speed.transient ? '（测速站侧，不计入节点失败）' : ''}  (耗时 ${cost}ms)`
        : `${target}  角色 ${speed.role || '未知'}  tcpOk=${speed.tcpOk}  下载 ${formatMbps(speed.mbps)} MB/s  (耗时 ${cost}ms)`
    );
  }
  return text(lines.join('\n'));
}

async function handleGeoProbe(url) {
  const ips = url.searchParams
    .getAll('ip')
    .map(value => parseEndpoint(value))
    .filter(endpoint => endpoint && endpoint.isIp)
    .map(endpoint => endpoint.hostname)
    .slice(0, 20);

  if (ips.length === 0) {
    return text('用法：/geo?ip=1.2.3.4&ip=5.6.7.8');
  }

  const lookup = await lookupBatch([...new Set(ips)]);
  const lines = [];
  for (const ip of ips) {
    const answers = lookup.answers.get(ip) || [];
    const rendered = answers.length
      ? answers.map(answer => `${answer.source}=${answer.code}`).join('  ')
      : '-';
    lines.push(`${ip}\n  ${rendered}${lookup.blocked.has(ip) ? '  [Cloudflare]' : ''}`);
  }
  lines.push('', `源状态: ${JSON.stringify(lookup.statuses)}`);
  return text(lines.join('\n'));
}

async function handleSave(request, env) {
  const contentType = request.headers.get('content-type') || '';
  let links;
  if (contentType.includes('application/x-www-form-urlencoded') || contentType.includes('multipart/form-data')) {
    const form = await request.formData();
    links = String(form.get('links') || '');
  } else {
    links = await request.text();
  }

  if (!links.trim()) {
    return text('Save Error: 链接为空', { status: 400 });
  }

  await saveLinks(env, links);
  try {
    const budget = createBudget(BUDGET.HTTP_RUN_MS, BUDGET.SUBREQUESTS);
    const refreshed = await refreshUpstream(env, { force: true, budget });
    return text(
      `已保存并拉取上游：新增 ${refreshed.added}，保留 ${refreshed.kept}，移除 ${refreshed.removed}，` +
        `剔除域名/无效行 ${refreshed.skipped}。节点将由定时任务继续处理。`
    );
  } catch (error) {
    return text(`链接已保存，但拉取上游失败：${error.message}`, { status: 502 });
  }
}

async function handleRefresh(env) {
  try {
    const budget = createBudget(BUDGET.HTTP_RUN_MS, BUDGET.SUBREQUESTS);
    const refreshed = await refreshUpstream(env, { force: true, budget });
    const changed = refreshed.hashChanged || refreshed.added > 0 || refreshed.removed > 0;
    return text(
      changed
        ? `上游已刷新：新增 ${refreshed.added}，保留 ${refreshed.kept}，移除 ${refreshed.removed}，重新排队 ${refreshed.requeued}。`
        : '上游已刷新：内容没有变化，无需重新测速。'
    );
  } catch (error) {
    return text(`Refresh Error: ${error.message}`, { status: 502 });
  }
}

async function handleProcessNow(env) {
  if (!tryAcquire()) {
    return text('已有处理任务在运行，请稍后再试', { status: 409 });
  }
  try {
    const stats = await runPipeline(env, { budgetMs: BUDGET.HTTP_RUN_MS });
    if (stats.error) return text(`Process Error: ${stats.error}`, { status: 502 });
    return text(
      `处理完成：归属 +${stats.geo.resolved}（跳过 ${stats.geo.skipped}，延后 ${stats.geo.deferred}），` +
        `测速 +${stats.speed.ok}（准入 ${stats.speed.admitted}，替换 ${stats.speed.evicted}，保留 ${stats.speed.kept}，` +
        `淘汰 ${stats.speed.dead}，延后 ${stats.speed.deferred}），恢复 ${stats.restored}，` +
        `可输出 ${stats.counts.servable}/${stats.counts.total}，耗时 ${stats.elapsedMs}ms`
    );
  } finally {
    release();
  }
}

async function handleReprocess(env) {
  const state = await loadState(env);
  if (!state) return text('尚未初始化，请先保存上游链接', { status: 404 });

  const count = resetNodes(state);
  state.updatedAt = Date.now();
  await saveState(env, state);
  return text(`已将 ${count} 个节点重置为待归属，将由定时任务重新处理（也可点击「立即处理一轮」）`);
}

async function handleReset(env) {
  try {
    const budget = createBudget(BUDGET.HTTP_RUN_MS, BUDGET.SUBREQUESTS);
    const refreshed = await refreshUpstream(env, { force: true, resetAll: true, budget });    return text(
      `已强制重建：${refreshed.requeued} 个节点重新排队（新增 ${refreshed.added}，` +
        `剔除域名/无效行 ${refreshed.skipped}），将由定时任务继续处理`
    );
  } catch (error) {
    return text(`Reset Error: ${error.message}`, { status: 502 });
  }
}
