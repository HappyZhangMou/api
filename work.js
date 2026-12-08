export default {
  async fetch(request, env, ctx) {
    // 全局兜底：任何异常都返回可读信息，避免 1101
    try {
      return await handleRequest(request, env, ctx);
    } catch (e) {
      return new Response(
        `Worker Error: ${e.message}\n\nStack:\n${e.stack || 'none'}`, 
        { status: 500, headers: { 'Content-Type': 'text/plain; charset=utf-8' } }
      );
    }
  },

  // 整点半自动触发聚合（需在 wrangler.toml 配置 crons = ["0 * * * *"]）
  async scheduled(event, env, ctx) {
    try {
      if (event.cron === AGGREGATE_CRON) {
        // 每 3 小时：拉取上游并增量合并（保留已处理结果），然后立即尝试归属。
        // 归属给 5 秒预算，跑不完就留给下一个 */5 cron 继续，避免单 invocation 超时。
        console.log('[Scheduled] Aggregation started at', new Date().toISOString());
        await aggregateLinks(env);
        console.log('[Scheduled] Aggregation completed, starting geo phase.');
        await processIpQueue(env, 5000);
        console.log('[Scheduled] Geo phase done.');
      } else {
        // 处理节点：cron 触发允许 15 分钟，这里用满 10 分钟以提高单轮吞吐。
        await processIpQueue(env, CRON_RUN_BUDGET_MS);
      }
    } catch (e) {
      console.error('[Scheduled] failed:', e.message);
    }
  }
};

async function handleRequest(request, env, ctx) {
  // 检查 KV 绑定
  if (!env || !env.LINKS_KV) {
    return new Response(
      'Error: KV binding "LINKS_KV" not found.\n\n请在 Cloudflare Dashboard > Worker Settings > KV Namespace Bindings 中绑定，或检查 wrangler.toml 配置。', 
      { status: 500, headers: { 'Content-Type': 'text/plain; charset=utf-8' } }
    );
  }

  const url = new URL(request.url);
  const corsHeaders = {
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type',
  };

  if (request.method === 'OPTIONS') {
    return new Response(null, { headers: corsHeaders });
  }

  if (url.pathname === '/save' && request.method === 'POST') {
    return handleSave(request, env, ctx, corsHeaders);
  }

  if (url.pathname === '/fetch') {
    return handleFetch(env, corsHeaders, ctx);
  }

  if (url.pathname === '/refresh' && request.method === 'POST') {
    return handleRefresh(env, ctx, corsHeaders);
  }

  if (url.pathname === '/process-now' && request.method === 'POST') {
    return handleProcessNow(env, ctx, corsHeaders);
  }

  if (url.pathname === '/reprocess' && request.method === 'POST') {
    return handleReprocess(env, ctx, corsHeaders);
  }

  if (url.pathname === '/reset' && request.method === 'POST') {
    return handleReset(env, ctx, corsHeaders);
  }

  if (url.pathname === '/probe') {
    return handleProbe(url);
  }

  if (url.pathname === '/geo') {
    return handleGeoProbe(url);
  }

  if (url.pathname === '/' || url.pathname === '') {
    const accept = request.headers.get('Accept') || '';
    const userAgent = request.headers.get('User-Agent') || '';
    const isBrowser = accept.includes('text/html') || 
      /Mozilla|Chrome|Safari|Firefox|Edge/.test(userAgent);
    
    if (isBrowser) {
      return handleAdmin(env);
    } else {
      return handleFetch(env, corsHeaders, ctx);
    }
  }

  return handleAdmin(env);
}

async function handleSave(request, env, ctx, corsHeaders) {
  try {
    let links;
    const contentType = request.headers.get('content-type') || '';
    
    if (contentType.includes('application/x-www-form-urlencoded') || 
        contentType.includes('multipart/form-data')) {
      const formData = await request.formData();
      links = formData.get('links') || '';
    } else {
      links = await request.text();
    }
    
    await env.LINKS_KV.put('links', links);
    
    // 保存后自动刷新缓存；IP 队列由每分钟 Cron 独立处理。
    try {
      await aggregateLinks(env);
    } catch (e) {
      console.error('Auto refresh after save failed:', e.message);
    }
    
    return new Response('OK', { 
      status: 200,
      headers: { ...corsHeaders, 'Content-Type': 'text/plain' }
    });
  } catch (e) {
    return new Response('Save Error: ' + e.message, { 
      status: 500,
      headers: { ...corsHeaders, 'Content-Type': 'text/plain; charset=utf-8' }
    });
  }
}

// ==================== 核心聚合逻辑（两阶段：先快速缓存，后台处理 IP） ====================

// 并发受限的 map：保持结果顺序，避免一次性打满连接数
async function mapWithConcurrency(items, limit, fn) {
  const results = new Array(items.length);
  let next = 0;
  const workers = Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (true) {
      const index = next++;
      if (index >= items.length) return;
      results[index] = await fn(items[index], index);
    }
  });
  await Promise.all(workers);
  return results;
}

async function aggregateLinks(env) {
  const links = await env.LINKS_KV.get('links');
  if (!links || !links.trim()) {
    throw new Error('No links configured. Please open this page in browser and add links first.');
  }
  
  const urls = links.split('\n')
    .map(l => l.trim())
    .filter(l => l && !l.startsWith('#'));
  
  if (urls.length === 0) {
    throw new Error('No valid links found (all lines are empty or comments).');
  }

  const seen = new Set();
  const allLines = [];
  let successCount = 0;
  let domainSkipped = 0;
  const errors = [];

  // 1. 并行拉取上游链接（受并发与子请求预算限制）
  const fetchTargets = urls.slice(0, AGGREGATE_FETCH_BUDGET);
  if (urls.length > fetchTargets.length) {
    errors.push(`# 已跳过 ${urls.length - fetchTargets.length} 个上游链接（单次拉取预算 ${AGGREGATE_FETCH_BUDGET}）`);
  }

  const fetched = await mapWithConcurrency(fetchTargets, AGGREGATE_CONCURRENCY, async url => {
    try {
      const response = await fetchWithTimeout(url, {
        headers: {
          'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        },
        cf: { cacheTtl: 60 }
      }, 8000);

      if (!response.ok) {
        return { error: `# Error: HTTP ${response.status} for ${url}` };
      }
      return { text: await response.text() };
    } catch (e) {
      return { error: `# Error fetching ${url}: ${e.message}` };
    }
  });

  for (const item of fetched) {
    if (item.error) {
      errors.push(item.error);
      continue;
    }
    successCount++;
    for (const line of item.text.split('\n')) {
      const idx = line.indexOf('#');
      const processed = idx >= 0 ? line.substring(0, idx).trim() : line.trim();

      if (!processed) continue;
      // 只保留 IP:端口，剔除优选域名（形如 cf.example.com:443）。
      // 域名是 Anycast 入口，其"国家"和"延迟"对客户端选点无参考价值，直接丢弃。
      const endpoint = parseEndpoint(processed);
      if (!endpoint || !isIpHostname(endpoint.hostname)) {
        domainSkipped++;
        continue;
      }
      if (!seen.has(processed)) {
        seen.add(processed);
        allLines.push(processed);
      }
    }
  }

  if (successCount === 0) {
    const errorOutput = errors.join('\n') || 'All links failed';
    throw new Error(errorOutput);
  }

  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(`geo-v2\n${allLines.join('\n')}`));
  const upstreamHash = [...new Uint8Array(digest)].map(byte => byte.toString(16).padStart(2, '0')).join('');
  const [oldCached, oldHash] = await Promise.all([
    env.LINKS_KV.get('cached_aggregate'),
    env.LINKS_KV.get('upstream_hash')
  ]);
  if (oldCached && oldHash === upstreamHash) return oldCached;

  // 此处 allLines 已只含 IP:端口，直接进入待测速队列。
  const markedLines = allLines.map(line => `${line}#未处理`);

  // 3. 组装初始输出并立即写入缓存
  let output = markedLines.join('\n');
  if (domainSkipped > 0) {
    console.log(`[Aggregate] 已剔除 ${domainSkipped} 个优选域名（仅保留 IP）`);
  }
  if (errors.length > 0) {
    output += '\n\n' + errors.join('\n');
  }

  // 立即写入缓存，让外部请求可以获取到（带 #未处理 标记）
  await writeCachedAggregate(env, output);
  await env.LINKS_KV.put('upstream_hash', upstreamHash);

  return output;
}

// 同一 key 每秒最多写 1 次；这里强制最小间隔，避免手动连点或多个入口并发写导致 429。
const MIN_WRITE_INTERVAL_MS = 1200;
let lastWriteAt = 0;
let pendingWrite = Promise.resolve();

// cached_aggregate 永久有效，不设 TTL。由 */5 cron 保证内容更新，
// 避免 3 小时过期后触发 aggregateLinks 重复拉取和重复写入。
async function writeCachedAggregate(env, output) {
  // 串行化 + 最小间隔，满足 KV 同 key 1 次/秒的限制。
  const run = async () => {
    const wait = MIN_WRITE_INTERVAL_MS - (Date.now() - lastWriteAt);
    if (wait > 0) await new Promise(resolve => setTimeout(resolve, wait));
    try {
      await env.LINKS_KV.put('cached_aggregate', output);
      lastWriteAt = Date.now();
      return lastWriteAt;
    } catch (e) {
      console.error('[Cache] writeCachedAggregate failed:', e.message);
      throw e;
    }
  };

  const task = pendingWrite.then(run, run);
  pendingWrite = task.catch(() => {});
  return task;
}

// 实例内处理锁：替代 KV 锁。KV 锁每轮要 2 次写入（put+delete），
// 在 Free 计划每天仅 1000 次写入的额度下不可接受。
// 该锁只在当前 isolate 内有效，配合每分钟 cron 已足够避免同一实例内的重复处理；
// 即使多实例同时处理，写回是整份覆盖且结果幂等，最坏情况只是重复测速。
let localProcessing = false;

function tryAcquireLock() {
  if (localProcessing) return false;
  localProcessing = true;
  return true;
}

function releaseLock() {
  localProcessing = false;
}

// ==================== 后台 IP 处理队列 ====================

async function processIpQueue(env, timeBudgetMs = HTTP_RUN_BUDGET_MS) {
  try {
    // 先读一次缓存：没有待处理项且无需门槛剔除时，直接返回避免无谓的加锁与 KV 写入。
    // 门槛剔除（belowThreshold）也要能触发，否则提高门槛后旧结果不会被重判。
    const preview = await env.LINKS_KV.get('cached_aggregate');
    if (!preview) {
      return;
    }
    const hasPending = preview.includes('#未处理') || preview.includes(PENDING_SPEED_MARK);
    const hasBelowThreshold = preview
      .split('\n')
      .some(line => {
        const m = line.match(/\|(\d+(?:\.\d+)?)MB\/s/);
        return m && Number(m[1]) < MIN_SPEED_MBPS;
      });
    const previewSorted = sortLinesBySpeed(preview.split('\n')).join('\n');
    if (!hasPending && !hasBelowThreshold && previewSorted === preview) return;

    // 实例内锁：防止同一实例的 cron / 手动入口并发处理
    if (!tryAcquireLock()) {
      console.log('[Queue] Another run is in progress, skip.');
      return;
    }

    try {
      const current = await env.LINKS_KV.get('cached_aggregate');
      if (!current) return;
      const lines = current.split('\n');

      // 门槛重判：把已测速但低于当前 MIN_SPEED_MBPS 的节点直接剔除。
      // 提高门槛后旧的测速结果不会自动重判（runSpeedPhase 只处理 #待测速），
      // 这里按已有速度值直接清理，不消耗测速站配额。
      let prunedCount = 0;
      for (let i = 0; i < lines.length; i++) {
        const line = lines[i];
        if (!line) continue;
        const m = line.match(/\|(\d+(?:\.\d+)?)MB\/s/);
        if (m && Number(m[1]) < MIN_SPEED_MBPS) {
          lines[i] = null;
          prunedCount++;
        }
      }
      if (prunedCount > 0) {
        console.log(`[Speed] 按 ${MIN_SPEED_MBPS}MB/s 门槛剔除 ${prunedCount} 个已测速低分节点`);
      }

      // 阶段一：归属地解析（优先）。本轮只要做了归属，就不再测速，
      // 严格保证"先完成归属、再抽空测速"，避免测速挤占归属的时间预算。
      const geoStats = await runGeoPhase(env, lines, timeBudgetMs);
      let changed = geoStats.changed || prunedCount > 0;

      // 阶段二：下载测速。仅当本轮没有可做的归属工作、且归属已全部完成时才进行。
      let speedStats = { processed: 0, deleted: 0, deferred: 0 };
      const geoStillPending = lines.some(line => line && line.endsWith('#未处理'));
      if (geoStats.processed === 0 && !geoStillPending) {
        // 读取历史最优速度：测速站自身负载会让同一节点在 0.2-91 MB/s 间剧烈波动，
        // 单轮结果不足以判定质量，故按「历史最高」评估，避免限流低谷期误删。
        let bestSpeeds = {};
        try {
          const rawBest = await env.LINKS_KV.get('best_speeds');
          if (rawBest) bestSpeeds = JSON.parse(rawBest);
        } catch (e) {
          console.warn('[Speed] best_speeds 解析失败，按空表处理:', e.message);
        }
        const previousBest = JSON.stringify(bestSpeeds);
        speedStats = await runSpeedPhase(lines, timeBudgetMs, bestSpeeds);
        // 仅在纪录有更新时写回，控制 KV 写入量（Free 计划 1000 次/天）
        if (JSON.stringify(bestSpeeds) !== previousBest) {
          await env.LINKS_KV.put('best_speeds', JSON.stringify(bestSpeeds), { expirationTtl: 60 * 60 * 24 * 30 });
          console.log('[Speed] 历史最优速度已更新');
        }
        // 处理成功、淘汰、以及失败重写（deferred）都算变更，需写回；
        // 否则本轮无写入，节点会永远停留在同一状态。
        changed = changed || speedStats.processed > 0 || speedStats.deleted > 0 || speedStats.deferred > 0;
      } else if (geoStillPending) {
        console.log('[Queue] Geo phase pending remains; speed phase waits for next round.');
      }

      if (!changed) return;

      const filteredLines = lines.filter(line => line !== null);
      await writeCachedAggregate(env, sortLinesBySpeed(filteredLines).join('\n'));

      console.log(
        `[Queue] Run done. Geo: +${geoStats.processed} (deferred ${geoStats.deferred}, deleted ${geoStats.deleted}), ` +
        `Speed: +${speedStats.processed} (deferred ${speedStats.deferred}, deleted ${speedStats.deleted})`
      );
    } finally {
      releaseLock();
    }
  } catch (e) {
    console.error('[Queue] Error in processIpQueue:', e.message);
  }
}

// 阶段一：把 #未处理 解析为归属地，成功则标记 #地区#待测速，交给阶段二。
async function runGeoPhase(env, lines, timeBudgetMs) {
  const stats = { processed: 0, deferred: 0, deleted: 0, changed: false };
  const startedAt = Date.now();

  const pendingItems = [];
  for (let i = 0; i < lines.length; i++) {
    if (pendingItems.length >= MAX_GEO_PER_RUN) break;
    const line = lines[i];
    if (!line || !line.endsWith('#未处理')) continue;

    const content = line.slice(0, -4);
    const endpoint = parseEndpoint(content);
    if (!endpoint) {
      // 无法解析成测速端点：直接移除，避免永久滞留
      lines[i] = null;
      stats.deleted++;
      stats.changed = true;
      continue;
    }
    pendingItems.push({
      index: i,
      line: content,
      ip: extractIp(content),
      endpoint,
      key: `${endpoint.hostname}:${endpoint.port}`
    });
  }

  if (pendingItems.length === 0) return stats;

  // 批量归属查询：只关心 IP 行，域名行无需归属
  const byIp = new Map();
  for (const item of pendingItems) {
    if (!item.ip) continue;
    const clean = getCleanIp(item.ip);
    if (!byIp.has(clean)) byIp.set(clean, []);
    byIp.get(clean).push(item);
  }
  const uniqueIps = [...byIp.keys()];

  let resolved = new Map();
  if (uniqueIps.length > 0) {
    // 归属源整体故障（限流/不可用）时进入冷却，避免 cron 每 5 分钟、
    // 以及下游每次拉取都重复打满三个外部 API，反过来加重限流。
    if (isGeoLookupCoolingDown()) {
      console.warn('[IP API] lookup cooling down after total failure; skip this round.');
      return stats;
    }
    // 分批查询：每批 100 个 IP、约 5 秒。按时间预算决定本轮跑几批，
    // 聚合后紧接的归属只有 5 秒预算，跑 1 批就停，其余留给下一轮。
    const batches = [];
    for (let i = 0; i < uniqueIps.length; i += BATCH_MAX_IPS) {
      batches.push(uniqueIps.slice(i, i + BATCH_MAX_IPS));
    }
    let batchIndex = 0;
    let status = 'ok';
    for (const batch of batches) {
      if (Date.now() - startedAt > timeBudgetMs) {
        console.warn(`[IP API] 时间预算耗尽，已处理 ${batchIndex}/${batches.length} 批，剩余留给下一轮`);
        break;
      }
      const lookup = await resolveIpLocations(batch, geoFailRounds >= GEO_FAIL_FALLBACK_ROUNDS);
      for (const [k, v] of lookup.resolved) resolved.set(k, v);
      if (lookup.status !== 'ok') status = lookup.status;
      batchIndex++;
    }
    if (status !== 'ok') {
      console.warn(`[IP API] batch lookup status: ${status}; unresolved kept pending.`);
    }
    // 本轮有 IP 行参与查询但一个都没解析出来，记为一轮失败；全部解析则清零。
    if (resolved.size === 0 && batchIndex > 0) {
      noteGeoLookupFailure();
    } else if (resolved.size > 0) {
      resetGeoLookupFailures();
    }
  }

  for (const item of pendingItems) {
    if (Date.now() - startedAt > timeBudgetMs) {
      stats.deferred++;
      continue; // 保持 #未处理
    }


    const clean = getCleanIp(item.ip);
    const result = resolved.get(clean);
    if (result === undefined) {
      // 归属未确认：保留 #未处理，下一轮再试
      stats.deferred++;
      continue;
    }
    if (result === CLOUDFLARE_MARK) {
      lines[item.index] = `${item.line}#Cloudflare`;
      stats.processed++;
      stats.changed = true;
      continue;
    }
    if (result.startsWith('CN')) {
      lines[item.index] = null;
      stats.deleted++;
      stats.changed = true;
      continue;
    }

    lines[item.index] = `${item.line}#${result}${PENDING_SPEED_MARK}`;
    stats.processed++;
    stats.changed = true;
  }

  return stats;
}

// 归属查询失败追踪（实例内状态，多实例间互不影响，属于保守行为）：
// - 一轮查询零结果 → 记一轮失败并冷却 GEO_FAILURE_COOLDOWN_MS；
// - 连续 GEO_FAIL_FALLBACK_ROUNDS 轮失败 → 下一轮起接受单源结果（防止两源
//   长期不可用时多数票永远达不到、节点永久滞留 #未处理）。
let geoFailRounds = 0;
let geoLookupCooldownUntil = 0;
const GEO_FAILURE_COOLDOWN_MS = 10 * 60 * 1000;
const GEO_FAIL_FALLBACK_ROUNDS = 3;

function isGeoLookupCoolingDown() {
  return Date.now() < geoLookupCooldownUntil;
}

function noteGeoLookupFailure() {
  geoFailRounds++;
  geoLookupCooldownUntil = Date.now() + GEO_FAILURE_COOLDOWN_MS;
}

function resetGeoLookupFailures() {
  geoFailRounds = 0;
  geoLookupCooldownUntil = 0;
}

// 测速站自适应限速（令牌桶 + 熔断）。
// 实测该站存在配额：约 10 个令牌、恢复周期约 20-30 秒。
//   - 间隔 20 秒连续 8 次 → 全部 200
//   - 12 次/分钟 → 83% 成功；20 次/分钟 → 10%；30 次/分钟 → 3%
//   - 503 响应仅 0.8-1 秒（快速拒绝），说明是明确配额制而非慢查询
// 因此改为串行 + 最小间隔，并在遇到 503 时立刻熔断，避免浪费配额。
const SPEED_REQUEST_INTERVAL_MS = 1500;
let speedCircuitOpenUntil = 0;      // 熔断器：此时间点前不再请求测速站
const SPEED_CIRCUIT_COOLDOWN_MS = 45 * 1000;

function isSpeedCircuitOpen() {
  return Date.now() < speedCircuitOpenUntil;
}

function tripSpeedCircuit(reason) {
  speedCircuitOpenUntil = Date.now() + SPEED_CIRCUIT_COOLDOWN_MS;
  console.warn(`[Speed] 熔断 ${SPEED_CIRCUIT_COOLDOWN_MS / 1000}s：${reason}`);
}

function resetSpeedCircuit() {
  speedCircuitOpenUntil = 0;
}

// 单个节点的测速结果判定。站点 role 仅用于日志提示，判定一律以实测速度为准。
//
// 关键：测速站被限流/过载时会返回「0 KB/s」而不是 503，且同一节点在限流期
// 与空闲期的速度可能相差数十倍。因此采用「历史最优」判定：
// 本轮得分若刷新纪录则记入 bestSpeeds，淘汰依据是历史最高分而非本轮瞬时值。
function evaluateSpeed(item, speed, bestSpeeds) {
  if (speed.error) return { failed: true, transient: !!speed.transient, why: speed.error };

  const knownBest = Number(bestSpeeds[item.key]) || 0;
  const score = Math.max(speed.mbps, knownBest);
  if (speed.mbps > knownBest) {
    bestSpeeds[item.key] = speed.mbps;
  }

  if (score >= MIN_SPEED_MBPS) {
    const note = speed.mbps < knownBest ? `${formatMbps(score)}MB/s(历史最优)` : `${formatMbps(score)}MB/s`;
    return { line: `${item.line}|${note}`, speed, score };
  }
  // 历史最高仍为 0 且 TCP 不通：可判定为不可用
  if (score <= 0 && !speed.tcpOk) {
    return { deleted: true, why: `TCP 不通且从未测出速度（role=${speed.role || '未知'}）`, speed };
  }
  // 其余（含限流期的 0 速度、以及历史最优仍低于门槛）：交给失败计数
  return {
    failed: true,
    why: score <= 0 ? `速度 0（role=${speed.role || '未知'}）` : `历史最优 ${formatMbps(score)}MB/s < ${MIN_SPEED_MBPS}`,
    speed
  };
}

// 阶段二：对已归属的节点做下载测速，写回 #地区|NMB/s。
// bestSpeeds 为跨轮次的历史最优速度表（key=host:port），用于穿越测速站限流低谷：
// 测速站自身负载会让同一节点在 0.2-91 MB/s 间剧烈波动，单轮结果不足以判定质量。
async function runSpeedPhase(lines, timeBudgetMs, bestSpeeds = {}) {
  const stats = { processed: 0, deferred: 0, deleted: 0 };
  const startedAt = Date.now();

  // 熔断期内直接跳过本轮，把时间留给下一轮
  if (isSpeedCircuitOpen()) {
    console.log('[Speed] 熔断中，跳过本轮测速');
    return stats;
  }

  const speedCache = new Map();
  const targets = [];
  const skipped = [];   // 已有历史最优且达标，无需再测
  for (let i = 0; i < lines.length; i++) {
    if (targets.length >= MAX_SPEED_PER_RUN) break;
    const line = lines[i];
    if (!line || !line.endsWith(PENDING_SPEED_MARK)) continue;
    const content = line.slice(0, -PENDING_SPEED_MARK.length);
    const endpoint = parseEndpoint(content);
    if (!endpoint) {
      lines[i] = null;
      stats.deleted++;
      continue;
    }
    const key = `${endpoint.hostname}:${endpoint.port}`;
    // 已有历史最优且达标：直接标记完成，不再重复请求测速站，
    // 避免每轮重复测同一批节点导致子请求浪费和 503。
    const best = Number(bestSpeeds[key]) || 0;
    if (best >= MIN_SPEED_MBPS) {
      lines[i] = `${content}|${formatMbps(best)}MB/s(历史最优)`;
      stats.processed++;
      skipped.push(key);
      continue;
    }
    targets.push({ index: i, line: content, endpoint, key });
  }

  if (skipped.length > 0) {
    console.log(`[Speed] 跳过 ${skipped.length} 个已达标节点（历史最优）`);
  }
  if (targets.length === 0) return stats;

  function getSpeed(key, endpoint) {
    if (speedCache.has(key)) return speedCache.get(key);
    const p = measureDownloadSpeed(endpoint);
    speedCache.set(key, p);
    return p;
  }

  // 串行 + 最小间隔，匹配测速站配额（并发会瞬间打爆配额）
  const results = [];
  for (const item of targets) {
    if (Date.now() - startedAt > timeBudgetMs || isSpeedCircuitOpen()) {
      results.push({ deferred: true });
      continue;
    }
    const speed = await getSpeed(item.key, item.endpoint);
    // 遇到 503 立刻熔断：本轮剩余节点全部 deferred，不再浪费配额
    if (speed.error && speed.rateLimited) {
      tripSpeedCircuit(`测速站 ${speed.error}`);
      results.push({ deferred: true });
      continue;
    }
    results.push(evaluateSpeed(item, speed, bestSpeeds));
    await new Promise(resolve => setTimeout(resolve, SPEED_REQUEST_INTERVAL_MS));
  }

  // 本轮批量异常检测：若绝大多数目标都测出 0 速度，基本可判定是测速站被限流/抽风，
  // 而不是这些节点同时失效。此时整轮不计入节点失败，避免限流持续多轮后误删健康节点。
  const zeroSpeedCount = results.filter(r => r.speed && r.speed.mbps === 0).length;
  const measuredCount = results.filter(r => r.speed).length;
  const siteDegraded = measuredCount >= 5 && zeroSpeedCount / measuredCount >= 0.8;
  if (siteDegraded) {
    console.warn(`[Speed] 本轮 ${zeroSpeedCount}/${measuredCount} 个目标测出 0 速度，判定测速站异常，本轮不计入节点失败。`);
  }

  for (let i = 0; i < targets.length; i++) {
    const r = results[i];
    if (r.deferred) {
      stats.deferred++;
    } else if (r.failed && r.transient) {
      // 测速站自身故障（超时/429/5xx）：与节点无关，保留 #待测速 但不清零也不累计节点失败次数。
      console.warn(`[Speed] 测速站故障，跳过 ${targets[i].line} → ${r.why}`);
      lines[targets[i].index] = `${targets[i].line}${PENDING_SPEED_MARK}`;
      stats.deferred++;
    } else if (r.failed) {
      // 节点侧失败（速度不达标 / 测速站返回 0 速度）：累计失败次数，连续 MAX_SPEED_FAILS 轮才淘汰。
      // 这是为了避免测速站限流时返回「0 KB/s」被误判成节点不合格而批量误删。
      if (siteDegraded) {
        // 整轮大面积 0 速度 = 站点异常，本轮不计入任何节点的失败次数
        lines[targets[i].index] = `${targets[i].line}${PENDING_SPEED_MARK}`;
        stats.deferred++;
      } else {
        const fails = bumpFailCount(targets[i].line);
        if (fails >= MAX_SPEED_FAILS) {
          console.log(`[Speed] 淘汰 ${targets[i].line}（连续 ${fails} 轮：${r.why}）`);
          lines[targets[i].index] = null;
          speedFailCounts.delete(targets[i].line);
          stats.deleted++;
        } else {
          console.log(`[Speed] 待复测 ${targets[i].line}（第 ${fails}/${MAX_SPEED_FAILS} 次：${r.why}）`);
          lines[targets[i].index] = `${targets[i].line}${PENDING_SPEED_MARK}`;
          stats.deferred++;
        }
      }
    } else if (r.deleted) {
      if (SPEED_DRY_RUN) {
        // 试运行：保留节点并打印本应删除的原因，便于校准门槛
        console.log(`[Speed][DRY-RUN] 将删除 ${targets[i].line} → ${r.why}`);
        lines[targets[i].index] = `${targets[i].line}${PENDING_SPEED_MARK}`;
        speedFailCounts.delete(targets[i].line);
        stats.deferred++;
      } else {
        lines[targets[i].index] = null;
        speedFailCounts.delete(targets[i].line);
        stats.deleted++;
      }
    } else {
      lines[targets[i].index] = r.line;
      speedFailCounts.delete(targets[i].line);
      stats.processed++;
    }
  }

  return stats;
}

// 测速失败计数：同一节点连续失败达到阈值即淘汰，避免永久滞留。
// 节点离开测速队列（成功/淘汰）时必须清除计数，否则 /reprocess 后旧计数
// 会导致提前淘汰；长跑 isolate 中 Map 也会无限增长。
const speedFailCounts = new Map();
const SPEED_FAIL_COUNT_CAP = 10000;

function bumpFailCount(key) {
  const next = (speedFailCounts.get(key) || 0) + 1;
  speedFailCounts.set(key, next);
  // 兜底：异常路径（如预算中断）下计数可能残留，超限即全清，保住上限。
  if (speedFailCounts.size > SPEED_FAIL_COUNT_CAP) speedFailCounts.clear();
  return next;
}

function formatMbps(mbps) {
  return Number.isInteger(mbps) ? String(mbps) : mbps.toFixed(1);
}

// 解析外部测速站返回的「实际下载测速」，统一换算成 MB/s。
function parseSpeedToMbps(text) {
  const match = String(text || '').match(/(\d+(?:\.\d+)?)\s*(GB\/s|MB\/s|KB\/s|B\/s)/i);
  if (!match) return null;
  const value = Number(match[1]);
  if (!Number.isFinite(value)) return null;
  const unit = match[2].toUpperCase();
  const scale = unit === 'GB/S' ? 1024 : unit === 'MB/S' ? 1 : unit === 'KB/S' ? 1 / 1024 : 1 / (1024 * 1024);
  return value * scale;
}

function sortLinesBySpeed(lines) {
  return lines
    .map((line, index) => ({
      line,
      index,
      // 兼容 `|60MB/s` 与 `|60MB/s(历史最优)`；无速度标记的排在后面
      speed: Number((line.match(/\|(\d+(?:\.\d+)?)MB\/s/) || [])[1])
    }))
    .sort((left, right) => {
      const leftMeasured = Number.isFinite(left.speed);
      const rightMeasured = Number.isFinite(right.speed);
      // 快者优先；同速或未测速时保持原有顺序
      if (leftMeasured && rightMeasured) return right.speed - left.speed || left.index - right.index;
      if (leftMeasured) return -1;
      if (rightMeasured) return 1;
      return left.index - right.index;
    })
    .map(item => item.line);
}

// 下游输出过滤：只输出已测速的成品节点。
// 待处理节点（#未处理 / #待测速）仍保留在缓存里由 cron 继续处理，
// 但不输出给下游，避免客户端拿到尚未验证的节点。
function filterFinishedLines(text) {
  const lines = text.split('\n');
  const finished = [];
  const pending = [];

  for (const line of lines) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    // 注释行（含上游拉取错误提示）原样保留
    if (trimmed.startsWith('#')) {
      finished.push(line);
      continue;
    }
    if (/\|(\d+(?:\.\d+)?)MB\/s/.test(line)) {
      finished.push(line);
    } else {
      pending.push(line);
    }
  }

  return {
    output: sortLinesBySpeed(finished).join('\n'),
    pendingCount: pending.length
  };
}

// 下载测速：调用外部测速站的 /api/diag，由该站实际拉取目标并返回下载速度。
// 返回 { mbps } 或 { error }。0 KB/s 等测得结果视为可用数据（速度 0 → 低于下限被删除），
// 只有站点不可达 / 返回体异常才算 error，避免把站点故障当成节点不合格。
// 注意：该接口对非法目标同样返回 200 + downloadSpeed=0 KB/s，因此不能依赖 HTTP 状态判断失败。
// transient=true 表示「测速站自身故障」（超时/429/5xx/非 JSON），与节点本身无关，
// 调用方不能把它计入节点失败次数，否则源站一抽风就会批量误删健康节点。
async function measureDownloadSpeed(endpoint) {
  if (!endpoint) return { error: '未找到可测速端点', transient: false };
  const { hostname, port } = endpoint;
  if (!Number.isInteger(port) || port < 1 || port > 65535) return { error: '端口无效', transient: false };

  const target = `${hostname}:${port}`;
  const url = `${SPEEDTEST_API_URL}?ip=${encodeURIComponent(target)}&_t=${Date.now()}`;

  let resp;
  try {
    resp = await fetchWithTimeout(url, { headers: { Accept: 'application/json' } }, SPEEDTEST_TIMEOUT_MS);
  } catch (e) {
    // 超时 / 网络错误：站点侧问题
    return { error: `测速站请求失败: ${e.message}`, transient: true };
  }
  if (!resp.ok) {
    // 429 限流与 5xx 源站过载都属站点侧问题；4xx 其余情况也按站点侧处理。
    // rateLimited=true 会触发熔断，让调用方立刻停止本轮剩余请求，避免浪费配额。
    const rateLimited = resp.status === 429 || resp.status === 503;
    const transient = rateLimited || resp.status >= 500 || resp.status === 408;
    return { error: `测速站 HTTP ${resp.status}`, transient, rateLimited };
  }

  let data;
  try {
    data = await resp.json();
  } catch (e) {
    return { error: '测速站返回非 JSON', transient: true };
  }
  // /api/diag 用 downloadSpeed；旧版首页字段名是「实际下载测速」，两者都兼容。
  const raw = data ? (data.downloadSpeed ?? data['实际下载测速']) : null;
  if (raw === undefined || raw === null || raw === '') {
    return { error: '测速站未返回下载速度', transient: true };
  }
  const mbps = parseSpeedToMbps(raw);
  if (mbps === null) return { error: `无法解析下载速度: ${raw}`, transient: true };
  const role = data && data.roleInfo ? data.roleInfo.role : null;
  // tcpOk 用于判断「普通IP」这类站点不测速的节点是否真的可达。
  const tcpOk = !!(data && data.proxyInfo && data.proxyInfo.tcpOk);
  return { mbps, role, tcpOk };
}

// 解析测速端点：优先 IP，其次域名。域名行仅用于延迟测试，不参与归属地查询。
function parseEndpoint(line) {
  const bracketed = line.match(/\[([0-9a-fA-F:]+)\](?::(\d+))?/);
  if (bracketed && isValidIPv6(bracketed[1])) {
    return { hostname: bracketed[1], port: normalizePort(bracketed[2]) };
  }

  const ipv4 = line.match(/\b(\d{1,3}(?:\.\d{1,3}){3})(?::(\d+))?\b/);
  if (ipv4 && isValidIPv4(ipv4[1])) {
    return { hostname: ipv4[1], port: normalizePort(ipv4[2]) };
  }

  // 无方括号的裸 IPv6（如 2606:4700::1），需在域名分支之前匹配，
  // 否则会被域名正则漏掉而整行丢弃。
  const bareIpv6 = line.match(/^([0-9a-fA-F:]+)$/);
  if (bareIpv6 && bareIpv6[1].includes(':') && isValidIPv6(bareIpv6[1])) {
    return { hostname: bareIpv6[1], port: normalizePort() };
  }

  const host = line.match(/^([a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?)+)(?::(\d+))?$/);
  if (host) {
    return { hostname: host[1].toLowerCase(), port: normalizePort(host[2]) };
  }

  return null;
}

function normalizePort(value) {
  const port = Number(value || 443);
  return Number.isInteger(port) && port >= 1 && port <= 65535 ? port : 0;
}

// 判断 hostname 是否为 IP 字面量（IPv4 / IPv6），用于剔除优选域名。
function isIpHostname(hostname) {
  if (!hostname) return false;
  if (hostname.includes(':')) return isValidIPv6(hostname);
  return isValidIPv4(hostname);
}

// 管理端：强制触发后台处理（用于排查和即时处理）
async function handleRefresh(env, ctx, corsHeaders) {
  try {
    const previousHash = await env.LINKS_KV.get('upstream_hash');
    await aggregateLinks(env);
    const currentHash = await env.LINKS_KV.get('upstream_hash');
    const changed = previousHash !== currentHash;
    const message = changed
      ? '上游刷新完成，内容有变化，已重新排队测速。'
      : '上游刷新完成，内容没有变化，无需重新测速。';
    return new Response(message, {
      status: 200,
      headers: { ...corsHeaders, 'Content-Type': 'text/plain; charset=utf-8' }
    });
  } catch (e) {
    return new Response('Refresh Error: ' + e.message, {
      status: 502,
      headers: { ...corsHeaders, 'Content-Type': 'text/plain; charset=utf-8' }
    });
  }
}

async function handleProcessNow(env, ctx, corsHeaders) {
  try {
    // 启动后台处理但不要阻塞响应
    if (ctx) ctx.waitUntil(processIpQueue(env));
    return new Response('Process started', { status: 200, headers: { ...corsHeaders, 'Content-Type': 'text/plain; charset=utf-8' } });
  } catch (e) {
    return new Response('Process Error: ' + e.message, { status: 500, headers: { ...corsHeaders, 'Content-Type': 'text/plain; charset=utf-8' } });
  }
}

// 重新处理：丢弃所有已有归属/测速结果，把全部可测速端点重新排队。
async function handleReprocess(env, ctx, corsHeaders) {
  try {
    const cached = await env.LINKS_KV.get('cached_aggregate');
    if (!cached) {
      return new Response('No cache found', {
        status: 404,
        headers: { ...corsHeaders, 'Content-Type': 'text/plain; charset=utf-8' }
      });
    }

    let resetCount = 0;
    const updatedLines = cached.split('\n').map(line => {
      const trimmed = line.trim();
      if (!trimmed || trimmed.startsWith('#')) return line;

      // 程序追加的结果一律在第一个 # 之后（如 #地区|NMB/s、#未处理、#Cloudflare），整体剥离。
      const hashIndex = trimmed.indexOf('#');
      const base = (hashIndex >= 0 ? trimmed.slice(0, hashIndex) : trimmed)
        .replace(/\|[^|]*$/, '')
        .trim();

      if (!parseEndpoint(base)) return line;
      resetCount++;
      return `${base}#未处理`;
    });

    if (resetCount === 0) {
      return new Response('没有可重新处理的节点', {
        headers: { ...corsHeaders, 'Content-Type': 'text/plain; charset=utf-8' }
      });
    }

    speedFailCounts.clear();
    await writeCachedAggregate(env, updatedLines.join('\n'));
    if (ctx) ctx.waitUntil(processIpQueue(env));

    return new Response(`已将 ${resetCount} 个节点重置为未处理，后台开始重新处理`, {
      headers: { ...corsHeaders, 'Content-Type': 'text/plain; charset=utf-8' }
    });
  } catch (e) {
    return new Response('Reprocess Error: ' + e.message, {
      status: 500,
      headers: { ...corsHeaders, 'Content-Type': 'text/plain; charset=utf-8' }
    });
  }
}

// 强制重建：清空 upstream_hash 后重新拉取上游，把所有节点重新入队。
// 用于节点被大量删除后恢复列表（hash 未变时 /refresh 会直接返回旧缓存）。
// 注意：不在此处直接处理队列。写入缓存后紧接着测速会被 KV 节流（1.2s/次）拖住，
// 导致 waitUntil 超时、本轮处理被中断。交给下一次 cron 触发即可。
async function handleReset(env, ctx, corsHeaders) {
  try {
    speedFailCounts.clear();
    await env.LINKS_KV.put('upstream_hash', 'reset-' + Date.now());
    const output = await aggregateLinks(env);
    const pending = (output.match(/#未处理/g) || []).length;
    return new Response(`已强制重建，${pending} 个节点重新入队，将由定时任务继续处理`, {
      headers: { ...corsHeaders, 'Content-Type': 'text/plain; charset=utf-8' }
    });
  } catch (e) {
    return new Response('Reset Error: ' + e.message, {
      status: 500,
      headers: { ...corsHeaders, 'Content-Type': 'text/plain; charset=utf-8' }
    });
  }
}

// 诊断端点：直接测试指定端点的连通性，返回每次尝试的结果与耗时。
// 用法：/probe?ip=1.2.3.4:443&ip=5.6.7.8:443
async function handleProbe(url) {
  const targets = url.searchParams.getAll('ip').slice(0, 5);
  if (targets.length === 0) {
    return new Response('用法：/probe?ip=1.2.3.4:443&ip=5.6.7.8:443', {
      headers: { 'Content-Type': 'text/plain; charset=utf-8' }
    });
  }

  const lines = [];
  for (const target of targets) {
    const endpoint = parseEndpoint(target);
    if (!endpoint) {
      lines.push(`${target}  解析失败`);
      continue;
    }
    const started = Date.now();
    const result = await measureDownloadSpeed(endpoint);
    const cost = Date.now() - started;
    lines.push(
      result.error
        ? `${target}  失败: ${result.error}${result.transient ? '（测速站侧，不计入节点失败）' : ''}  (耗时 ${cost}ms)`
        : `${target}  角色 ${result.role || '未知'}  tcpOk=${result.tcpOk}  下载 ${formatMbps(result.mbps)} MB/s  (总耗时 ${cost}ms)`
    );
  }

  return new Response(lines.join('\n'), {
    headers: { 'Content-Type': 'text/plain; charset=utf-8' }
  });
}

// 归属诊断端点：对指定 IP 逐个跑三个批量源，返回每源原始结果，便于定位是"源失败"还是"投票无多数"。
// 用法：/geo?ip=1.2.3.4&ip=5.6.7.8
async function handleGeoProbe(url) {
  const ips = url.searchParams.getAll('ip')
    .map(getCleanIp)
    .filter(Boolean)
    .slice(0, 20);

  if (ips.length === 0) {
    return new Response('用法：/geo?ip=1.2.3.4&ip=5.6.7.8', {
      headers: { 'Content-Type': 'text/plain; charset=utf-8' }
    });
  }

  const [primary, secondary, geojs] = await Promise.all([
    getIpLocationBatch(ips),
    getIpLocationBatchSecondary(ips),
    getIpLocationBatchGeoJs(ips)
  ]);

  const lines = [];
  for (const ip of ips) {
    const p = primary.results.get(ip) || (primary.blocked.has(ip) ? 'CLOUDFLARE' : '-');
    const s = secondary.results.get(ip) || '-';
    const g = geojs.results.get(ip) || '-';
    lines.push(`${ip}\n  ip-api=${p}  countries.dev=${s}  geojs=${g}`);
  }
  lines.push('');
  lines.push(`源状态: ip-api=${primary.status}, countries.dev=${secondary.status}, geojs=${geojs.status}`);

  return new Response(lines.join('\n'), {
    headers: { 'Content-Type': 'text/plain; charset=utf-8' }
  });
}

// ==================== /fetch 端点（返回前确保归属地已完成） ====================
async function handleFetch(env, corsHeaders, ctx) {
  try {
    const cached = await env.LINKS_KV.get('cached_aggregate');
    if (cached !== null && cached !== undefined) {
      // 保险机制：下游拉取时若仍有 #未处理，先同步完成归属地解析再返回；
      // 测速可以滞后（允许带 #待测速），但归属地必须先有。
      const ensured = await ensureGeoBeforeServe(env, cached);
      // 只输出已测速的成品节点，待处理节点留在缓存里继续由 cron 处理
      const { output, pendingCount } = filterFinishedLines(ensured);
      if (pendingCount > 0) {
        console.log(`[Fetch] 仅输出成品节点，${pendingCount} 个待处理节点仍在后台处理`);
      }
      return new Response(output, {
        headers: { 
          ...corsHeaders, 
          'Content-Type': 'text/plain; charset=utf-8',
          'Cache-Control': 'no-cache',
          'X-Cache-Status': 'HIT',
          'X-Pending-Count': String(pendingCount)
        }
      });
    }
  } catch (e) {
    console.error('Cache read error:', e.message);
  }
  
  // 缓存完全不存在，实时聚合（同步模式，无后台处理）
  try {
    // 缓存不存在：同步聚合并在有 ctx 时启动后台 IP 处理
    const output = await aggregateLinks(env);
    // aggregateLinks 会写入缓存；返回前同样先补齐归属地。
    const ensured = await ensureGeoBeforeServe(env, output);
    const { output: finished, pendingCount } = filterFinishedLines(ensured);
    return new Response(finished, {
      headers: { 
        ...corsHeaders, 
        'Content-Type': 'text/plain; charset=utf-8',
        'Cache-Control': 'no-cache',
        'X-Cache-Status': 'MISS',
        'X-Pending-Count': String(pendingCount)
      }
    });
  } catch (e) {
    return new Response(e.message, { 
      status: 502,
      headers: { ...corsHeaders, 'Content-Type': 'text/plain; charset=utf-8' }
    });
  }
}

// 拉取前的归属地保险：把 #未处理 同步解析为归属地后再返回。
// 只做归属阶段，不做测速——测速结果允许缺失，归属地不允许缺失。
async function ensureGeoBeforeServe(env, cached) {
  if (!cached.includes('#未处理')) return cached;

  // 锁被 cron / 管理入口占用时，为避免整份覆盖写互相丢结果，
  // 在副本上解析后直接返回给下游，不落盘；持久化交给正在运行的那轮。
  const persist = tryAcquireLock();
  try {
    const current = persist
      ? (await env.LINKS_KV.get('cached_aggregate')) || cached
      : cached;
    if (!current.includes('#未处理')) return current;

    const lines = current.split('\n');
    const geoStats = await runGeoPhase(env, lines, HTTP_RUN_BUDGET_MS);
    if (!geoStats.changed) return current;

    const output = sortLinesBySpeed(lines.filter(line => line !== null)).join('\n');
    if (persist) {
      await writeCachedAggregate(env, output);
      console.log(`[Fetch] Geo ensured before serve: +${geoStats.processed} (deferred ${geoStats.deferred}, deleted ${geoStats.deleted})`);
    }
    return output;
  } catch (e) {
    // 归属接口整体故障等极端情况：兜底返回原缓存，不阻断下游
    console.error('[Fetch] ensureGeoBeforeServe failed:', e.message);
    return cached;
  } finally {
    if (persist) releaseLock();
  }
}

// ==================== IP 查询相关（保持原有逻辑） ====================

const BATCH_MAX_IPS = 100;
// 两阶段处理的中间标记：归属已确定、等待下载测速。
const PENDING_SPEED_MARK = '#待测速';

// 分阶段上限：归属阶段受批量接口约束（每批 100 个），测速阶段受外部测速站响应时间约束。
// 外部站每个目标单次约 2-6 秒，单轮 4.5 分钟预算下稳定处理 60 个。
const MAX_GEO_PER_RUN = 400;
// 单轮测速上限：改为串行后受时间预算约束（每请求约 4-8 秒 + 1.5 秒间隔），
// 4.5 分钟预算内约可处理 35 个，取 40 作为上限。
const MAX_SPEED_PER_RUN = 40;
// 下载测速连续失败达到该次数即淘汰，避免测不通的节点永久停留在 #待测速。
const MAX_SPEED_FAILS = 3;
// 下载速度保留下限（MB/s）。实测 us.txt/sg.txt 的 443 节点峰值可达 42-91 MB/s，
// 而限流期/低质节点多在 0.6-12 MB/s。取 50 作为分界，只保留高速节点。
const MIN_SPEED_MBPS = 50;
// 判定原则（依据实测，而非站点 role 的字面含义）：
// - 站点 role 判定的是「能否作 CF 回源/优选」，与能否承载 XHTTP 隧道无关；
// - role 还会随采样浮动（同一 IP 可能给出 普通IP / 节点|Proxyip），仅用于日志提示；
// - 测速站被限流时会返回「0 KB/s」而非 503，直接按速度判死会批量误删健康节点，
//   因此速度不达标一律先记失败、保留节点，连续 MAX_SPEED_FAILS 轮才淘汰；
// - 仅「速度 0 且 tcpOk=false」视为明确不通，立即删除。
// 试运行：true 时只把「本应删除」的节点写入日志而不真删。
const SPEED_DRY_RUN = false;
// 外部测速站（GFW Radar）的真实数据接口：GET /api/diag?ip=host:port。
// 该站前端「批量」模式同样是并发逐个请求此接口（服务端不支持一次多目标），实测 6 并发不限流。
// 相比首页 /ip=xxx 的 HTML 页面，这里返回结构化 JSON，字段更稳定（downloadSpeed / roleInfo）。
const SPEEDTEST_API_URL = 'https://776771.xyz/api/diag';
// 外部站单目标耗时约 2-8 秒（含跨境下载与三网探测），超时须显著高于本地建连。
const SPEEDTEST_TIMEOUT_MS = 20000;
// Free 计划每天仅 1000 次 KV 写入，而 cached_aggregate 每轮最少写 1 次。
// 每分钟一轮 = 1440 次/天，必然超限并被平台拒绝写入（表现为处理停滞）。
// 因此改为每 5 分钟一轮、单轮跑满 4.5 分钟：288 次/天，稳定在额度内。
const CRON_RUN_BUDGET_MS = 270 * 1000;
const HTTP_RUN_BUDGET_MS = 25000;
// 单次 invocation 的外部子请求预算（Free 版上限 50，预留 6 次给 KV/杂项）
const SUBREQUEST_BUDGET = 44;
// 上游拉取并发（与 6 个并发连接上限对齐）
const AGGREGATE_CONCURRENCY = 6;
// 上游聚合与 IP 队列分属不同 invocation，各自使用独立子请求预算。
const AGGREGATE_FETCH_BUDGET = SUBREQUEST_BUDGET;
// ip-api 判定为 Cloudflare(AS13335) 的 IP 用此标记，不再当普通地区节点
const CLOUDFLARE_MARK = 'CLOUDFLARE';

// 批量 IP 归属地接口（ip-api.com 免费批量，POST，每次最多 100 个 IP）
const BATCH_API_URL = 'http://ip-api.com/batch';
const BATCH_API_URL_SECONDARY = 'https://countries.dev/ip?fields=name';
const BATCH_API_URL_GEOJS = 'https://get.geojs.io/v1/ip/country.json?ip=';
// 定时触发：区分「重新拉取上游」与「增量处理 IP」
const AGGREGATE_CRON = '0 */8 * * *'; // 每 8 小时拉取一次上游订阅

// 国家代码到中文的映射（常用）
const countryCodeMap = {
  'CN': '中国', 'US': '美国', 'JP': '日本', 'KR': '韩国', 'SG': '新加坡',
  'HK': '香港', 'TW': '台湾', 'GB': '英国', 'DE': '德国', 'FR': '法国',
  'RU': '俄罗斯', 'CA': '加拿大', 'AU': '澳大利亚', 'IN': '印度', 'BR': '巴西',
  'NL': '荷兰', 'SE': '瑞典', 'CH': '瑞士', 'IT': '意大利', 'ES': '西班牙',
  'PL': '波兰', 'TR': '土耳其', 'ID': '印尼', 'VN': '越南', 'TH': '泰国',
  'MY': '马来西亚', 'PH': '菲律宾', 'UA': '乌克兰', 'MX': '墨西哥', 'AE': '阿联酋',
  'ZA': '南非', 'SA': '沙特', 'AR': '阿根廷', 'BE': '比利时', 'AT': '奥地利',
  'IL': '以色列', 'IE': '爱尔兰', 'PT': '葡萄牙', 'FI': '芬兰', 'NO': '挪威',
  'DK': '丹麦', 'CZ': '捷克', 'HU': '匈牙利', 'RO': '罗马尼亚', 'BG': '保加利亚',
  'SK': '斯洛伐克', 'LT': '立陶宛', 'LV': '拉脱维亚', 'EE': '爱沙尼亚', 'HR': '克罗地亚',
  'SI': '斯洛文尼亚', 'GR': '希腊', 'IS': '冰岛', 'LU': '卢森堡', 'MT': '马耳他',
  'CY': '塞浦路斯', 'LI': '列支敦士登', 'MC': '摩纳哥', 'AD': '安道尔', 'SM': '圣马力诺',
  'AZ': '阿塞拜疆', 'KZ': '哈萨克斯坦', 'UZ': '乌兹别克', 'KG': '吉尔吉斯', 'TJ': '塔吉克',
  'TM': '土库曼', 'MN': '蒙古', 'KP': '朝鲜', 'BD': '孟加拉', 'LK': '斯里兰卡',
  'NP': '尼泊尔', 'BT': '不丹', 'MV': '马尔代夫', 'PK': '巴基斯坦', 'AF': '阿富汗',
  'IR': '伊朗', 'IQ': '伊拉克', 'SY': '叙利亚', 'LB': '黎巴嫩', 'JO': '约旦',
  'PS': '巴勒斯坦', 'KW': '科威特', 'QA': '卡塔尔', 'BH': '巴林', 'OM': '阿曼'
};

// 通用 fetch 带超时封装
function fetchWithTimeout(resource, options = {}, timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('timeout')), timeoutMs);
    fetch(resource, options).then(resp => {
      clearTimeout(timer);
      resolve(resp);
    }, err => {
      clearTimeout(timer);
      reject(err);
    });
  });
}

// 批量查询 IP 归属地（ip-api.com 免费批量接口，一次最多 100 个 IP）
// 返回 { results: Map<ip, 结果字符串>, blocked: Set<Cloudflare IP>, status: 'ok' | 'rate_limited' | 'error' }
async function getIpLocationBatch(cleanIps) {
  try {
    const resp = await fetchWithTimeout(BATCH_API_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(cleanIps)
    }, 5000);

    if (!resp.ok) {
      if (resp.status === 429) {
        return { results: new Map(), blocked: new Set(), status: 'rate_limited' };
      }
      return { results: new Map(), blocked: new Set(), status: 'error' };
    }

    const data = await resp.json();
    const results = new Map();
    const blocked = new Set();
    if (Array.isArray(data)) {
      for (let i = 0; i < data.length; i++) {
        const item = data[i];
        const ip = cleanIps[i];
        if (!item || item.status !== 'success' || !ip) continue;
        const providerInfo = `${item.as || ''} ${item.isp || ''} ${item.org || ''}`;
        if (/\bAS13335\b/i.test(providerInfo) || /cloudflare/i.test(providerInfo)) {
          blocked.add(ip);
          continue;
        }
        const code = String(item.countryCode || '').toUpperCase();
        const name = countryCodeMap[code] || item.country || '未知';
        results.set(ip, `${code}${name}`);
      }
    }
    return { results, blocked, status: 'ok' };
  } catch (e) {
    console.error('[IP API] batch query failed:', e.message);
    return { results: new Map(), blocked: new Set(), status: 'error' };
  }
}

// 第二个批量接口（countries.dev，免 key，最多 100 个 IP）
async function getIpLocationBatchSecondary(cleanIps) {
  try {
    const resp = await fetchWithTimeout(BATCH_API_URL_SECONDARY, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(cleanIps)
    }, 5000);

    if (!resp.ok) {
      if (resp.status === 429) {
        console.log('[IP API] secondary batch rate-limited (HTTP 429)');
        return { results: new Map(), status: 'rate_limited' };
      }
      return { results: new Map(), status: 'error' };
    }

    const data = await resp.json();
    const results = new Map();
    if (Array.isArray(data)) {
      for (let i = 0; i < data.length; i++) {
        const item = data[i];
        const ip = cleanIps[i];
        if (!item || !item.countryCode || !ip) continue;
        const code = String(item.countryCode).toUpperCase();
        const name = countryCodeMap[code] || (item.country && item.country.name) || '未知';
        results.set(ip, `${code}${name}`);
      }
    }
    return { results, status: 'ok' };
  } catch (e) {
    console.error('[IP API] secondary batch query failed:', e.message);
    return { results: new Map(), status: 'error' };
  }
}

async function getIpLocationBatchGeoJs(cleanIps) {
  try {
    const url = `${BATCH_API_URL_GEOJS}${encodeURIComponent(cleanIps.join(','))}`;
    const resp = await fetchWithTimeout(url, {}, 5000);
    if (!resp.ok) {
      return { results: new Map(), status: resp.status === 429 ? 'rate_limited' : 'error' };
    }

    const data = await resp.json();
    const results = new Map();
    const items = Array.isArray(data) ? data : [data];
    const requestedIps = new Set(cleanIps);
    for (const item of items) {
      const ip = item && getCleanIp(String(item.ip || ''));
      const code = String(item && item.country || '').toUpperCase();
      if (!ip || !requestedIps.has(ip) || !/^[A-Z]{2}$/.test(code)) continue;
      const name = countryCodeMap[code] || item.name || '未知';
      results.set(ip, `${code}${name}`);
    }
    return { results, status: 'ok' };
  } catch (e) {
    console.error('[IP API] GeoJS batch query failed:', e.message);
    return { results: new Map(), status: 'error' };
  }
}

// 三个免费批量接口按国家代码投票；默认至少两家一致才采纳。
// allowSingleSource 为 true（连续多轮失败后）时，任一源有结果即采纳，
// 避免两个源长期不可用时节点永远停留在 #未处理。
async function resolveIpLocations(uniqueIps, allowSingleSource = false) {
  const resolved = new Map();
  const unresolved = new Map();
  let status = 'ok';

  for (let i = 0; i < uniqueIps.length; i += BATCH_MAX_IPS) {
    const batch = uniqueIps.slice(i, i + BATCH_MAX_IPS);
    const [primary, secondary, geojs] = await Promise.all([
      getIpLocationBatch(batch),
      getIpLocationBatchSecondary(batch),
      getIpLocationBatchGeoJs(batch)
    ]);

    for (const ip of batch) {
      if (primary.blocked.has(ip)) {
        resolved.set(ip, CLOUDFLARE_MARK);
        continue;
      }

      const primaryResult = primary.results.get(ip);
      const secondaryResult = secondary.results.get(ip);
      const geojsResult = geojs.results.get(ip);
      const sources = [
        { name: 'ip-api', result: primaryResult, status: primary.status },
        { name: 'countries.dev', result: secondaryResult, status: secondary.status },
        { name: 'GeoJS', result: geojsResult, status: geojs.status }
      ];
      const votes = new Map();
      for (const source of sources) {
        const code = getCountryResultKey(source.result);
        if (!code) continue;
        const vote = votes.get(code) || { count: 0, result: source.result };
        vote.count++;
        votes.set(code, vote);
      }
      const rankedVotes = [...votes.values()].sort((left, right) => right.count - left.count);
      const minVotes = allowSingleSource ? 1 : 2;
      if (rankedVotes.length && rankedVotes[0].count >= minVotes &&
          rankedVotes[0].count > (rankedVotes[1]?.count || 0)) {
        resolved.set(ip, rankedVotes[0].result);
      } else {
        const reasons = [];
        const returned = sources
          .map(source => `${source.name}:${getCountryResultKey(source.result) || '-'}`)
          .filter(source => !source.endsWith(':-'));
        const distinctCodes = new Set(
          sources.map(source => getCountryResultKey(source.result)).filter(Boolean)
        );
        if (returned.length > 1) {
          reasons.push(`批量结果无多数(${returned.join(',')})`);
        }
        for (const source of sources) {
          if (!getCountryResultKey(source.result)) {
            reasons.push(getLookupFailureReason(source.name, source.status));
          }
        }
        unresolved.set(ip, {
          reason: reasons.join('、') || '批量接口未达成多数',
          // 三家都返回了结果但互相不同 → 数据本身矛盾，重试无意义；否则视为查询失败可重试。
          conflict: distinctCodes.size >= 2
        });
      }
    }

    if (primary.results.size === 0 && secondary.results.size === 0 && geojs.results.size === 0 &&
        primary.blocked.size === 0 &&
        primary.status !== 'ok' && secondary.status !== 'ok' && geojs.status !== 'ok') {
      status = [primary.status, secondary.status, geojs.status].includes('rate_limited')
        ? 'rate_limited'
        : 'error';
      break;
    }
  }

  return { resolved, unresolved, status };
}

function getLookupFailureReason(apiName, status) {
  if (status === 'rate_limited') return `${apiName}限流(429)`;
  if (status === 'error') return `${apiName}请求失败`;
  return `${apiName}未返回归属`;
}

function getCountryResultKey(result) {
  const match = String(result || '').trim().match(/^([A-Z]{2})/i);
  if (!match) return null;
  const code = match[1].toUpperCase();
  return code === 'UN' ? null : code;
}

// 清理 IP（去掉端口等），兼容 IPv4 和 IPv6
function getCleanIp(ip) {
  // IPv6 方括号格式: [2001:db8::1]:8080
  const ipv6BracketMatch = ip.match(/^\[([0-9a-fA-F:]+)\](?::\d+)?$/);
  if (ipv6BracketMatch) {
    return ipv6BracketMatch[1];
  }
  // IPv6 裸格式（理论上不应有端口，但做兼容）
  if (ip.includes(':') && !ip.includes('.')) {
    // 可能是 IPv6，直接返回（IPv6 本身含冒号，不应有端口后缀）
    return ip.split('%')[0].trim(); // 去掉 zone index
  }
  // IPv4 格式: 1.2.3.4:8080
  return ip.split(':')[0].trim();
}

// 从行中提取 IP 地址
function extractIp(line) {
  const ipv4Match = line.match(/\b(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})(:\d+)?\b/);
  if (ipv4Match && isValidIPv4(ipv4Match[1])) {
    return ipv4Match[1] + (ipv4Match[2] || '');
  }
  
  const ipv6BracketMatch = line.match(/\[([0-9a-fA-F:]+)\](?::\d+)?/);
  if (ipv6BracketMatch && isValidIPv6(ipv6BracketMatch[1])) {
    return ipv6BracketMatch[1];
  }
  
  const ipv6BareMatch = line.match(/\b([0-9a-fA-F]{1,4}(?::[0-9a-fA-F]{1,4}){2,7})\b/);
  if (ipv6BareMatch && isValidIPv6(ipv6BareMatch[1])) {
    return ipv6BareMatch[1];
  }
  
  return null;
}

// 验证 IPv4 地址是否合法
function isValidIPv4(ip) {
  const parts = ip.split('.');
  if (parts.length !== 4) return false;
  return parts.every(p => {
    const num = parseInt(p, 10);
    return p === String(num) && num >= 0 && num <= 255;
  });
}

// 验证 IPv6 地址是否合法（基本格式检查）
function isValidIPv6(ip) {
  if (!ip || ip.length < 2) return false;
  // 不能有两个以上的 ::
  const doubleColonCount = (ip.match(/::/g) || []).length;
  if (doubleColonCount > 1) return false;
  // 拆分各组
  const groups = ip.split(':');
  // 处理 :: 压缩的情况
  const validGroups = groups.filter(g => g !== '');
  if (doubleColonCount === 0 && validGroups.length !== 8) return false;
  if (doubleColonCount === 1 && validGroups.length >= 8) return false;
  return validGroups.every(g => /^[0-9a-fA-F]{1,4}$/.test(g));
}

// ==================== 管理后台 HTML ====================

async function handleAdmin(env) {
  const existing = await env.LINKS_KV.get('links') || '';
  const cached = await env.LINKS_KV.get('cached_aggregate');
  let cacheInfo = '暂无缓存';
  if (cached) {
    const allLines = cached.split('\n');
    let totalLines = 0;
    let unprocessed = 0;
    let pendingSpeed = 0;

    for (const line of allLines) {
      const trimmed = line.trim();
      if (!trimmed || trimmed.startsWith('#')) continue;
      totalLines++;
      if (trimmed.endsWith('#未处理')) unprocessed++;
      else if (trimmed.endsWith(PENDING_SPEED_MARK)) pendingSpeed++;
    }

    const processed = totalLines - unprocessed - pendingSpeed;
    cacheInfo = `已缓存（约 ${totalLines} 条记录，已完成 ${processed}，待归属 ${unprocessed}，待测速 ${pendingSpeed}）`;
  }
  
  const html = `<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>链接聚合管理</title>
  <style>
    * { box-sizing: border-box; }
    body { 
      font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; 
      /* 每3小时触发聚合（需在 wrangler.toml 配置 crons = ["0 */3 * * *"]） */
      margin: 40px auto; 
      padding: 20px; 
      background: #f5f5f5;
      line-height: 1.6;
    }
    .container {
      background: white;
      padding: 30px;
      border-radius: 12px;
      box-shadow: 0 2px 10px rgba(0,0,0,0.1);
    }
    h1 { margin-top: 0; color: #333; }
    .info {
      background: #e3f2fd;
      padding: 15px;
      border-radius: 8px;
      margin-bottom: 20px;
      font-size: 14px;
      color: #1565c0;
    }
    .info code {
      background: #fff;
      padding: 2px 6px;
      border-radius: 4px;
      font-family: monospace;
      border: 1px solid #bbdefb;
    }
    .cache-status {
      background: #f3e5f5;
      padding: 12px 15px;
      border-radius: 8px;
      margin-bottom: 20px;
      font-size: 14px;
      color: #6a1b9a;
      display: flex;
      align-items: center;
      gap: 8px;
    }
    .cache-status::before {
      content: "⏱";
      font-size: 16px;
    }
    textarea { 
      width: 100%; 
      height: 350px; 
      font-family: monospace; 
      font-size: 14px;
      padding: 12px;
      border: 1px solid #ddd;
      border-radius: 8px;
      resize: vertical;
      line-height: 1.5;
    }
    textarea:focus {
      outline: none;
      border-color: #2196f3;
      box-shadow: 0 0 0 3px rgba(33,150,243,0.1);
    }
    .button-row {
      margin-top: 15px;
      display: flex;
      gap: 10px;
      align-items: center;
      flex-wrap: wrap;
    }
    button { 
      padding: 12px 28px; 
      cursor: pointer;
      background: #2196f3;
      color: white;
      border: none;
      border-radius: 8px;
      font-size: 16px;
      font-weight: 500;
      transition: all 0.2s;
    }
    button:hover { background: #1976d2; }
    button:disabled { background: #ccc; cursor: not-allowed; }
    .retry-btn {
      background: #ff9800;
    }
    .retry-btn:hover {
      background: #f57c00;
    }
    .refresh-btn {
      background: #4caf50;
    }
    .refresh-btn:hover {
      background: #388e3c;
    }
    .status { 
      padding: 12px 16px; 
      border-radius: 8px;
      font-size: 14px;
      display: none;
    }
    .success { background: #e8f5e9; color: #2e7d32; border: 1px solid #a5d6a7; }
    .error { background: #ffebee; color: #c62828; border: 1px solid #ef9a9a; }
    .tips {
      margin-top: 25px;
      padding: 20px;
      background: #fff8e1;
      border-radius: 8px;
      font-size: 14px;
      color: #5d4037;
    }
    .tips h3 { margin-top: 0; }
    .tips ul { margin: 10px 0; padding-left: 20px; }
    .tips li { margin: 6px 0; }
    .badge {
      display: inline-block;
      padding: 2px 8px;
      border-radius: 4px;
      font-size: 12px;
      font-weight: 600;
      margin-left: 6px;
    }
    .badge-new {
      background: #ff5722;
      color: white;
    }
  </style>
</head>
<body>
  <div class="container">
    <h1>🔗 链接聚合管理</h1>
    
    <div class="info">
      <strong>API 端点：</strong>请访问 <code>/fetch</code> 获取汇总后的内容<br>
      <strong>智能访问：</strong>直接 curl 根域名也会自动返回汇总内容<br>
      <strong>自动去重：</strong>多个链接返回的相同内容会自动去重，保留首次出现的顺序<br>
      <strong>IP 地区分析：</strong>自动识别每行中的 IP 地址并标注所属国家（如 <code>#CN中国</code>）
    </div>

    <div class="cache-status">
      <strong>缓存状态：</strong>${cacheInfo} &nbsp;|&nbsp; 每整点自动更新
    </div>
    
    <p>在下方输入框中填写链接，每行一个：</p>
    <textarea id="links" placeholder="https://example.com/list1&#10;https://example.com/list2&#10;https://example.com/list3">${existing}</textarea>
    
    <div class="button-row">
      <button onclick="save()" id="saveBtn">保存链接</button>
      <button onclick="refreshCache()" id="refreshBtn" class="refresh-btn">立即拉取并刷新</button>
      <button onclick="processNow()" id="processNowBtn" class="refresh-btn">立即处理</button>
      <button onclick="reprocess()" id="reprocessBtn" class="retry-btn">重新处理全部</button>
      <button onclick="forceReset()" id="resetBtn" class="retry-btn">强制重建</button>
      <div id="status" class="status"></div>
    </div>
    
    <div class="tips">
      <h3>使用说明</h3>
      <ul>
        <li><strong>填写订阅链接：</strong>每行一个链接，以 <code>#</code> 开头的行视为注释跳过；多个链接的相同内容会自动去重，保留首次出现顺序</li>
        <li><strong>读取方式：</strong>访问 <code>/fetch</code> 直接返回缓存，不触发后台任务；未完成项由<strong>每 5 分钟</strong>的定时任务推进（每轮最多 400 个，限时 4.5 分钟）</li>
        <li><strong>结果格式：</strong>每行原有 <code>#</code> 之后的文字会被丢弃，由程序重新追加结果标记</li>
        <li><strong>IP 归属地（三源投票）：</strong><code>ip-api</code>、<code>countries.dev</code>、<code>GeoJS</code> 三个免费免 Key 的批量接口并行查询，国家代码至少两家一致才采纳</li>
        <li><strong>IP 输出：</strong><code>1.2.3.4:443#JP日本|92MB/s</code>。速度由外部测速站实际下载测得，按速度从快到慢排序</li>
        <li><strong>两阶段处理：</strong>先集中完成<strong>归属地解析</strong>，全部完成后才进入<strong>下载测速</strong>。归属阶段产出 <code>#地区#待测速</code>，测速阶段再补上 <code>|NMB/s</code></li>
        <li><strong>下载测速：</strong>交给外部测速站（GFW Radar）的 <code>/api/diag</code> 实测下载速度。串行请求、间隔 1.5 秒以匹配该站配额，每轮最多 ${MAX_SPEED_PER_RUN} 个；遇 503 立即熔断 45 秒</li>
        <li><strong>速度过滤：</strong>只保留下载速度 <code>≥ ${MIN_SPEED_MBPS} MB/s</code> 的节点；低于该值（含测出 0 KB/s）的节点会被<strong>直接删除</strong></li>
        <li><strong>节点分类（VLESS+XHTTP）：</strong>站点 role 只反映「能否作 CF 回源」，不等于能否承载隧道。因此：<code>无效</code> 直接删除；<code>普通IP (非CF)</code> 用 <code>tcpOk</code> 判活后保留并标记 <code>|非CF</code>（可作落地节点）；CF 类角色按隧道下载速度判活</li>
        <li><strong>速度口径：</strong>速度为测速站经目标实测的下载吞吐。实测 us.txt / sg.txt 的 443 节点可达 42–91 MB/s，门槛按 20 MB/s 标定</li>
        <li><strong>试运行开关：</strong>当前 <code>SPEED_DRY_RUN = ${SPEED_DRY_RUN}</code>，为 <code>true</code> 时只把「本应删除」的节点写入 Worker 日志而不真删</li>
        <li><strong>优选域名剔除：</strong>上游中形如 <code>cf.example.com:443</code> 的域名行会被<strong>直接丢弃</strong>，只保留 <code>IP:端口</code> 形式的真实节点（Anycast 域名的国家与速度对客户端选点无参考价值）</li>
        <li><strong>失败处理：</strong>归属地未确认的节点保留 <code>#未处理</code>；测速失败的保留 <code>#待测速</code> 并在后续轮次重试，连续 ${MAX_SPEED_FAILS} 次失败即淘汰；<code>#CN中国</code> 节点始终直接删除</li>
        <li><strong>按钮说明：</strong>「保存链接」写入订阅并刷新；「立即拉取并刷新」重新拉取上游（内容未变时不重建）；「立即处理」推进当前待处理队列；「重新处理全部」清空已完成结果并重跑当前列表；「强制重建」忽略内容哈希，重新拉取上游并把全部节点重新入队（节点被大量删除后用它恢复）</li>
        <li><strong>状态标记：</strong><code>#未处理</code> 待归属；<code>#待测速</code> 待下载测速；<code>#Cloudflare</code> 为 Cloudflare 出站节点；<code>#CN中国</code> 节点会被自动移除</li>
      </ul>
    </div>
  </div>
  
  <script>
    async function save() {
      const btn = document.getElementById('saveBtn');
      const status = document.getElementById('status');
      const links = document.getElementById('links').value;
      
      btn.disabled = true;
      status.style.display = 'none';
      
      try {
        const res = await fetch('/save', {
          method: 'POST',
          headers: {'Content-Type': 'text/plain'},
          body: links
        });
        
        if (res.ok) {
          status.className = 'status success';
          status.textContent = '✓ 保存成功，缓存已自动刷新（后台开始处理 IP）';
        } else {
          const text = await res.text();
          status.className = 'status error';
          status.textContent = '✗ 保存失败: ' + text;
        }
      } catch (e) {
        status.className = 'status error';
        status.textContent = '✗ 错误: ' + e.message;
      }
      
      status.style.display = 'block';
      btn.disabled = false;
    }

    async function refreshCache() {
      const btn = document.getElementById('refreshBtn');
      const status = document.getElementById('status');
      
      btn.disabled = true;
      status.style.display = 'none';
      status.textContent = '刷新中...';
      status.className = 'status';
      status.style.display = 'block';
      
      try {
        const res = await fetch('/refresh', { method: 'POST' });
        const text = await res.text();
        if (res.ok) {
          status.className = 'status success';
          status.textContent = '✓ ' + text;
        } else {
          status.className = 'status error';
          status.textContent = '✗ 刷新失败: ' + text;
        }
      } catch (e) {
        status.className = 'status error';
        status.textContent = '✗ 错误: ' + e.message;
      }
      
      btn.disabled = false;
    }

    async function processNow() {
      const btn = document.getElementById('processNowBtn');
      const status = document.getElementById('status');

      btn.disabled = true;
      status.style.display = 'none';
      status.textContent = '请求处理中...';
      status.className = 'status';
      status.style.display = 'block';

      try {
        const res = await fetch('/process-now', { method: 'POST' });
        const text = await res.text();
        if (res.ok) {
          status.className = 'status success';
          status.textContent = '✓ ' + text;
        } else {
          status.className = 'status error';
          status.textContent = '✗ 处理失败: ' + text;
        }
      } catch (e) {
        status.className = 'status error';
        status.textContent = '✗ 错误: ' + e.message;
      }

      btn.disabled = false;
    }

    async function reprocess() {
      const btn = document.getElementById('reprocessBtn');
      const status = document.getElementById('status');

      if (!confirm('将清空所有已完成的归属地/延迟结果，重新处理全部节点。确定继续吗？')) return;

      btn.disabled = true;
      status.style.display = 'none';
      status.textContent = '正在重置并重新处理...';
      status.className = 'status';
      status.style.display = 'block';

      try {
        const res = await fetch('/reprocess', { method: 'POST' });
        const text = await res.text();
        if (res.ok) {
          status.className = 'status success';
          status.textContent = '✓ ' + text;
        } else {
          status.className = 'status error';
          status.textContent = '✗ 重新处理失败: ' + text;
        }
      } catch (e) {
        status.className = 'status error';
        status.textContent = '✗ 错误: ' + e.message;
      }

      btn.disabled = false;
    }

    async function forceReset() {
      const btn = document.getElementById('resetBtn');
      const status = document.getElementById('status');

      if (!confirm('将忽略内容哈希，重新拉取上游并把全部节点重新入队。确定继续吗？')) return;

      btn.disabled = true;
      status.style.display = 'none';
      status.textContent = '正在强制重建...';
      status.className = 'status';
      status.style.display = 'block';

      try {
        const res = await fetch('/reset', { method: 'POST' });
        const text = await res.text();
        if (res.ok) {
          status.className = 'status success';
          status.textContent = '✓ ' + text;
        } else {
          status.className = 'status error';
          status.textContent = '✗ 强制重建失败: ' + text;
        }
      } catch (e) {
        status.className = 'status error';
        status.textContent = '✗ 错误: ' + e.message;
      }

      btn.disabled = false;
    }

  </script>
</body>
</html>`;
  
  return new Response(html, {
    headers: { 'Content-Type': 'text/html; charset=utf-8' }
  });
}
