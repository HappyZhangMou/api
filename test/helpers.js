/** 测试辅助：内存 KV 与可脚本化的 fetch。 */

export function createKv(initial = {}) {
  const store = new Map(Object.entries(initial));
  const stats = { gets: 0, puts: 0, keys: [] };

  return {
    store,
    stats,
    async get(key) {
      stats.gets++;
      return store.has(key) ? store.get(key) : null;
    },
    async put(key, value) {
      stats.puts++;
      stats.keys.push(key);
      store.set(key, String(value));
    },
  };
}

export function createEnv(initial = {}) {
  return { LINKS_KV: createKv(initial) };
}

function jsonResponse(body, status = 200) {
  return {
    ok: status >= 200 && status < 300,
    status,
    async json() {
      return body;
    },
    async text() {
      return typeof body === 'string' ? body : JSON.stringify(body);
    },
  };
}

export { jsonResponse };

/**
 * 归属源假实现。
 * data = { ipApi: { ip: { countryCode, as, isp, org } }, countriesDev: { ip: code }, geojs: { ip: code } }
 * status = { ipApi, countriesDev, geojs } 可单独让某个源失败。
 */
export function geoFetch(data = {}, status = {}) {
  return async (resource, options = {}) => {
    const url = String(resource);

    if (url.includes('ip-api.com')) {
      if (status.ipApi) return jsonResponse('', status.ipApi);
      const ips = JSON.parse(options.body);
      return jsonResponse(
        ips.map(ip => {
          const item = data.ipApi && data.ipApi[ip];
          if (!item) return { status: 'fail', query: ip };
          return { status: 'success', query: ip, country: item.country || '', ...item };
        })
      );
    }

    if (url.includes('countries.dev')) {
      if (status.countriesDev) return jsonResponse('', status.countriesDev);
      const ips = JSON.parse(options.body);
      return jsonResponse(
        ips
          .filter(ip => data.countriesDev && data.countriesDev[ip])
          .map(ip => ({ ip, countryCode: data.countriesDev[ip], country: { name: '' } }))
      );
    }

    if (url.includes('geojs.io')) {
      if (status.geojs) return jsonResponse('', status.geojs);
      const ips = decodeURIComponent(url.split('ip=')[1] || '').split(',').filter(Boolean);
      return jsonResponse(
        ips
          .filter(ip => data.geojs && data.geojs[ip])
          .map(ip => ({ ip, country: data.geojs[ip], name: '' }))
      );
    }

    throw new Error(`unexpected geo url: ${url}`);
  };
}

/**
 * 测速站假实现。
 * results = { "1.2.3.4:443": entry | [entry, ...] }
 * entry 为 { downloadSpeed, tcpOk, role } 或 { status } 或 { body }；
 * 数组表示按顺序返回的多次测量结果（用于验证 0 KB/s 重测）。
 */
export function speedFetch(results = {}) {
  const calls = new Map();
  return async resource => {
    const url = new URL(String(resource));
    const target = url.searchParams.get('ip');
    const configured = results[target];
    if (configured === undefined) throw new Error(`unexpected speed target: ${target}`);
    const index = calls.get(target) || 0;
    calls.set(target, index + 1);
    const entry = Array.isArray(configured) ? configured[Math.min(index, configured.length - 1)] : configured;
    if (entry.status) return jsonResponse('', entry.status);
    if (entry.body !== undefined) return jsonResponse(entry.body);
    return jsonResponse({
      downloadSpeed: entry.downloadSpeed,
      roleInfo: { role: entry.role || '节点 | Proxyip' },
      proxyInfo: { tcpOk: entry.tcpOk !== false },
    });
  };
}

export function silentLogger() {
  return { log() {}, warn() {}, error() {} };
}
