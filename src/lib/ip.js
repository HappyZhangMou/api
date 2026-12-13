/** 端点解析与 IP 校验。所有解析都锚定整串，避免从任意文本中误抓 IP。 */

export function isValidIPv4(value) {
  const parts = String(value ?? '').split('.');
  if (parts.length !== 4) return false;
  return parts.every(part => {
    if (!/^\d{1,3}$/.test(part)) return false;
    const num = Number(part);
    return num <= 255 && String(num) === part;
  });
}

export function isValidIPv6(value) {
  const ip = String(value ?? '').split('%')[0];
  if (!ip.includes(':')) return false;
  if ((ip.match(/::/g) || []).length > 1) return false;
  const filled = ip.split(':').filter(group => group !== '');
  if (!ip.includes('::') && filled.length !== 8) return false;
  if (ip.includes('::') && filled.length >= 8) return false;
  return filled.every(group => /^[0-9a-fA-F]{1,4}$/.test(group));
}

export function isIpHostname(hostname) {
  if (!hostname) return false;
  return hostname.includes(':') ? isValidIPv6(hostname) : isValidIPv4(hostname);
}

export function formatEndpoint(hostname, port) {
  return hostname.includes(':') ? `[${hostname}]:${port}` : `${hostname}:${port}`;
}

function normalizePort(value) {
  if (value === undefined || value === null || value === '') return 443;
  const port = Number(value);
  return Number.isInteger(port) && port >= 1 && port <= 65535 ? port : 0;
}

/**
 * 解析 `host:port` 形式的测速端点，支持：
 * `1.2.3.4:443`、`[2606:4700::1]:8443`、`2606:4700::1`、`example.com:443`。
 * 端口缺省为 443；端口非法或主机无法识别时返回 null。
 */
export function parseEndpoint(text) {
  const raw = String(text ?? '').trim();
  if (!raw) return null;

  const bracketed = raw.match(/^\[([0-9a-fA-F:%]+)\](?::(\d+))?$/);
  if (bracketed && isValidIPv6(bracketed[1])) return build(bracketed[1], bracketed[2]);

  const ipv4 = raw.match(/^(\d{1,3}(?:\.\d{1,3}){3})(?::(\d+))?$/);
  if (ipv4 && isValidIPv4(ipv4[1])) return build(ipv4[1], ipv4[2]);

  const bareIpv6 = raw.match(/^([0-9a-fA-F:]+)$/);
  if (bareIpv6 && bareIpv6[1].includes(':') && isValidIPv6(bareIpv6[1])) {
    return build(bareIpv6[1], undefined);
  }

  const domain = raw.match(
    /^([a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?)+)(?::(\d+))?$/
  );
  // 纯数字标签不是合法域名（多半是非法 IPv4），直接拒绝。
  if (domain && !/^[\d.]+$/.test(domain[1])) return build(domain[1], domain[2]);

  return null;
}

function build(hostname, portText) {
  const port = normalizePort(portText);
  if (!port) return null;
  const host = hostname.split('%')[0].toLowerCase();
  return {
    hostname: host,
    port,
    isIp: isIpHostname(host),
    key: formatEndpoint(host, port),
  };
}
