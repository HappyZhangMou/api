/** HTTP 响应辅助函数。 */

export const CORS_HEADERS = Object.freeze({
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type',
});

export function text(body, options = {}) {
  const { status = 200, headers = {} } = options;
  return new Response(body, {
    status,
    headers: { ...CORS_HEADERS, 'Content-Type': 'text/plain; charset=utf-8', ...headers },
  });
}

export function json(value, options = {}) {
  const { status = 200, headers = {} } = options;
  return new Response(JSON.stringify(value, null, 2), {
    status,
    headers: { ...CORS_HEADERS, 'Content-Type': 'application/json; charset=utf-8', ...headers },
  });
}

export function html(body, options = {}) {
  const { status = 200, headers = {} } = options;
  return new Response(body, {
    status,
    headers: { 'Content-Type': 'text/html; charset=utf-8', ...headers },
  });
}

export function escapeHtml(value) {
  return String(value ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

export function isBrowserRequest(request) {
  const accept = request.headers.get('Accept') || '';
  const userAgent = request.headers.get('User-Agent') || '';
  return accept.includes('text/html') || /Mozilla|Chrome|Safari|Firefox|Edge/.test(userAgent);
}
