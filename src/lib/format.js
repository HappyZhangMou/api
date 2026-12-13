/** 数值格式化。 */

export function formatMbps(mbps) {
  const value = Number(mbps);
  if (!Number.isFinite(value)) return '0';
  return Number.isInteger(value) ? String(value) : value.toFixed(1);
}
