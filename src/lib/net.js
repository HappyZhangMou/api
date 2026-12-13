/** 网络封装：带超时的 fetch 与并发受限的 map。 */

export function fetchWithTimeout(resource, options = {}, timeoutMs = 5000, fetchImpl = fetch) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(new Error('timeout')), timeoutMs);
  try {
    return Promise.resolve(fetchImpl(resource, { ...options, signal: controller.signal })).finally(() =>
      clearTimeout(timer)
    );
  } catch (error) {
    clearTimeout(timer);
    throw error;
  }
}

/** 保持结果顺序的并发受限 map。 */
export async function mapWithConcurrency(items, limit, fn) {
  const results = new Array(items.length);
  let next = 0;
  const workers = Array.from({ length: Math.max(1, Math.min(limit, items.length)) }, async () => {
    while (next < items.length) {
      const index = next++;
      results[index] = await fn(items[index], index);
    }
  });
  await Promise.all(workers);
  return results;
}
