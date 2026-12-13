/** 通用工具：延时、运行预算、内容摘要。 */

export function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

/**
 * 单轮运行预算：时间与外部子请求数任一耗尽即停止，把剩余工作留给下一轮。
 */
export function createBudget(budgetMs, maxSubrequests) {
  const startedAt = Date.now();
  let used = 0;

  return {
    budgetMs,
    get elapsedMs() {
      return Date.now() - startedAt;
    },
    get timeLeft() {
      return Math.max(0, budgetMs - (Date.now() - startedAt));
    },
    get subrequestsLeft() {
      return maxSubrequests - used;
    },
    spend(count = 1) {
      used += count;
    },
    timeExpired() {
      return Date.now() - startedAt >= budgetMs;
    },
    exhausted() {
      return Date.now() - startedAt >= budgetMs || used >= maxSubrequests;
    },
  };
}

export async function sha256Hex(text) {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(text));
  return [...new Uint8Array(digest)].map(byte => byte.toString(16).padStart(2, '0')).join('');
}
