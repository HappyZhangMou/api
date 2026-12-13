/** Worker 入口：HTTP 请求与定时任务。 */

import { BUDGET } from './config.js';
import { release, tryAcquire } from './core/lock.js';
import { runPipeline } from './core/pipeline.js';
import { handleRequest } from './http/router.js';
import { text } from './http/respond.js';

export default {
  async fetch(request, env, ctx) {
    try {
      return await handleRequest(request, env, ctx);
    } catch (error) {
      console.error('[Fetch] 未捕获异常：', error && error.stack ? error.stack : error);
      return text(`Worker Error: ${error.message}`, { status: 500 });
    }
  },

  /**
   * 单一 cron（每 5 分钟）推进流水线；距上次拉取上游超过 8 小时则顺带刷新上游，
   * 因此不再需要单独注册上游刷新用的 cron。
   */
  async scheduled(event, env, ctx) {
    if (!tryAcquire()) {
      console.log('[Cron] 上一轮仍在运行，跳过本次触发');
      return;
    }
    try {
      await runPipeline(env, { budgetMs: BUDGET.CRON_RUN_MS });
    } catch (error) {
      console.error('[Cron] 流水线失败：', error && error.stack ? error.stack : error);
    } finally {
      release();
    }
  },
};
