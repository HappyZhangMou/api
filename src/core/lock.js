/**
 * 实例内互斥锁：避免同一 isolate 内 cron 与手动入口并发跑流水线，
 * 造成重复测速与互相覆盖的整份写回。
 * 多实例并发时结果仍幂等（最坏情况只是重复测速），因此不需要 KV 锁。
 */

let running = false;

export function tryAcquire() {
  if (running) return false;
  running = true;
  return true;
}

export function release() {
  running = false;
}

export function isRunning() {
  return running;
}
