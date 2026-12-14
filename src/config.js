/**
 * 集中配置：阈值、限额、外部依赖地址。
 * 行为调整只需修改本文件，避免参数散落在业务逻辑里。
 */

export const KV_KEYS = {
  LINKS: 'links',
  STATE: 'state',
  /** 旧版文本缓存，仅用于一次性迁移，迁移后不再读写。 */
  LEGACY_CACHE: 'cached_aggregate',
};

/** 上游订阅拉取 */
export const UPSTREAM = {
  MAX_SOURCES: 44,          // 单次聚合最多拉取的链接数（受子请求预算限制）
  CONCURRENCY: 6,
  TIMEOUT_MS: 8000,
  EDGE_CACHE_TTL_S: 60,
  USER_AGENT: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
};

/** IP 归属地查询 */
export const GEO = {
  BATCH_SIZE: 100,              // 单批 IP 数量
  MAX_PER_RUN: 400,             // 单轮最多处理节点数
  TIMEOUT_MS: 5000,
  SOURCES_PER_BATCH: 3,
  MIN_WEIGHT_MAJORITY: 1.5,     // 至少两家一致（ip-api/geojs 权重 1，countries.dev 权重 0.5）
  MIN_WEIGHT_SINGLE: 0.5,       // 降级模式：任一源有结果即采纳
  SINGLE_SOURCE_AFTER_ROUNDS: 3,
  FAILURE_COOLDOWN_MS: 10 * 60 * 1000,
  MAX_ATTEMPTS_PER_NODE: 4,     // 归属长期失败后放行测速，地区留空
  CLOUDFLARE_MARK: 'CLOUDFLARE',
  ENDPOINTS: {
    IP_API: 'http://ip-api.com/batch',
    COUNTRIES_DEV: 'https://countries.dev/ip?fields=name',
    GEOJS: 'https://get.geojs.io/v1/ip/country.json?ip=',
  },
};

/** 下载测速 */
export const SPEED = {
  API_URL: 'https://776771.xyz/api/diag',
  TIMEOUT_MS: 20000,
  MIN_MBPS: 40,                 // 低于该速度的节点不进入输出
  MAX_PER_RUN: 40,
  MAX_OUTPUT: 30,                // 输出节点上限
  REQUEST_INTERVAL_MS: 1500,    // 串行请求，匹配测速站配额
  ZERO_RETRY_DELAY_MS: 6000,    // 0 KB/s 读数不可靠，重测前的等待
  RESULT_TTL_MS: 30 * 60 * 1000,
  MAX_FAILS: 3,                 // 连续失败达到该次数即淘汰
  CIRCUIT_COOLDOWN_MS: 45 * 1000,
  MAX_CIRCUIT_WAITS: 2,         // 单轮最多等待熔断恢复的次数，避免配额持续不可用时空转
  DEGRADED_MIN_SAMPLES: 5,
  DEGRADED_ZERO_RATIO: 0.8,     // 整轮 0 速度占比超过该值视为测速站异常
  DRY_RUN: false,               // true 时只记录「本应删除」的节点
};

/** 运行预算 */
export const BUDGET = {
  CRON_RUN_MS: 270 * 1000,      // cron 单轮 4.5 分钟
  HTTP_RUN_MS: 25 * 1000,       // HTTP 触发单轮 25 秒
  SUBREQUESTS: 36,              // 单次 invocation 的外部子请求预算（Free 版上限 50，其余留给 KV 读写）
  MIN_WRITE_INTERVAL_MS: 1200,  // 同 key 写入最小间隔
};

/** 定时任务：单一 cron 推进队列，UTC 每 8 小时整点顺带刷新上游 */
export const CRON = {
  EVERY_MINUTES: 5,
  REFRESH_EVERY_HOURS: 8,
};

export const LIMITS = {
  MAX_NODES: 3000,              // 状态文档节点上限，防止 KV 值无限增长
};
