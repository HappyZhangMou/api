# api — 节点聚合 Worker

拉取上游订阅 → 解析 IP 归属地 → 外部测速站实测下载速度 → 对外输出达标节点。

## 输出

`GET /fetch`（或用 curl 访问根域名）返回按速度降序排列的成品节点：

```text
1.2.3.4:443#US美国|211.0MB/s
```

## 端点

| 路径 | 方法 | 说明 |
| --- | --- | --- |
| `/fetch` | GET | 订阅内容，只读 |
| `/status` | GET | JSON 统计与当前配置，只读 |
| `/probe?ip=host:port` | GET | 诊断：直接测指定端点（最多 5 个） |
| `/geo?ip=x.x.x.x` | GET | 诊断：查看三个归属源的原始答案 |
| `/` | GET | 浏览器返回管理页，命令行返回订阅内容 |
| `/save` | POST | 保存上游链接并立即拉取 |
| `/refresh` | POST | 重新拉取上游 |
| `/process-now` | POST | 立即跑一轮流水线（25 秒预算） |
| `/reprocess` | POST | 全部节点重置为待归属 |
| `/reset` | POST | 强制重建：重新拉取上游并全部重新排队 |

写接口不设鉴权，与旧版行为一致。

## 结构

```text
src/
  index.js    入口（fetch / scheduled）
  config.js   阈值、限额、外部地址
  lib/        ip、net、util、countries、format
  core/       model、store、upstream、geo、speed、pipeline、lock
  http/       router、admin、respond
test/         node --test 单元测试
```

节点状态保存在 KV 的单个 JSON 文档中，生命周期为
`new（待归属）→ geo（待测速）→ done（已测速）`，不可用节点进入 `skip`。

## 处理规则

- **上游**：单次最多拉取 44 个链接、并发 6（同时受单轮外部子请求预算 36 限制）；只保留 IP 端点，优选域名与无法解析的行剔除；节点上限 3000。
- **归属**：ip-api 与 GeoJS 权重 1，countries.dev 权重 0.5（实测该源常与另外两源冲突）；加权得分 ≥ 1.5 且严格领先才采纳。单节点失败 3 轮后降级为单源，4 轮仍失败则放行测速、地区留空。Cloudflare（AS13335）与中国大陆节点跳过。
- **测速**：串行请求、间隔 1.5 秒、每轮最多 40 个；遇 429/503 熔断 45 秒，等待配额恢复后继续本轮。
- **门槛**：实测下载速度 ≥ 40 MB/s 才输出。速度偏低或测出 0 速度先记失败，连续 3 轮淘汰；速度 0 且 TCP 不通立即淘汰；整轮至少 5 个样本且 ≥ 80% 为 0 速度时判定测速站异常，本轮不计失败。
- **复测**：测速结果超过 30 分钟重新排队，复测完成前仍按原速度输出，输出不会抖动。
- **节奏**：cron `*/5` 推进流水线，单轮限时 4.5 分钟；距上次拉取上游超过 8 小时则顺带刷新上游。
- **读路径**：只读 KV，不写状态、不调用外部接口。

所有阈值集中在 [src/config.js](./src/config.js)。

## 开发

```powershell
npm test             # 单元测试
npm run check        # 语法检查
npx wrangler dev     # 本地运行（本地 KV，不影响线上）
```

## 部署

```powershell
npx wrangler deploy
```

## 数据与回滚

KV 绑定 `LINKS_KV`：

- `links`：上游订阅链接
- `state`：节点状态文档（当前实现读写）
- `cached_aggregate`、`upstream_hash`：旧版键，仅在 `state` 不存在时读取 `cached_aggregate` 用于迁移，不再写入；保留以便回滚

回滚到旧版实现：`git checkout a03a62e -- work.js`，把 `wrangler.toml` 的 `main` 改回 `work.js` 后重新部署。
