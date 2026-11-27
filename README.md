# GoTrade V2

面向**多商家限时抢购与高并发订单交易场景**的 Go 后端核心系统。项目采用清晰的分层模块化单体（支持通过环境变量逻辑隔离 API 与后台 Worker），不堆砌繁杂页面，专注用可复现的集成测试、故障注入与 k6 对比压测来验证高并发交易系统中的核心工程问题。

---

## 核心业务与数据流转架构

![GoTrade V2 核心业务与数据流转矢量图](./docs/gotrade_business_flow.svg)

---

## 核心技术栈

| 分层 | 选型 | 职责说明 |
| :--- | :--- | :--- |
| **语言与框架** | Go 1.26+ / Gin | 高性能 HTTP 服务、JWT 鉴权、限流中间件与优雅停机 |
| **数据持久层** | `database/sql` + `sqlx` / MySQL 8 | 手写精准 SQL，9 张无外键表；冷热分表（`product_sku` / `sku_inventory`）与强一致事务 |
| **缓存与限流** | Redis 7 / `go-redis/v9` + Lua | 静态 SKU Cache-Aside 读缓存、分布式用户/活动双维度原子限流（支持本地降级） |
| **异步消息** | Kafka KRaft / `twmb/franz-go` | 承接 Transactional Outbox 支付成功事件，异步投递外部商家 Webhook |
| **压测与验证** | `go test -race` / k6 / `mockwebhook` | 并发抢购防超卖、关单竞态、故障注入与 A/B 对比基准压测 |

---

## 5 大工程亮点

1. **强一致库存扣减 + 下单全链路幂等**
   - 商品静态信息与实时库存冷热分离，下单事务末尾执行原子条件更新（`UPDATE sku_inventory SET available = available - ?, reserved = reserved + ? WHERE sku_id = ? AND available >= ?`），缩短热点行持锁时间并绝对防超卖。
   - 依托 `(user_id, idempotency_key)` 唯一索引 + 请求体摘要校验实现幂等重放与参数冲突拦截，并在事务内二次校验商家最新权威价格防止价格漂移。
2. **静态 SKU 读缓存与读写隔离**
   - Redis Cache-Aside 仅缓存静态 SKU 元数据，实时库存始终直读 MySQL，彻底杜绝库存脏读；查询链路结合 `singleflight` 防缓存击穿、空值短 TTL 防穿透，商家改价/上下架后主动失效缓存。
3. **Redis Lua 分布式双维度限流与降级保护**
   - 在下单接口前置 Gin 限流中间件，通过 Redis Lua 脚本原子校验**单用户频率**与**活动总流量**双维度阈值，超限直接返回 `429 Too Many Requests` 将洪峰拦截在 MySQL 之外；Redis 不可用时自动无缝降级为进程内本地限流。
4. **Transactional Outbox + Kafka 真异步 Webhook 投递**
   - 支付成功回调（强制 HMAC-SHA256 验签）在同一 MySQL 事务内完成支付单、订单、库存（`reserved -> sold`）更新及 `outbox_event` 落库，避免双写丢消息。
   - 后台 Outbox Relay 使用短事务 + `FOR UPDATE SKIP LOCKED` 认领事件发送至 Kafka；Webhook Consumer 通过 `merchant_webhook_delivery` 唯一约束去重，并对慢响应/失败的外部商户执行签名推送与指数退避重试，支付主链路完全不受外部延迟拖累。
5. **超时自动关单与“迟到支付”退款补偿**
   - 后台关单扫描器基于联合索引 `(status, expires_at, id)` 配合 `FOR UPDATE SKIP LOCKED` 分批安全扫描超时未付订单，原子释放 `reserved` 库存回 `available`。
   - 针对“关单瞬间刚好收到支付回调”的经典并发竞态：已关闭订单绝不强行复活为 `PAID`，而是保持 `CANCELED` 并自动写入 `LATE_PAYMENT` 退款补偿记录，保障库存与资金双账一致。

---

## 快速启动

### 1. 启动基础设施（MySQL 8 / Redis 7 / Kafka KRaft）

```bash
make infra-up
```

### 2. 启动模拟外部商户 Webhook 服务（支持延迟与故障注入，默认 `:8089`）

```bash
make run-mockwebhook
```

### 3. 启动 GoTrade API 与后台 Worker 服务（默认 `:8080`）

```bash
make run-api
# 若本地入口需显式指定 cmd/gotrade，可直接运行：
# go run ./cmd/gotrade
```

服务就绪后可访问 `GET http://127.0.0.1:8080/healthz` 查看 MySQL / Redis / Kafka 组件健康状态。

---

## 测试与压测复现

### 单元测试与集成测试

```bash
# 运行核心单元测试（带竞态检测）
make test-unit

# 运行全链路集成测试（含高并发防超卖、关单竞态、迟到支付补偿、Broker/Webhook 故障注入）
make test-integration
```

### 一键复现全套 k6 对比压测

```bash
bash loadtest/run_benchmarks.sh
```

脚本会自动编译 `/tmp/gotrade-bin` 与 `/tmp/mockwebhook-bin`，初始化压测商户、10 个买家 JWT 与 4 个高库存（`100000`）在售 SKU，依次运行 4 组对比压测并将原始 JSON 与汇总报告输出至 `loadtest/results/summary.md`：

- **A1 vs A2**：`CACHE_ENABLED=false` vs `CACHE_ENABLED=true` 混合读压测（同步统计 MySQL `Com_select` 增量）
- **B1 vs B2**：模拟商户注入 `500ms` 延迟下，同步推送 Webhook（`SYNC_WEBHOOK_FOR_BENCH=true`）vs Outbox + Kafka 异步投递（`SYNC_WEBHOOK_FOR_BENCH=false`）
- **C**：开启 Redis Lua 双维度限流（用户 `10 req/s`、活动 `200 req/s`）拦截效果验证
- **D**：关闭限流条件下的热点 SKU 下单 TPS 基线压测

---

## 实测结果（本机 WSL2 Ubuntu 实测数据，全部可一键复现）

> **测试环境**：12 vCPU / 11 GiB RAM（WSL2 Linux + Docker Engine 29.1.3，MySQL 8.4 默认强刷盘 ACID + Redis 7 + Kafka 3.9 KRaft，同机压测控制变量 A/B 对照，完整报告见 [loadtest/results/summary.md](./loadtest/results/summary.md)）。

| 压测场景 | 总请求数 | QPS (req/s) | Avg 延迟 (ms) | P95 延迟 (ms) | P99 延迟 (ms) | 错误率 | 关键实测观测指标 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| **A1：Cache OFF 读混合** (80 VU, 15s) | 12,425 | 785.83 | 98.97 | 939.82 | 1002.76 | 0.00% | `Com_select` Δ=**26,266**；命中率 `0.0%`；`sku_detail` P95=`8.10ms` |
| **A2：Cache ON 读混合** (80 VU, 15s) | 13,036 | 810.44 | 95.17 | 938.41 | 1000.06 | 0.00% | `Com_select` Δ=**15,793（下降 39.87%）**；命中率 **99.9%**；`sku_detail` P95 降至 **`4.65ms`（-42.6%）**（注：动静分离刻意保留实时库存直查 DB） |
| **B1：Sync 500ms Webhook** (20 VU×20 SKU, 15s) | 1,548 | 99.67 | 197.51 | 544.04 | 564.34 | 0.00% | 支付回调受理 avg=**`534.88ms`** / P95=**`555.54ms`** / P99=**`571.97ms`**；成功回调 `516` 笔 |
| **B2：Async Outbox+Kafka 500ms Webhook** (20 VU×20 SKU, 15s) | 6,669 | **463.80** | **44.94** | **77.36** | **190.02** | 0.00% | 支付回调受理 avg 降至 **`52.02ms`（-90.3%）** / P95 **`108.45ms`（-80.5%）** / P99 **`192.46ms`（-66.4%）**；成功回调 **`2,223` 笔（4.31×）**，总 QPS 提升 **4.65×** |
| **C：Redis Lua 双维度限流** (40 VU, 10s) | 94,483 | **9,446.51** | **3.95** | **7.32** | **10.38** | 0.00% | 拦截 `429` 共 **`94,374` 次（99.88%）**，放行 `109` 笔（精准贴合 `10/s` 用户配额），0 其他错误 |
| **D：单热点 SKU 下单写基线** (60 VU, 15s) | 802 | 49.52 ~ 88.20 | 667 ~ 1164 | 724 ~ 1296 | 755 ~ 1314 | 0.00% | 实测定位 MySQL 单行锁 + 强刷盘吞吐边界（无超卖、0 报错），作为库存分桶 / Redis 预扣演进依据 |

### 自动化并发与故障注入验证（`go test -v ./tests/integration/...` 7/7 全部通过）

1. **`TestAntiOversell_1000Concurrent_10Stock`**（1.44s）：1000 并发抢 10 件库存 → 恰好成功 10 单、990 笔返回 `ErrInsufficientStock`，`available=0, reserved=10, sold=0`。
2. **`TestOrderIdempotency_ConcurrentReplayAndConflicts`**（0.33s）：20 并发同 `Idempotency-Key` 重放返回同一 `orderNo`、仅预占 1 次库存；同键改参返回 `409`，改价返回 `ErrPriceChanged`。
3. **`TestPaymentCallbackIdempotency_5xReplay`**（0.35s）：同一支付回调重放 5 次，`reserved→sold` 仅发生 1 次，`outbox_event` 仅写 1 条。
4. **`TestPaymentVsCancelRace_100Rounds`**（9.00s）：100 轮支付回调与主动取消并发竞态 → 零非法状态、零库存泄漏，取消后到达的迟到支付 100% 自动落库 `LATE_PAYMENT` 补偿退款单。
5. **`TestOutboxAndWebhook_RetryAndIdempotentDelivery`**（0.66s）：模拟商户连续 2 次返回 `503` 后第 3 次成功，自动退避重试送达；重复投递同一事件 3 次，唯一索引拦截实现 0 重复推送。
6. **`TestOutboxRecovery_BrokerDownThenRecovered`**（0.21s）：Kafka 不可用期间事件安全留在 `outbox_event`（`PENDING`），恢复后自动补发并标记 `SENT`。
7. **`TestTimeoutScannerAndRedisDegradation`**（4.90s）：超时扫描器精准关闭过期未付单释放库存并跳过已付单；Redis 不可用时商品读无缝降级 MySQL、限流无缝切换进程内本地令牌桶。
