<div align="center">
  <h1>GoTrade</h1>

  <p>
    <img src="https://img.shields.io/badge/Go-1.26+-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go 1.26+">
    <img src="https://img.shields.io/badge/Gin-HTTP-008ECF?style=flat-square" alt="Gin">
    <img src="https://img.shields.io/badge/MySQL-8.4-4479A1?style=flat-square&logo=mysql&logoColor=white" alt="MySQL 8.4">
    <img src="https://img.shields.io/badge/Redis-7-DC382D?style=flat-square&logo=redis&logoColor=white" alt="Redis 7">
    <img src="https://img.shields.io/badge/Kafka-3.9%20KRaft-231F20?style=flat-square&logo=apachekafka&logoColor=white" alt="Kafka 3.9">
    <img src="https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white" alt="Docker Compose">
    <img src="https://img.shields.io/badge/k6-Benchmarked-7D64FF?style=flat-square" alt="k6">
  </p>

  <p>面向多商家限时抢购与高并发交易场景的 <strong>Go 订单交易与可靠通知后端</strong>。</p>
  <p>聚焦<strong>强一致库存防超卖</strong>、<strong>高并发读缓存与限流护栏</strong>、<strong>本地消息表 + Kafka 异步投递</strong>及<strong>并发关单/迟到支付补偿</strong>。</p>
</div>

---

## 核心能力

高并发订单交易天然面临**热点库存超卖、外部慢接口拖垮主链路、重复提交与支付/关单并发竞态**等工程问题。GoTrade 围绕这些痛点构建了四层核心能力：

### 1. 强一致交易与防超卖链路

> 把防重放、实时核价与库存扣减收敛在同一个 MySQL 事务边界内，不超卖、不漂移。

- **冷热分表 + 原子扣减** — 商品静态信息（`product_sku`）与实时库存（`sku_inventory`）垂直拆分；下单事务内采用**先插订单唯一键、后扣热点库存**压缩行锁持有时间，通过 `WHERE available >= qty` 原子更新与数据库守恒约束杜绝超卖。
- **下单全链路幂等** — 基于 `(user_id, idempotency_key)` 唯一索引与请求体摘要校验，拦截并发重复提交并识别同键改参冲突；事务内强制回源校验最新售价，防价格漂移。
- **实测验证** — 1000 并发抢购 10 件库存集成测试实现 **0 超卖、0 错账**。

### 2. 静态读缓存与分布式限流护栏

> 用动静分离与双维度 Lua 令牌桶挡住重复读与突发流量，Redis 异常时平滑降级不拖垮交易。

- **动静分离防脏读** — Redis Cache-Aside 仅缓存静态 SKU 元数据，实时库存始终直读 MySQL，彻底规避高频扣减导致的库存脏读；商家改价或上下架后主动删缓存并配合 TTL 兜底。
- **三大缓存防护** — 进程内 `singleflight` 叠加 Redis 分布式互斥锁（Lua 校验 Token 安全释放）防缓存击穿，空值哨兵短 TTL 防缓存穿透，随机 TTL 抖动防缓存雪崩。
- **双维度原子限流** — Gin 中间件通过单条 Redis Lua 脚本原子校验**单用户 + 活动/SKU** 双令牌桶（均充足才同时扣减，防误扣）；Redis 宕机时无缝切回进程内本地令牌桶。

### 3. 可靠异步通知与最终一致闭环

> 通过本地消息表（Outbox）+ Kafka 剥离慢商户 Webhook 延迟，确保通知不丢、不重推、不互相阻塞。

- **消除双写漏洞** — 支付回调（强制 HMAC-SHA256 验签）在单个 MySQL 事务内同步完成支付单、订单、库存（`reserved -> sold`）更新及 `outbox_event` 落库。
- **短事务租约投递** — 后台 Outbox Relay 使用短事务 + `FOR UPDATE SKIP LOCKED` 认领待发事件，退出事务后再发布至 Kafka，避免网络抖动拖住数据库锁。
- **消费幂等与毒丸隔离** — Kafka 消费端关闭自动提交，处理完成后手动提交位点并在异常时回退游标；依托 `merchant_webhook_delivery` 联合唯一索引幂等去重，商户接口失败走指数退避重试，超限转入死信状态防止单商户拖死整条分区。

### 4. 超时关单与并发资金状态机

> 解决“超时关单”与“支付回调”的经典并发竞态，自动释放库存并对迟到扣款触发退款补偿。

- **索引游标定时关单** — 后台扫描器基于联合索引 `(status, expires_at, id)` 分批扫描过期未付订单，逐单小事务释放 `reserved -> available`。
- **防死锁与迟到支付补偿** — 支付回调与超时关单严格保持同序加锁（`trade_order -> payment_record -> sku_inventory`）；订单一旦进入 `CANCELED` 终态永不强行复活，迟到到达的成功支付回调自动落库 `LATE_PAYMENT` 退款补偿单。

---

## 系统流程

```mermaid
sequenceDiagram
    autonumber
    actor Buyer as 买家
    participant API as GoTrade API (Gin)
    participant Redis as Redis (缓存/限流)
    participant DB as MySQL (InnoDB)
    participant Relay as Outbox Relay
    participant Kafka as Kafka KRaft
    participant Consumer as Webhook Consumer
    actor Merchant as 外部商户服务

    Buyer->>API: 浏览商品详情 GET /api/v1/skus/:id
    API->>Redis: Cache-Aside 查静态 SKU（singleflight + 互斥锁）
    API->>DB: 直查实时库存 sku_inventory
    API-->>Buyer: 返回商品元数据 + 实时库存

    Buyer->>API: 提交下单 POST /api/v1/orders（带 Idempotency-Key）
    API->>Redis: Lua 双维度令牌桶限流校验
    API->>DB: 单事务：核价 -> INSERT trade_order -> 原子预占库存
    API-->>Buyer: 返回待支付订单（15 分钟过期）

    Buyer->>API: 发起支付并完成网关回调（HMAC 验签）
    API->>DB: 单事务：支付单 SUCCEEDED + 订单 PAID + 库存转 sold + 写 outbox_event
    API-->>Buyer: 立即返回回调受理成功

    Relay->>DB: 短事务 SKIP LOCKED 认领待发 outbox_event
    Relay->>Kafka: 同步发布支付成功事件并标记 SENT
    Kafka->>Consumer: 消费事件（手动提交位点）
    Consumer->>DB: 唯一索引去重记录 merchant_webhook_delivery
    Consumer->>Merchant: 签名 HTTP Webhook 推送（失败指数退避重试）
```

<details>
<summary>点击查看完整业务与状态流转矢量架构图</summary>

![GoTrade 核心业务与数据流转架构图](./docs/gotrade_business_flow.svg)

</details>

---
## 基准压测与故障验证

项目内置一键可复现的 k6 控制变量 A/B 压测脚本（`bash loadtest/run_benchmarks.sh`）与全套并发/故障注入集成测试，完整原始汇总见 [loadtest/results/summary.md](./loadtest/results/summary.md)。

### k6 对比压测结果

> 测试配置：单机 Docker Compose 同机部署 MySQL 8.4（默认 ACID 强刷盘）+ Redis 7 + Kafka 3.9 KRaft，全部 4 组测试错误率均为 **0.00%**。

| 压测场景 | 总请求数 | QPS | Avg | P95 | P99 | 核心观测指标 |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **A1：关闭缓存读混合**（80 VU, 15s） | 12,425 | 785.83 | 98.97ms | 939.82ms | 1002.76ms | `Com_select` Δ = 26,266；`sku_detail` P95 = **8.10ms** |
| **A2：开启缓存读混合**（80 VU, 15s） | 13,036 | 810.44 | 95.17ms | 938.41ms | 1000.06ms | `Com_select` 下降 **39.87%**；命中率 **99.9%**；`sku_detail` P95 降至 **4.65ms（-42.6%）** |
| **B1：同步推送 500ms 慢 Webhook** | 1,548 | 99.67 | 197.51ms | 544.04ms | 564.34ms | 回调受理 Avg = **534.88ms** / P95 = **555.54ms**；完成回调 516 笔 |
| **B2：Outbox + Kafka 异步 Webhook** | 6,669 | **463.80** | **44.94ms** | **77.36ms** | **190.02ms** | 回调受理 Avg 降至 **52.02ms（-90.3%）** / P95 **108.45ms（-80.5%）**；总 QPS 提升 **4.65×** |
| **C：Redis Lua 双维度限流**（40 VU, 10s） | 94,483 | **9,446.51** | **3.95ms** | **7.32ms** | **10.38ms** | 精准拦截 `429` **99.88%**（94,374 / 94,483），0 异常错误 |
| **D：单热点 SKU 下单写基线**（60 VU, 15s） | 802 | 49.5 ~ 88.2 | 667 ~ 1164ms | 724 ~ 1296ms | 755 ~ 1314ms | 实测单行锁 + 强刷盘物理上限（0 超卖），为库存分桶 / Redis 预扣演进提供量化依据 |

### 自动化并发与故障注入测试（`go test -race` 全通过）

- **高并发防超卖**：1000 并发抢 10 件库存 → 恰好成功 10 单、990 笔返回库存不足，库存守恒 `available=0, reserved=10, sold=0`。
- **下单与回调幂等**：20 并发同 `Idempotency-Key` 仅预占 1 次库存并返回同一订单；同键改参返回 `409`；同一支付回调重放 5 次仅写 1 条 Outbox。
- **支付与关单并发竞态**：100 轮随机交错竞态测试 → 0 死锁、0 库存泄漏，关单后到达的迟到支付 100% 自动落库 `LATE_PAYMENT` 退款单。
- **中间件故障注入**：模拟外部商户连续返回 `503` 自动退避重试送达；真实停机 Kafka 容器期间消息安全滞留 Outbox 并在恢复后自动补发；停机 Redis 容器后读链路无缝降级 MySQL、限流无缝切换本地令牌桶。

---

## 技术栈

| 层次 | 技术 | 用途 |
| :--- | :--- | :--- |
| Web 控制台 | 原生 HTML / CSS / ES6 JS（零构建依赖） | 挂载在 `:8080`，覆盖注册登录、商品/库存管理、下单支付与 Webhook 观测 |
| API 与服务层 | Go 1.26+、Gin、`database/sql` + `sqlx` | 路由分组鉴权（JWT / HMAC）、手写精准 SQL、限流中间件与优雅停机 |
| 缓存与限流 | Redis 7、`go-redis/v9`、Lua、`singleflight` | 静态 SKU 读缓存、分布式互斥锁、双维度原子令牌桶限流与本地降级 |
| 异步消息 | Kafka 3.9（KRaft）、`twmb/franz-go` | 承接 Outbox 支付成功事件，手动位点提交与商户 Webhook 异步投递 |
| 数据存储 | MySQL 8.4（InnoDB） | 9 张无外键表，冷热分表、强一致事务、状态机与本地消息表 |
| 测试与压测 | `go test -race`、Go Fuzz、k6、Docker Compose | 并发防超卖、故障注入演练、控制变量 A/B 基准压测与轻量容器编排 |

---

## 本地运行

### 环境要求

| 组件 | 要求 | 说明 |
| :--- | :--- | :--- |
| Go | 1.26+ | 后端编译与运行环境 |
| Docker | Compose v2+ | 一键启动 MySQL 8.4、Redis 7、Kafka 3.9 KRaft |
| k6 | 可选 | 仅复现 A/B 对比压测时需要 |

### 1. 启动中间件

```bash
make infra-up
```

该命令通过 [deploy/compose.yaml](./deploy/compose.yaml) 启动带内存上限保护的 MySQL（`:3306`）、Redis（`:16379`）与 Kafka KRaft（`:9092`），并自动导入建表语句 [migrations/001_init.sql](./migrations/001_init.sql)。

### 2. 启动后端与模拟商户服务

```bash
# 终端 1：启动模拟外部商户 Webhook 接收端（支持延迟与 503 故障注入，默认 :8089）
make run-mockwebhook

# 终端 2：启动 GoTrade API 与后台 Worker（默认 :8080）
make run-api
```

服务就绪后：
- 健康检查：`curl http://127.0.0.1:8080/healthz`（返回 MySQL / Redis / Kafka 组件状态）
- 演示控制台：浏览器直接打开 `http://127.0.0.1:8080` 即可体验完整买家/商户全流程。

### 3. 运行测试与压测

```bash
make test-unit          # 核心单元测试（带 -race 竞态检测）
make test-integration   # 高并发防超卖、关单竞态与故障注入集成测试
make test-qa            # 红队并发状态机、安全模糊与回归测试
make bench-all          # 一键复现全套 k6 对比压测并生成 summary.md
```

### 常见问题

| 现象 | 处理方式 |
| :--- | :--- |
| 本地 `curl` / `k6` 访问 `127.0.0.1` 走代理报错 | 使用 `Makefile` 命令（已对子进程隔离 `NO_PROXY=127.0.0.1,localhost`），或手动为单条命令取消代理环境变量 |
| 本机已占用 `6379` 端口导致 Redis 启动冲突 | 项目已默认将容器 Redis 映射至 `16379`，无需停掉宿主机 Redis |
| 测试完毕释放本机内存 | 执行 `make infra-down` 停止并回收所有中间件容器 |

---

## 目录结构

```text
GoTrade
├── cmd/
│   ├── gotrade/         # 主服务入口：依赖装配、路由鉴权、Worker 管理与优雅停机
│   └── mockwebhook/     # 模拟外部商户 Webhook 服务（支持延迟与故障注入）
├── internal/
│   ├── auth/            # 注册登录、JWT 与数据库实时角色核验中间件
│   ├── merchant/        # 商户入驻、Webhook 配置与投递记录查询
│   ├── product/         # 商品 SKU 管理与原子库存调整
│   ├── cache/           # 静态 SKU 缓存（空值防穿透、singleflight + 分布式锁防击穿、随机 TTL）
│   ├── ratelimit/       # Redis Lua 双维度令牌桶限流中间件与本地降级
│   ├── order/           # 下单防超卖事务、幂等校验、取消与超时关单逻辑
│   ├── payment/         # 支付单、HMAC 验签回调、Outbox 落库与迟到支付退款补偿
│   ├── outbox/          # 短事务 SKIP LOCKED 本地消息表中继器
│   ├── mq/              # Kafka 发布端与手动位点提交的 Webhook 消费端
│   ├── jobs/            # 联合索引游标分页超时关单扫描器
│   └── store/           # MySQL / Redis / Kafka 客户端初始化与健康检查
├── migrations/          # MySQL 建表 SQL（9 张无外键表 + 守恒/唯一约束）
├── deploy/              # Docker Compose 轻量基础设施编排
├── loadtest/            # k6 对比压测脚本与实测汇总报告
├── tests/               # 集成测试、红队并发/安全模糊测试
├── scripts/             # 端到端冒烟验证脚本
├── web/                 # 内置零构建依赖演示前端
└── docs/                # 架构矢量图
```

---

## 关键设计取舍

- **为什么保留 MySQL 强一致扣减而非直接全量走 Redis 预扣**：交易订单核心诉求是零超卖与强账实一致，单机基准实测单热点行锁上限约 50~88 TPS；在中等并发下先靠“先插单后扣库存 + 冷热分表”压榨 DB 并发，更高并发可平滑演进至“库存分桶 → 极端秒杀前置 Redis+Lua 预扣 + MQ 异步建单 + 离线对账”。
- **为什么用 Outbox + 索引扫表补齐 Kafka 能力**：Kafka 原生不提供事务消息与任意延迟队列；采用本地消息表 + `SKIP LOCKED` 消除双写丢消息，采用联合索引游标扫表保证重启不丢关单，大流量时可平滑升级至 Binlog CDC 与原生延迟消息。
- **为什么用 `WORKER_ENABLED` 开关做逻辑隔离**：单二进制便于本地一键拉起与全链路压测，上线时可通过环境变量独立部署 API 节点（`WORKER_ENABLED=false`）与后台消费/扫表节点（`WORKER_ENABLED=true`），隔离故障域并按需扩缩容。
