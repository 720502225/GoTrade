# GoTrade V2 k6 Benchmark Summary

- **Generated At**: 2026-11-24 07:15:42 UTC
- **Run ID**: `1795504424_309783`
- **Seeded SKUs**: `5,6,7,8` (initialStock=100000, priceFen=19900)

| Benchmark | Total Reqs | QPS (req/s) | Avg (ms) | P95 (ms) | P99 (ms) | Error Rate | Notes |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| A1: Cache OFF (Read Mix) | 12,425 | 785.83 | 98.97 | 939.82 | 1002.76 | 0.00% | Com_select Δ=26,266; cache_hit=0.0%; sku_detail P95=8.10ms; order_create P95=1033.20ms |
| A2: Cache ON (Read Mix) | 13,036 | 810.44 | 95.17 | 938.41 | 1000.06 | 0.00% | Com_select Δ=15,793 (39.9% offload); cache_hit=99.9%; sku_detail P95=4.65ms; order_create P95=1024.20ms |
| B1: Sync 500ms Webhook | 1,548 | 99.67 | 197.51 | 544.04 | 564.34 | 0.00% | callback avg=534.88ms / P95=555.54ms / P99=571.97ms; callback_ok=516 |
| B2: Async Outbox+Kafka 500ms Webhook | 6,669 | 463.80 | 44.94 | 77.36 | 190.02 | 0.00% | callback avg=52.02ms / P95=108.45ms / P99=192.46ms; callback_ok=2,223 |
| C: Redis Lua Rate Limit | 94,483 | 9446.51 | 3.95 | 7.32 | 10.38 | 0.00% | allowed=109, 429=94,374 (99.88%), other_err=0 |
| D: Hot SKU TPS Baseline | 802 | 49.52 | 1164.36 | 1296.81 | 1314.75 | 0.00% | orders_created=802 (49.52 orders/s); hot_order P95=1296.81ms / P99=1314.75ms |

## MySQL Read Offload Comparison (A1 vs A2)

- **A1 (Cache OFF) `Com_select` Δ**: `26,266`
- **A2 (Cache ON) `Com_select` Δ**: `15,793`
- **`Com_select` Reduction**: `39.87%`
