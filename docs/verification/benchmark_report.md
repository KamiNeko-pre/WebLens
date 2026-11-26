# GoRelay v3 全量测试与性能基准验证报告

> **测试日期**：2026-11-26（`2026-11-26T16:38:09Z`）  
> **被测代码 Commit SHA**：`e05a6ac`（`e05a6acb828126743eb6223cdeecbfc2778301e1`）  
> **测试环境**：Windows 11 (`amd64`) · Go `1.26.1` · 独立隔离 Docker `mysql:8.4`（`--innodb-buffer-pool-size=268435456`，256 MiB Buffer Pool）· `redis:7.4-alpine`  
> **测试边界说明**：本报告中的吞吐、延迟与故障注入指标均在本地可控隔离基准环境（`cmd/bench-mcp -mode v3-rigor`）中采集，用于评估并发控制、故障熔断、队列调度与 SQL 索引设计的工程效果，不代表公网复杂网络波动下的生产 SLA。

---

## 1. 复现命令

```bash
# 1) 启动隔离 MySQL 8.4 (256 MiB Buffer Pool) 与 Redis 7.4
docker run -d --name gorelay-bench-mysql -p 13309:3306 \
  -e MYSQL_ALLOW_EMPTY_PASSWORD=yes -e MYSQL_DATABASE=gorelay \
  mysql:8.4 --innodb-buffer-pool-size=268435456
docker run -d --name gorelay-bench-redis -p 16379:6379 redis:7.4-alpine

# 2) 静态检查 + 全量单元与真实 MySQL 集成测试
go vet ./cmd/... ./internal/...
MYSQL_INTEGRATION_DSN="root:@tcp(127.0.0.1:13309)/gorelay?charset=utf8mb4&parseTime=True&loc=UTC" \
  REDIS_ADDR="127.0.0.1:16379" \
  go test -count=1 ./cmd/... ./internal/...

# 3) 运行完整 v3-rigor 四维基准（单轮全量约 6 分钟）
MYSQL_INTEGRATION_DSN="root:@tcp(127.0.0.1:13309)/gorelay?charset=utf8mb4&parseTime=True&loc=UTC" \
  REDIS_ADDR="127.0.0.1:16379" \
  go run ./cmd/bench-mcp -mode v3-rigor
```

---

## 2. 静态检查与全量测试结果（`go vet` + `go test`）

| 检查项 | 覆盖范围 | 结果 | 耗时 |
| :--- | :--- | :---: | ---: |
| `go vet ./cmd/... ./internal/...` | 全部 Go 包 | **PASS (exit 0)** | < 2s |
| `go test -count=1 ./cmd/... ./internal/...` | 24 个含测试包（含 MySQL 集成用例与 `class_invariants_test.go`、`contract_invariants_test.go`） | **24/24 PASS (0 失败)** | ~168s |

关键测试包执行摘要：`gorelay/cmd/bench-mcp (0.905s)`、`gorelay/cmd/eval-mcp (12.349s)`、`gorelay/cmd/publisher (0.587s)`、`gorelay/internal/connector (52.827s)`、`gorelay/internal/pipeline (51.937s)`、`gorelay/internal/router (20.421s)`、`gorelay/internal/mcpserver (10.297s)`、`gorelay/internal/acquisition (3.010s)`、`gorelay/internal/fetchgov (2.739s)`、`gorelay/internal/probe (2.178s)`、`gorelay/internal/engine (2.227s)`、`gorelay/internal/worker (0.519s)`，其余所有含测试包均 `ok`。

---

## 3. `v3-rigor` 四维实测摘要（总耗时 `372,981 ms`）

### 3.1 `E-Sec`：安全隔离矩阵、双域名故障熔断与 `-child` 子进程压测

1. **安全与资源边界向量矩阵：`22 / 22` 全部拦截**
   - 内网与隧道 SSRF 拦截（15 项）：`ipv4_loopback`、`rfc1918_10/172/192`、`aws_metadata`、`alibaba_metadata`、`cgnat_100_64`、`ipv6_loopback`、`ipv4_mapped_ipv6_metadata`、`nat64_metadata`、`6to4_loopback`、`teredo_tunnel`、`non_http_scheme_file`、`userinfo_url_smuggling`、`render_precheck_metadata`。
   - 凭据与响应体积边界（3 项）：`auth_profile_wildcard_rejected`、`auth_secret_echo_blocked`、`oversized_body_cap_5mb`（`6 MiB` 超过 `5 MiB` 上限触发 `BODY_TOO_LARGE`）。
   - Lua 进程级沙箱与资源限制（4 项）：`lua_os_io_sandbox_stripped`、`lua_infinite_loop_context_timeout`（`150ms` 截止）、`lua_callstack_256_overflow_blocked`、`lua_child_process_zero_env_isolation`。

2. **双域名故障熔断对照（15s 压测：2s 正常 + 8s 故障域注入 `HTTP 429 + 350ms` 阻塞 + 5s 冷却自愈，共享 8 槽位连接池）**

| 指标（故障窗口 8s 内采集） | 无单域治理 (`off_no_governor`) | 开启单域熔断治理 (`on_per_domain_governor`) | 实测变化 |
| :--- | ---: | ---: | :--- |
| 健康域名 P50 / P95 / P99 | `138.85` / `365.78` / `366.08 ms` | `25.51` / **`32.60`** / `35.29 ms` | P95 降低 **`91.1%`**（**`11.22×`**） |
| 健康域名成功完成请求数 | `175`（`0` 失败） | **`3,421`**（`0` 失败） | 提升 **`19.55×`** |
| 故障期间穿透到故障域请求数 | `179` | **`24`** | 减少 **`86.6%`** |
| 故障解除后自愈成功率（`13.5..15s`） | `394 / 394` | **`387 / 387`** | **`100%`** 自愈 |

3. **50 并发 `-child` 独立沙箱进程压测（`concurrency_cap = 4`）**
   - `50 / 50` 全部成功，`secret_leaks = 0`（环境变量零泄露），P50 `211.31 ms` / P95 `370.75 ms`，总墙钟时间 `404 ms`。

---

### 3.2 `E-Hot`：双副本热点倾斜消融与热点建单 `1213` 死锁回归

1. **2 独立副本 + 真实 MySQL 8.4 + 20 源二八倾斜稳态压测（4 个热源占 80% 流量，上游延迟 `50 ms`）**

| 实验组 | 总请求 / 报错 | 吞吐 (QPS) | P50 / P95 / P99 | 回源次数 / 回源占比 | 相对变化 |
| :--- | :---: | ---: | :---: | :---: | :--- |
| **A：无去重** (`group_a_no_dedup`) | `368 / 0` | `28.29` | `1116.35 / 1225.06 / 1276.13 ms` | `368` (`100.00%`) | 基线 |
| **B：仅进程内 Singleflight** (`group_b_local_singleflight_only`) | `1,060 / 0` | `85.18` | `378.42 / 684.33 / 757.45 ms` | `351` (`33.11%`) | 吞吐 `3.01×` |
| **C：Singleflight + MySQL 在途唯一键两级去重** (`group_c_two_level_full`) | `1,904 / 0` | **`155.37`** | `207.05 / 349.76 / 453.49 ms` | `417` (**`21.90%`**) | 吞吐 **`5.49×` vs A**（`1.82×` vs B）；回源占比 **`-78.10%` vs A**（`-33.86%` vs B） |

2. **单热键并发建单争抢验证 (`direct_8_replica_db_contention`)**
   - 实验条件：`100` 轮 × `8` 并发协程直压同一热键（共 `800` 次并发争抢真实 MySQL 建单，验证单连接事务内 `GET_LOCK` 至 `COMMIT` 后释放机制）。
   - 实测结果：精准建单 **`100`** 条，InnoDB `1213` 死锁 **`0`** 次，未捕获错误 **`0`** 次。

---

### 3.3 `E-Chaos`：2 万任务排空、Worker 水平扩展与 10 轮混沌故障演练

1. **Worker 水平扩展（`1,000` 任务，`10 ms` 模拟 I/O）与 `20,000` 积压排空**

| 并发 Worker 数 | 任务数 | 模拟 I/O | 墙钟耗时 | 吞吐 (`tasks/s`) | 相对 1 Worker 加速比 | 终态残余 (Outbox / PEL) |
| :---: | ---: | :---: | ---: | ---: | ---: | :---: |
| `1` | `1,000` | `10 ms` | `47,886 ms` | `20.88` | `1.00×` | `0 / 0` |
| `4` | `1,000` | `10 ms` | `12,986 ms` | `77.00` | `3.69×` | `0 / 0` |
| `8` | `1,000` | `10 ms` | `7,467 ms` | `133.92` | `6.41×` | `0 / 0` |
| `16` | `1,000` | `10 ms` | `4,202 ms` | **`237.97`** | **`11.40×`** | `0 / 0` |
| `16`（大积压） | `20,000` | `10 ms` | **`88,200 ms`** | **`226.76`** | `10.86×` | **`0 / 0`** |

2. **10 轮混沌故障注入矩阵**
   - `5` 轮 Redis 未认领消息丢失恢复：**`5 / 5`** 通过；
   - `5` 轮多页执行期间 Worker 冻结停滞、租约过期接管与僵尸写库注入：**`5 / 5`** 通过；
   - 总恢复率：**`100%`**；故障恢复后已提交分页重复采集次数：**`0`**；过期令牌 CAS 写库拦截：**`10 / 10`**；归档 Gzip SHA-256 完整性核验：**`20 / 20`**。

---

### 3.4 `E-SQL`：50 万行超大表复合覆盖索引 A/B 对比与 `ngram` 全文索引检索

- 数据规模：`snapshot_blobs` 共 **`500,001`** 行，表体积 **`956.28 MiB`**，显式大于 `256 MiB` InnoDB Buffer Pool（`working_set_exceeds_buffer_pool = true`），16 并发各执行 `320` 次聚合查询。

| 索引方案 | `EXPLAIN Extra` | 物理页读增量 (`Innodb_buffer_pool_reads`) | P50 / P95 / P99 | QPS | 对比结论 |
| :--- | :---: | ---: | :---: | ---: | :--- |
| 旧二级索引 `idx_snapshot_source_fetched`（需回表） | *(空)* | `207,019` | `1,825.60` / **`2,374.72`** / `3,024.31 ms` | `9.00` | 基线 |
| 复合覆盖索引 `idx_snapshot_source_cover` | **`Using index`** | **`2,644`** | `13.78` / **`26.84`** / `29.66 ms` | **`968.35`** | 物理页读 **`-98.72%`**，P95 **`-98.87%`**，QPS **`107.59×`** |

- **`EXPLAIN ANALYZE` 实测执行计划摘录**：
  - 旧索引：`Index lookup on snapshot_blobs using idx_snapshot_source_fetched (source_id='esql_src_000') (actual time=22.9..1654 rows=5000 loops=1)`
  - 复合覆盖索引：`Covering index lookup on snapshot_blobs using idx_snapshot_source_cover (source_id='esql_src_000') (actual time=0.0249..7.07 rows=5000 loops=1)`
- **`snapshot_chunks` MySQL `FULLTEXT ngram` 检索延迟基准**：`5,000` 条双语切片，16 并发 `160` 次查询，P50 `70.16 ms`、P95 `107.98 ms`、`221.37 QPS`（基准固定语料精确命中率 `100%`；关于含篡改与跨段干扰负样本的核验评测见 [`evidence_verification_report.md`](evidence_verification_report.md)）。
