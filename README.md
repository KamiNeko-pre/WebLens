<p align="center">
  <picture>
    <source media="(max-width: 640px)" srcset=".github/assets/readme-hero-mobile.svg">
    <img src=".github/assets/readme-hero.svg" alt="GoRelay — 自托管的 MCP 外部数据连接器服务" width="1200">
  </picture>
</p>

<p align="center">
  <a href="#快速开始">快速开始</a> &nbsp;·&nbsp;
  <a href="#适用边界">适用边界</a> &nbsp;·&nbsp;
  <a href="#架构与核心机制">架构与机制</a> &nbsp;·&nbsp;
  <a href="#mcp-工具">MCP 工具</a> &nbsp;·&nbsp;
  <a href="docs/architecture-v2.md">设计文档</a>
</p>

---

**GoRelay** 是一个自托管的 MCP 服务，用 Go、独立进程 Lua 沙箱、MySQL 和 Redis Streams 实现，面向 Claude Code、Cursor、Codex 等支持 MCP 的 Agent。

它解决的问题很具体：让 Agent 跨会话反复访问同一批公开接口或网页时，不必每次都重抓几百 KB 原始页面塞进上下文，也不必每次重写解析脚本。首次探测并验证通过的规则会存成带版本号的连接器（JSON 接口用声明式配置，复杂网页用隔离子进程 Lua），后续对话直接查本地缓存，在服务端算好过滤、分组汇总或链接提取后再返回；原始响应按 SHA-256 压缩留盘，支持 BM25 检索核对。

## 适用边界

- **适合用 GoRelay**：需要给 Agent 接一批**长期复用**的外部接口或页面；希望在服务端做聚合/裁剪、避免原始 HTML 占满上下文；需要字段漂移拦截、版本回退和原文追溯；接受自托管常驻服务。
- **不适合用 GoRelay**：
  - 只是临时抓一两篇网页文章 → 直接用客户端自带 `WebFetch` 或 Firecrawl，没必要为此部署 MySQL 和 Redis。
  - 需要绕过强反爬、打码或代理 IP 轮换 → GoRelay 默认遵守 `robots.txt`，不内置代理池或反爬绕过。
  - 想要零依赖单文件本地工具 → 当前版本面向多页异步任务和故障恢复，依赖 MySQL 8.4 与 Redis 7.4。

---

## 快速开始

### 1. 不装 Docker，10 秒运行离线仿真（需要 Go 1.26+）

```bash
git clone https://github.com/KamiNeko-pre/GoRelay.git
cd GoRelay
go run ./cmd/bench-mcp -mode sim
```

命令会在内存中跑完一条核心链路（接口识别自动升级 `http_api` → 第 2 页断点续跑 → `output_schema` 字段裁剪 → 伪 `200 OK` 拦截页回滚），实际输出如下：

```json
{
  "mode": "sim",
  "cold_build_round_trips": 2,
  "warm_reuse_round_trips": 1,
  "cache_hit_round_trips": 1,
  "baseline_raw_bytes": 207232,
  "gorelay_projected_bytes": 560,
  "payload_reduction_pct": 99.72977146386658,
  "drift_blocked_overwrite": true,
  "checkpoint_resumed_page_2": true,
  "http_api_promoted": true,
  "duration_ms": 17
}
```

### 2. Docker Compose 完整启动

会编译 Go 镜像并拉起 6 个容器（`mysql`、`redis`、`lua-runner`、`app`、`publisher`、`worker`），首次构建约 1–3 分钟。`.env.example` 已提供本地开发默认配置，可直接运行（公网或团队环境请务必修改密码与令牌）：

```bash
cp .env.example .env
docker compose up -d --build --wait
curl -fsS http://127.0.0.1:8080/healthz
```

启动后服务监听 `http://127.0.0.1:8080`：
- MCP 端点：`http://127.0.0.1:8080/mcp`
- 只读管理台：`http://127.0.0.1:8080/`（查看连接器、复用统计与漂移事件）
- 原文核查页：`http://127.0.0.1:8080/evidence`（按 SHA-256 哈希回查归档快照）

### 3. 接入 Claude Code / Cursor / Codex

在 MCP 客户端中加入以下配置（若客户端不支持环境变量展开，直接将 Token 写为 `.env` 中的 `local-dev-admin-token`；其他客户端模板见 [`configs/mcp/`](configs/mcp/)）：

```json
{
  "mcpServers": {
    "gorelay": {
      "type": "http",
      "url": "http://127.0.0.1:8080/mcp",
      "headers": {
        "Authorization": "Bearer local-dev-admin-token"
      }
    }
  }
}
```

也可直接用内置 CLI 验证握手与工具契约：

```bash
GORELAY_ADMIN_TOKEN=local-dev-admin-token go run ./cmd/mcp-check -url http://127.0.0.1:8080/mcp
```

---

## 架构与核心机制

<picture>
  <source media="(max-width: 640px)" srcset=".github/assets/architecture-mobile.svg">
  <img src=".github/assets/architecture.svg" alt="GoRelay 进程与数据流拓扑">
</picture>

- **固定 6 个 MCP 工具**：连接器持久化在 MySQL 中按域名或关键词检索，不向宿主动态注册新工具。握手指令控制在 `<2 KiB` 内并附带活跃连接器 `kind`、`params=[...]` 参数与字段类型；支持 `kind="discovery"` 参数化垂直发现（通过 `job_record_hits` 与 `active_dedup_key` 精确隔离多参数查询结果及历史版本，兼容合法 `0` 行空结果），单次查询支持最多 4 个服务端视图（过滤、排序、分组、URL 提取），大结果集直接走 JSON / CSV / Markdown 多格式导出接口。
- **进程级沙箱与统一出网**：探测支持牛客 `window.__INITIAL_STATE__` 等 SSR 内嵌状态自动识别；标准 JSON 接口走声明式 `http_api`（内置 `page` / `offset` / `cursor` 分页）；复杂页面解析在独立 `lua-runner -child` 子进程运行（只读根文件系统、`cap_drop: ALL`、无宿主机密钥、超时或取消强杀进程树）。沙箱不直连外网，所有请求经父进程 `SafeClient` 代理，统一执行内网/回环阻断、`robots.txt`、单域名令牌桶限速、429 熔断、`5 MiB` 体积上限与按域名白名单注入 `AuthProfile` 凭据（本地回放路由受显式 `GORELAY_ALLOW_REPLAY=1` 与回环地址门禁约束）。
- **静默漂移拦截与版本回滚**：数据落库前校验必填字段、行数基线和伪 `200` 拦截页，异常时回滚本次数据事务保留旧记录，并独立记录 `DriftEvent`；历史版本不可变留存，支持通过 `rollback_to` 切回。入库前同时剥离 `<script>` 与不可见控制字符。
- **跨副本防击穿、Outbox 断点续跑与同步 Gzip 溯源**：多页任务与异步刷新走 `MySQL Outbox → Redis Streams → Worker`；并发刷新通过进程内 `dedupFlights` 合并叠加 MySQL 可空唯一键 `UNIQUE(inflight_dedup_key)` 实现跨副本并发收敛（终态原子置 `NULL` 释放）。Worker 崩溃后由 `XAUTOCLAIM` 接管，配合心跳租约与 `run_token` CAS 校验阻止旧节点回写，并从已落盘 `checkpoint` 续跑。多响应批次按 `_evidence_url` / `_snapshot_idx` 逐行精确绑定（未匹配显式标记 `unmatched`），原始响应在事务提交前同步有界并发写入 Gzip（SHA-256 校验），内置纯 Go BM25 倒排索引检索（支持 `GORELAY_MAX_EVIDENCE_BLOBS` 配置与 MySQL 覆盖索引 `idx_snapshot_source_cover` 消除版本戳回表）。入口 `trace_id`（支持 W3C `traceparent` / `X-Trace-Id`）贯通连接器任务、`TaskEvent` 与 `lua-runner` 请求头。

GoRelay 不内置聊天模型（不在工具内部嵌套 Agent 循环），完整模块边界与表结构见 [`docs/architecture-v2.md`](docs/architecture-v2.md)。

---

## 实测与评测

### 1. 公开可复现系统基准（干净检出即可重跑，15/15 回归项全通过）

基于 MySQL 8.4 + Redis 7.4 及真实录制垂直站点/开源接口回放集（`etcd` 4 页 `665,942 B`、Ashby `535,946 B`、Palantir Lever `258,679 B`、Cloudflare Greenhouse `215,827 B`、牛客 SSR `198,163 B`、HN Algolia、GitHub Search 及 5,000 份基于真实录制段落重组的快照语料，零 `strings.Repeat`）：

> `suite` 运行前需提供 MySQL 与 Redis 地址：`MYSQL_INTEGRATION_DSN="root:@tcp(127.0.0.1:3306)/gorelay?charset=utf8mb4&parseTime=True&loc=Local" REDIS_ADDR="127.0.0.1:6379" go run ./cmd/bench-mcp -mode suite`

| 验证维度 | 基准 / 对照条件 | GoRelay 实测结果（同一轮最终 run） | 复现入口 |
| :--- | :--- | :--- | :--- |
| **多视图下推与热读** | `etcd` 4 页原始 JSON (`665,942 B`)；直读 `c=16` (`P95=28.21 ms / 361.2 QPS`) | 4 视图下推 **`1,817 B`（-99.73%）**，跨会话 `0` 上游；`c=16` 热读 **`P95=6.72 ms / 3,409.6 QPS`** | `cmd/bench-mcp -mode suite` |
| **200 并发 Singleflight（单副本 + 双副本）** | `MaxOpenConns=64` 下 200 并发 `force_refresh`（含 2 独立 `Service` 各 100 并发） | 单副本 `dedupFlights`：**`1` DB 任务 / `1` 上游（`0` 错、`530 ms`）**<br>双副本 `UNIQUE(inflight_dedup_key)`：**`1` DB 任务 / `1` 上游（`199/200` 合并、-99.5%、`0` 错、`444 ms`）**，终态置 `NULL` 后续刷新正常 | `cmd/bench-mcp -mode suite` |
| **Outbox 框架排空 vs 真实端到端入库** | 2,000 `TaskEvent` 同步落库 (`22,974 ms`)；<br>区分 `15ms` 模拟 I/O 框架排空与真实入库 | 40ms 合批 **`190 ms`（`120.92×`、实测落库 `2,000/2,000`）**；<br>纯框架排空（2,000 积压 / 16 Workers / 15ms 模拟 I/O）：**`8,640 ms`（`231.48 tasks/s`、`PEL=0`）**；<br>**真实端到端入库**（16 源 × 10 批 = 160 任务 / 1,600 行，真实 HTTP + JSON + MySQL 事务 + 同步 `.gz`）：**`2,792 ms`（`57.31 tasks/s`、`573.07 rows/s`、`160/160` `.gz` SHA-256 校验通过、`PEL=0`）** | `cmd/bench-mcp -mode suite` |
| **5,000 快照 BM25 + MySQL 覆盖索引 + `pprof`** | 全扫重建 (`P95=2,143.36 ms`)；<br>`pprof`：`2,174.83 ms`, `1,040.7 MB`, `456 万 allocs`；<br>旧索引版本戳回表 `P95=25.30 ms` | 10 组多词查询与全扫线性 BM25 **100% Top-5 排名等价**；<br>覆盖索引 `idx_snapshot_source_cover`（`EXPLAIN Extra="Using index"`）将版本戳 SQL 由 `25.30 ms →` **`4.97 ms`（-80.4%）**，端到端热查 **`P95=8.55 ms`（-99.60%）**；<br>`pprof` 缓存检索 **`1.43 ms/op`, `459.9 KB/op`（-99.96%）, `113 allocs`**（生产通过 `GORELAY_MAX_EVIDENCE_BLOBS` 配置） | `go test -bench=BM25.*5000 -benchmem ./internal/pipeline` |
| **6 容器 Compose 双故障与活体僵尸 CAS** | 真实 6 容器（无 `InlineExec`，`4s` 心跳租约 / `45s` 执行超时） | 提交前 `SIGKILL` 恢复 `40/40` 唯一行、`PEL=0`、`4/4` `.gz` SHA-256 一致；<br>提交后 `docker pause` 由 `worker-2` 在 **`4.22s`** 接管（第 1–2 页 `0` 重抓），超时前唤醒活体 `worker-1` 实测触发 **`task transition conflict`** 拒写 | `python scripts/verify_compose_fault.py` |
| **远端 `-child` 探针与公平消融契约** | `cmd/eval-mcp` 拉起独立 `lua-runner -serve` | 2 页 Lua 均经远端 `-child` 共享 `/_replay` 计数；验证 `/mcp-ablation` 剥离 `query`/`queries` Schema 且返回真实 `mode="page"` + `next_cursor` 分页 | `go test -v ./cmd/eval-mcp` |

### 2. 本地实测专项（公网抽验与 11 项多板块原生 MCP 公平自消融）

- **公网抽验（`2026-11-24T17:52Z`）**：牛客实习中心 `window.__INITIAL_STATE__` (`371,867 B`, 20 岗)、Cloudflare Greenhouse (`508` 岗)、Palantir Lever (`20`)、Ashby (`78`)、HN Algolia、GitHub Search 均实时 HTTP `200` 验证。
- **11 项多板块原生 MCP 公平自消融（本地实测，单模型 `N=1`，公开题面与评分脚本见 [`scripts/mcp_eval_tasks.json`](scripts/mcp_eval_tasks.json) / [`scripts/score_mcp_eval.py`](scripts/score_mcp_eval.py)）**：
  - **公平约束**：对照组 `/mcp-ablation` 同步关闭「动态目录提示 + 服务端查询下推」，**从工具 Schema 与描述中彻底剥离 `query`/`queries`（不误导模型）并保留完整 `mode="page"` + `next_cursor` 结构化翻页**；冷启动 S1 与热复用 S2 各自运行在独立隔离数据库（S2 起点逐字节一致），覆盖 `etcd (666 KB)`、`Ashby (536 KB)`、`Palantir Lever (259 KB)`、`Cloudflare Greenhouse (216 KB)` 4 份真实大载荷垂直源及牛客 SSR、参数化发现历史 CSV 隔离、合法 0 行、2 页远端 Lua、`AuthProfile`/SSRF/漂移防线；4 组只读子代理全量经 `transcript_full.jsonl` 审计为 **`0` 仓库文件偷看**。
  - **合并优化实测结果（双方均 `11/11` 全对）**：规划轮次 **`21 → 12（-42.86%）`**、MCP 调用 **`45 → 22（-51.11%）`**、MCP 返回荷载 **`285,337 B → 24,739 B（-91.33%）`**（请求+返回 `295,170 B → 36,378 B`，`-87.68%`）、宿主模型账单增量 Token **`243,531 → 129,613（-46.78%）`**（Cache Read `888,486 → 249,968`，`-71.87%`）、共享上游 HTTP `16 → 13`（S2 对 `etcd` 与 `ashby` 均 `0` 回源）。
  - *分会话明细*：Full S1 `6 轮 / 12 MCP / 10,548 B 响应 / 69,614 增量 Token`，Full S2 `6 轮 / 10 MCP / 14,191 B 响应 / 59,999 增量 Token`；Ablation S1 `9 轮 / 16 MCP / 54,386 B 响应 / 86,163 增量 Token`，Ablation S2 `12 轮 / 29 MCP / 230,951 B 响应 / 157,368 增量 Token`。

---

## MCP 工具

| 工具名 | 性质 | 职责 |
| :--- | :---: | :--- |
| `gorelay_list_sources` | 只读 | 按域名、URL 或关键词查询已发布连接器与缓存新鲜度 |
| `gorelay_probe_source` | 只读 | 过 `SafeClient` 预检，识别 JSON API、内嵌 JSON、Sidecar XHR 或 DOM 选择器样本 |
| `gorelay_deploy_and_run` | 写入 | 试跑校验 `api_spec` 或 Lua 脚本，通过后发布不可变版本并保存首页数据，支持 `rollback_to` |
| `gorelay_run_connector` | 写入 | 复用连接器（默认 1 小时缓存命中 0 外网请求），支持多视图 `queries` 与隔离只读 `target_url` |
| `gorelay_get_job_data` | 写入 | 查询长任务状态、分页/多视图读数，或传 `cancel=true` 强杀沙箱进程 |
| `gorelay_search_evidence` | 只读 | 限定 `source_ids` 用纯 Go BM25 检索归档原文，或按 `snapshot_ref` 分页阅读快照 |

<details>
<summary><strong>HTTP 管理、多格式导出接口与目录结构</strong></summary>

#### HTTP 接口（Bearer Token 鉴权）

| 路径 | 用途 |
| :--- | :--- |
| `POST/GET /mcp` | GoRelay v2 Streamable HTTP MCP 入口 |
| `GET /api/v1/connectors` | 连接器列表与缓存状态 |
| `GET /api/v1/metrics/summary` | 命中类型、延迟、入库量与漂移汇总 |
| `GET /api/v1/traces` | MCP 最近工具调用统计与耗时/错误码摘要 |
| `GET /api/v1/traces/:trace_id` | 按 `trace_id` 聚合同步入口、Outbox 排队耗时与 Worker 事件 |
| `GET /api/v1/drift-events` | 漂移拦截事件与诊断样本 |
| `GET /api/v1/jobs/:id` | 单次任务状态与生命周期事件 |
| `GET /api/v1/sources/:id/export` | 导出数据源全量记录（`?format=csv\|json\|md`） |
| `GET /api/v1/jobs/:id/export` | 导出单次作业精准命中版本记录（`?format=csv\|json\|md`，`job_record_hits` 隔离） |
| `GET /api/v1/evidence` | BM25 证据检索与 SHA-256 快照读取 |

#### 代码目录

| 目录 | 说明 |
| :--- | :--- |
| [`internal/mcpserver`](internal/mcpserver) | 固定 6 工具 MCP Server、JSON Schema 枚举、动态目录、自消融开关与结构化错误 |
| [`internal/probe`](internal/probe) | 目标探测、SSR 内嵌状态（`window.__INITIAL_STATE__`）提取与 60s 短缓存 |
| [`internal/connector`](internal/connector) | 连接器版本库、`http_api` 分页、200 并发 `dedupFlights` Singleflight 与 CheckpointHub |
| [`internal/fetchgov`](internal/fetchgov) · [`cmd/lua-runner`](cmd/lua-runner) | 共享 `SafeClient` 出网代理（SSRF/`AuthProfile`）与 `-child` 独立进程沙箱 |
| [`internal/pipeline`](internal/pipeline) | 漂移门禁、文本净化、多视图下推、`job_record_hits` 隔离、同步 Gzip 与 BM25 倒排溯源 |
| [`internal/worker`](internal/worker) · [`internal/repository`](internal/repository) | Outbox 批投递、Redis Streams 消费组、租约续期、`XAUTOCLAIM` 与 CAS 提交 |
| [`cmd`](cmd) · [`internal/evalfixtures`](internal/evalfixtures) · [`configs/mcp`](configs/mcp) | 进程入口、压测/共享回放自消融 CLI、垂直源回放语料与 MCP 客户端模板 |

</details>

---

<p align="center">GoRelay · <a href="LICENSE">MIT License</a></p>
