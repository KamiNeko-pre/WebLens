<p align="center">
  <picture>
    <source media="(max-width: 640px)" srcset=".github/assets/readme-hero-mobile.svg">
    <img src=".github/assets/readme-hero.svg" alt="WebLens — 基于 MCP 的 AI Agent 受控网页采集与证据下推服务" width="1200">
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

**WebLens**（原名 GoRelay）是一个基于 MCP 的可自托管 AI Agent 受控网页采集与证据下推服务。给它一个陌生 URL，可以直接读取正文和核查原始证据；遇到需要反复采集的来源，可以把已经验证的提取规则发布为版本化连接器。

可以从抓取、搜索或站内链接发现开始，再用探测和试跑确定字段。连接器跨会话保留提取规则、分页和校验逻辑。后续可按参数刷新、筛选缓存结果、导出 CSV，并凭采集记录回查原文。WebLens 以 Go、独立进程 Lua 沙箱、MySQL 8.4 和 Redis Streams 实现，支持 Claude Code、Cursor、Codex 等 MCP 客户端，并已作为外部比价取证服务接入 [**ShopMind**](https://github.com/KamiNeko-pre/ShopMind) 电商交易 Agent 系统。

> **兼容性说明**：为保持现有 MCP 客户端与部署配置向后兼容，代码中的 MCP 工具名（`gorelay_*`）、环境变量前缀（`GORELAY_*`）与二进制命令沿用历史前缀，无需修改既有集成配置。

## 适用边界

- 即时抓取适合阅读单页、定位关键段落或提供可复查的来源。域名探测从入口页找候选链接。
- 版本化连接器适合持续维护结构化数据或按相同规则采集多页。JSON 接口可用声明式配置，复杂网页可用 Lua。
- 自托管部署依赖 MySQL 8.4 与 Redis 7.4。抓取默认遵守 `robots.txt`，验证码和访问限制会返回错误状态。

---

## 快速开始

### 1. 不装 Docker，10 秒运行离线仿真（需要 Go 1.26+）

```bash
git clone https://github.com/KamiNeko-pre/WebLens.git
cd WebLens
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

默认运行 3 个容器（`mysql`、`redis`、`app`）。`app` 以 `--role=all` 启动，提供 MCP，处理 Outbox、队列与证据索引，并用自己的二进制启动受限 Lua 子进程。`.env.example` 提供本地配置：

```bash
cp .env.example .env
docker compose up -d --build --wait
curl -fsS http://127.0.0.1:8080/healthz
```

应用与 Worker 分开部署时，在 `.env` 中设置 `GORELAY_ROLE=app`，再运行 `docker compose --profile split up -d --build --wait`。该配置以相同镜像启动 `--role=worker` 并共享快照卷。历史六容器验证仍使用 `docker-compose.legacy.yml`。

启动后服务监听 `http://127.0.0.1:8080`：
- MCP v3 端点：`http://127.0.0.1:8080/mcp/v3`。原 `/mcp` 兼容旧客户端。
- 只读管理台：`http://127.0.0.1:8080/`（查看连接器、复用统计与漂移事件）
- 原文核查页：`http://127.0.0.1:8080/evidence`（按 SHA-256 哈希回查归档快照）

### 3. 接入 Claude Code / Cursor / Codex

在 MCP 客户端中加入以下配置（若客户端不支持环境变量展开，直接将 Token 写为 `.env` 中的 `local-dev-admin-token`；其他客户端模板见 [`configs/mcp/`](configs/mcp/)）：

```json
{
  "mcpServers": {
    "weblens": {
      "type": "http",
      "url": "http://127.0.0.1:8080/mcp/v3",
      "headers": {
        "Authorization": "Bearer local-dev-admin-token"
      }
    }
  }
}
```

也可直接用内置 CLI 验证握手与工具契约：

```bash
GORELAY_ADMIN_TOKEN=local-dev-admin-token go run ./cmd/mcp-check -url http://127.0.0.1:8080/mcp/v3
```

---

## 架构与核心机制

<picture>
  <source media="(max-width: 640px)" srcset=".github/assets/architecture-mobile.svg">
  <img src=".github/assets/architecture.svg" alt="WebLens 进程与数据流拓扑">
</picture>

- **连接器 MCP 工具**：连接器持久化在 MySQL 中按域名或关键词检索，不为各连接器动态注册工具。握手指令控制在 `<2 KiB` 内并附带活跃连接器 `kind`、`params=[...]` 参数与字段类型；支持 `kind="discovery"` 参数化垂直发现（通过 `job_record_hits` 与 `active_dedup_key` 精确隔离多参数查询结果及历史版本，兼容合法 `0` 行空结果），单次查询支持最多 4 个服务端视图（过滤、排序、分组、URL 提取），大结果集直接走 JSON / CSV / Markdown 多格式导出接口。
- **进程级沙箱与统一出网**：探测识别 `window.__INITIAL_STATE__` 等 SSR 内嵌状态，标准 JSON 接口走声明式 `http_api`，补充分页逻辑可用 `gorelay -child` 执行 Lua。Compose 使用只读根文件系统、能力降权、进程数限制与进程组终止机制。Lua 子进程通过管道向宿主 `SafeClient` 请求网络访问和 checkpoint，统一执行 `robots.txt`、限速、响应大小限制与 `AuthProfile` 域名约束。
- **静默漂移拦截与版本回滚**：数据落库前校验必填字段、行数基线和伪 `200` 拦截页，异常时回滚本次数据事务保留旧记录，并独立记录 `DriftEvent`；历史版本不可变留存，支持通过 `rollback_to` 切回。入库前同时剥离 `<script>` 与不可见控制字符。
- **跨副本防击穿、Outbox 断点续跑与同步 Gzip 溯源**：多页任务与异步刷新走 `MySQL Outbox → Redis Streams → Worker`；并发刷新通过进程内 `dedupFlights` 叠加 MySQL 可空唯一键 `UNIQUE(inflight_dedup_key)` 合并，在绑定单连接事务内以 `GET_LOCK` 串行建单直至 `COMMIT` 后再 `RELEASE_LOCK`，消除高并发终态置 `NULL` 释放时的 InnoDB `1213` 死锁。Worker 提交 MySQL 租约后确认 Redis 唤醒。恢复循环扫描超时未认领的已发布任务和租约过期的执行中任务，在一个事务中使旧令牌失效、递增 `dispatch_attempt` 并写入下一次派发。新 Worker 从已提交的 `checkpoint` 继续。多响应批次按 `_evidence_url` / `_snapshot_idx` 逐行精确绑定（未匹配显式标记 `unmatched`），原始响应在事务提交前同步有界并发写入 Gzip（SHA-256 校验），基于 MySQL `FULLTEXT ngram` + 复合覆盖索引 `idx_snapshot_source_cover` 实现跨副本一致的多切片原文检索（并保留进程内 BM25 倒排组件）。入口 `trace_id`（支持 W3C `traceparent` / `X-Trace-Id`）贯通连接器任务、`TaskEvent` 与独立进程运行器。

WebLens 不内置聊天模型（不在工具内部嵌套 Agent 循环），完整模块边界与表结构见 [`docs/architecture-v2.md`](docs/architecture-v2.md)。

---

## 实测与评测

### 1. v3 生产量级与故障演练基准（MySQL 8.4 `256 MiB` Buffer Pool + Redis 7.4，Commit `e05a6ac` 全量实测）

> 复现入口：`MYSQL_INTEGRATION_DSN="root:@tcp(127.0.0.1:3306)/gorelay?charset=utf8mb4&parseTime=True&loc=UTC" REDIS_ADDR="127.0.0.1:6379" go run ./cmd/bench-mcp -mode v3-rigor`  
> 完整测试报告、环境信息与 `EXPLAIN ANALYZE` 摘要见 [`docs/verification/benchmark_report.md`](docs/verification/benchmark_report.md)。

| 评测维度 | 基准 / 公平对照条件 | WebLens v3 实测结果（`e05a6ac`） | 源码对照入口 |
| :--- | :--- | :--- | :--- |
| **安全隔离与双域名故障熔断 `E-Sec`** | 22 类安全/资源向量；双域 15s 三阶段压测（2s 正常 + 8s 故障域 `429+350ms` 慢故障 + 5s 自愈，共享 8 槽池）；50 并发 `-child` 进程（`cap=4`） | **`22/22` 向量全拦截**（含 IPv4-mapped/NAT64/6to4/Teredo、元数据、Render 前置拦截、`>5 MiB` 流式截断、`Lua` 上下文超时与 `-child` 零环境变量隔离）；<br>健康域 B P95 由 `365.78 ms` → **`32.60 ms`（`-91.1%`，`11.22×`）**、完成量 **`175 → 3,421`（`19.55×`）**、故障域穿透 `179 → 24`、恢复后 `387/387` 自愈；<br>50 并发 `-child`：`50/50` 成功、`0` 凭据环境变量泄露、P50 `211.31 ms` / P95 `370.75 ms` | `cmd/bench-mcp -mode v3-rigor` |
| **双副本热点倾斜消融与 `1213` 死锁根治 `E-Hot`** | 2 独立副本 + 真实 MySQL + 20 源二八倾斜稳态压测（A 无去重 vs B 仅进程内 Singleflight vs C 两级全开）；另行 `100` 轮 × `8` 并发直压同一热键（`800` 次冲突） | A **`28.29 QPS` / P95 `1,225.06 ms` / 回源占比 `100%`** → B **`85.18 QPS` / P95 `684.33 ms` / `33.11%`** → C **`155.37 QPS`（`5.49×` vs A、`1.82×` vs B）/ P95 `349.76 ms` / `21.90%`（vs B 再降 `33.86%`，总降 `78.10%`）/ `0` 报错**；<br>`100` 轮 × `8` 并发单热键直压：**`0` 次 InnoDB `1213` 死锁、`0` 未捕获错、精准建单 `100`** | `cmd/bench-mcp -mode v3-rigor` |
| **2 万任务扩展与 10 轮混沌故障 `E-Chaos`** | Outbox → Redis Streams → Worker 全链路（`10ms` 模拟 I/O）；5 轮 Redis 未认领丢消息 + 5 轮多页冻结唤醒僵尸写库 | `1 → 4 → 8 → 16` Workers 吞吐 **`20.88 → 77.00 → 133.92 → 237.97 tasks/s`（`11.40×`）**；**`20,000`** 积压 **`88.20 s`** 排空（`226.76 tasks/s`，Outbox 待发与 `PEL` 均归 `0`）；<br>10 轮故障 **`10/10（100%）`** 自动恢复、故障恢复后已提交分页 **`0`** 次重复采集、僵尸过期 CAS 写入 **`10/10`** 拦截、Gzip SHA-256 **`20/20`** 一致 | `cmd/bench-mcp -mode v3-rigor` |
| **50 万行超大表覆盖索引与 `ngram` 全文检索 `E-SQL`** | `snapshot_blobs` **`500,001` 行（`956.28 MiB` > `256 MiB` InnoDB Buffer Pool）** 16 并发压测；5,000 双语切片 `ngram` 检索基准 | 旧二级索引物理页读 **`207,019`** / P95 **`2,374.72 ms`** / **`9.00 QPS`** → 复合覆盖索引 `idx_snapshot_source_cover`（`EXPLAIN Extra="Using index"`）物理页读 **`2,644`（`-98.72%`）** / P95 **`26.84 ms`（`-98.87%`）** / **`968.35 QPS`（`107.59×`）**；<br>5,000 双语切片 `FULLTEXT ngram` 16 并发检索 P50 `70.16 ms` / P95 `107.98 ms` / `221.37 QPS` | `cmd/bench-mcp -mode v3-rigor` |

### 实测验证报告索引（`docs/verification/`）

| 报告文件 | 验证范围与边界 | 核心结果摘要 |
| :--- | :--- | :--- |
| [`docs/verification/benchmark_report.md`](docs/verification/benchmark_report.md) | `e05a6ac` 全量 `go vet` / `go test` 与 `v3-rigor` 四维隔离基准 | 24/24 测试包通过；健康域 P95 `365.8ms → 32.6ms`；两级去重 `5.49×` QPS；50 万行覆盖索引 P95 `2.37s → 26.8ms` |
| [`docs/verification/drift_integration_report.md`](docs/verification/drift_integration_report.md) | `e05a6ac` Docker Compose 受控故障注入集成测试（非公网线上观测） | HTTP 200 字段改名、伪 200 WAF 页、DOM 改版归零 3/3 阻断覆写并保留原 MySQL 记录、持久化 `DriftEvent`；`v1 → v2 → rollback_to=1` 正常回滚 |
| [`docs/verification/real_workflow_report.md`](docs/verification/real_workflow_report.md) | 原生 MCP 客户端 4 类未指定规则端到端任务（`d7f5756`）及 `e05a6ac` 回归 | 覆盖 18+ 异构公开数据源、沉淀 9 个连接器、214 次 MCP 调用、28/28 后台作业完成、0 条 Worker 异常日志 |
| [`docs/verification/evidence_verification_report.md`](docs/verification/evidence_verification_report.md) | `e05a6ac` 40 条双语 5 类标注样本机制核验评测 | 直接核验与“MySQL `ngram` 召回 → 逐字核验”两阶段均为 `TP=8, FP=0, TN=32, FN=0`（受控机制验证） |

### 2. 陌生智能体 9 项跨站端到端公平对照（`/mcp/v3` vs `/mcp/v3-raw`，`N=1` 本地隔离回放）

- **公平约束**：对照组 `/mcp/v3-raw` 仅开放纯抓取工具（`gorelay_fetch` + `gorelay_evidence`），与 `/mcp/v3`（6 核心工具）**共享同一个 `cmd/eval-mcp` 隔离 MySQL 实例与 1 小时 URL 快照缓存**，单次分片最高支持 64 KiB 读取与多轮分页；冷启动 Session 1（T1–T5：漏洞公告防注入核验、Ashby `529 KB` 榜单、etcd 4 页 `666 KB` Releases、HN Algolia 有/无命中、SSRF 元数据拦截）与跨会话 Session 2（T6–T9：无记忆接手复查 Ashby/etcd 及新增 Palantir Lever `257 KB`、Cloudflare Greenhouse `214 KB`）全部**经 `transcript_full.jsonl` 审计为 `0` 仓库文件偷看且全部使用纯 MCP 工具完成**。
- **对比结果（双方均完成 **`9/9` 满分准确率**）**：

| 指标（S1 冷启动 + S2 跨会话合计） | `/mcp/v3-raw`（纯网页抓取基线） | `/mcp/v3`（WebLens v3 连接器+下推） | 实测变化 |
| :--- | :---: | :---: | :---: |
| **任务通过率** | `9/9`（S1 `5/5`，S2 `4/4`） | `9/9`（S1 `5/5`，S2 `4/4`） | 同等准确 |
| **宿主智能体规划轮次** | `45` 轮（S1 `15` + S2 `30`） | `25` 轮（S1 `12` + S2 `13`） | **`-44.44%`** |
| **MCP 工具调用总次数** | `247` 次（S1 `112` + S2 `135`） | `52` 次（S1 `30` + S2 `22`） | **`-78.95%`** |
| **服务端累计返回载荷** | `477,436 B` | `210,678 B` | **`-55.87%`** |
| **非缓存 Token（输入 + 输出）** | `371,756` | `180,039` | **`-51.57%`** |
| **含缓存读取总 Token** | `3,136,400` | `998,244` | **`-68.17%`** |
| **跨会话复用已有数据源上游回源** | 必须逐分片重读 536 KB / 666 KB 原文 | S2 `ashby_jobs` / `etcd_releases` 命中结构化库 | **`0` 上游回源** |

<details>
<summary><strong>历史 v2 专项基准与 11 项 `/mcp` vs `/mcp-ablation` 消融记录</strong></summary>

> 原 v2 基准入口：`MYSQL_INTEGRATION_DSN="root:@tcp(127.0.0.1:3306)/gorelay?charset=utf8mb4&parseTime=True&loc=UTC" REDIS_ADDR="127.0.0.1:6379" go run ./cmd/bench-mcp -mode suite`

- **11 项 `/mcp` vs `/mcp-ablation`（v2 6 工具完整态 vs 剥离动态目录提示与 `query` 下推）**：双方同为 `11/11` 通过且 `0` 仓库偷看，规划轮次 `21 → 12（-42.86%）`、MCP 调用 `45 → 22（-51.11%）`、返回载荷 `285,337 B → 24,739 B（-91.33%）`、非缓存 Token `243,531 → 129,613（-46.78%）`。
- **v2 `suite` 与 6 容器故障演练**：`etcd` 4 视图下推 `-99.73%`；16 并发 `etcd` 热读 `P95=6.72 ms / 3,409.6 QPS`；Outbox 40ms 合批 `190 ms`；端到端真实入库 `57.31 tasks/s`（`160/160` Gzip SHA-256 校验通过）；`worker-2` `4.22s` 接管及 `docker pause` 后唤醒拦截 `task transition conflict`。

</details>

---

## MCP 工具（`/mcp/v3` 默认 6 核心 + 1 门控）

| 工具名 | 性质 | 职责 |
| :--- | :---: | :--- |
| `gorelay_fetch` | 写入 | 1 步读取 HTTP(S) URL，返回聚焦正文与 `capture_ref`；可选 `auth_profile`，缓存默认有效 1 小时 |
| `gorelay_evidence` | 只读 | 按 `capture_ref` / `content_sha256` 核验原始响应，或按查询从 MySQL 全文索引召回候选并在原文核验 |
| `gorelay_probe` | 只读 | 只读探测公开 URL，返回 10 分钟有效的 `probe_ref`、字段样本、内嵌 JSON 与建议执行器 |
| `gorelay_deploy` | 写入 | 默认 `dry_run=true` 试跑校验；确认后传 `dry_run=false` 发布并晋升已验证的首页数据，多页从 checkpoint 续跑，支持 `rollback_to` |
| `gorelay_status` | 只读 | 查看连接器和可用 `auth_profile` 元数据，或按 `job_id` 短长轮询等待终态 |
| `gorelay_run_source` | 写入或读取 | 按 `source_id` 运行连接器（默认 1 小时热缓存 0 回源），或按 `job_id` 领取筛选、分组、分页结果和可下载 CSV |
| `gorelay_search` *(门控)* | 写入 | 配置 `GORELAY_BRAVE_SEARCH_API_KEY` 后注册；支持 `site` 限定与 `fetch_top<=5` 匿名抓取（共享 64 KiB 预算） |

<details>
<summary>兼容旧客户端的 <code>/mcp</code> v2 工具列表</summary>

| 工具名 | 性质 | 职责 |
| :--- | :---: | :--- |
| `gorelay_list_sources` | 只读 | 按域名、URL 或关键词查询已发布连接器与缓存新鲜度 |
| `gorelay_probe_source` | 只读 | 过 `SafeClient` 预检，识别 JSON API、内嵌 JSON、Sidecar XHR 或 DOM 选择器样本 |
| `gorelay_deploy_and_run` | 写入 | 试跑校验 `api_spec` 或 Lua 脚本，通过后发布不可变版本并保存首页数据，支持 `rollback_to` |
| `gorelay_run_connector` | 写入 | 复用连接器（默认 1 小时缓存命中 0 外网请求），支持多视图 `queries` 与隔离只读 `target_url` |
| `gorelay_get_job_data` | 写入 | 查询长任务状态、分页/多视图读数，或传 `cancel=true` 强杀沙箱进程 |
| `gorelay_search_evidence` | 只读 | 限定 `source_ids` 用纯 Go BM25 检索归档原文，或按 `snapshot_ref` 分页阅读快照 |

</details>

调用 `gorelay_fetch({"url":"https://example.com/","max_bytes":4096})` 后，可用响应中的 `capture_ref` 和 `next_offset` 续读同一次抓取。用 `gorelay_evidence({"capture_refs":["<capture_ref>"],"query":"Example Domain"})` 核验原文时，查询默认为字面量。新 HTTP 捕获归档并校验字符转码前的响应字节。证据片段按 UTF-8 返回，转码后的偏移附 `byte_offset_encoding`。只给 `query` 时，查询 Worker 已索引的 Markdown 切片，再核验归档响应。

只知道域名时，可以调用 `gorelay_probe({"url":"www.iana.org","link_query":"domains"})` 获取入口页上匹配的同站链接。探测直接 JSON 接口后，可带 `probe_ref` 和所需 `output_schema` 调用 `gorelay_deploy`。无分页提示时 WebLens 从已抓到的样本生成 API 草案。发现分页提示时，请提供明确的分页规则。试跑默认返回样例，确认后再以 `dry_run=false` 发布。

归档默认写本地快照卷。跨主机部署时，将 App 和 Worker 的 `GORELAY_MINIO_ENDPOINT`、`GORELAY_MINIO_BUCKET`、`GORELAY_MINIO_ACCESS_KEY`、`GORELAY_MINIO_SECRET_KEY` 指向同一个已有私有桶。切换时保留本地卷以兼容旧捕获，或按原对象键把旧文件复制到桶中。Worker 每小时回收超过 30 天且无记录、作业或缓存引用的捕获，零引用对象再保留 24 小时。桶内的 `blobs/` 前缀由 WebLens 管理。

复跑共享归档验收时，设置 `MYSQL_INTEGRATION_DSN`，并用 `GORELAY_TEST_MINIO_ENDPOINT`、`GORELAY_TEST_MINIO_BUCKET`、`GORELAY_TEST_MINIO_ACCESS_KEY`、`GORELAY_TEST_MINIO_SECRET_KEY` 指向独立测试桶。运行 `go test -v ./internal/pipeline -run '^TestCaptureGCReclaimsOnlyUnpinnedObjectsDB$' -count=1`。用例以两个 MinIO 客户端核对写后立即可读、宽限期内保留、零引用回收和作业引用保留。

设置 `GORELAY_BRAVE_SEARCH_API_KEY` 后，MCP 握手会显示搜索已启用，并提供 `gorelay_search`。用 `site` 限定结果域名，用 `fetch_top` 匿名抓取前 0–5 条结果。结构化 `data` 的 JSON 编码总量上限为 64 KiB，优先保留排名靠前的结果元数据。成功归档的结果附 `capture_ref`，可用 `gorelay_evidence` 核验完整归档。

需要限制调用方时，设置 `GORELAY_CALLER_TOKENS_JSON` 为 `{"<bearer-token>":{"caller_id":"team-a","allowed_profiles":["","corp_jira"]}}`。空字符串表示匿名权限。作业按创建时的连接器版本授权，来源整库读取需覆盖该来源的历史版本权限。旧版快照证据、全局指标和追踪由管理员读取。REST 越权返回 HTTP 403，MCP 工具返回 `FORBIDDEN` 与 `status_code: 403`。

需要渲染公开 SPA 时，执行 `docker compose -f docker-compose.yml -f docker-compose.browser.yml up -d --build`。浏览器通过共享 Unix socket 接收任务，只连接隔离网络，通过独立出口代理访问公开的 HTTP/80 和 HTTPS/443。默认 `use_browser="auto"` 在识别到 SPA 外壳时尝试渲染，`"always"` 显式渲染，`"never"` 走 HTTP。鉴权抓取走 HTTP。浏览器证据的 `render_mode=2` 表示归档渲染后的 DOM，HTTP 证据的 `render_mode=1` 表示归档采集层的响应体。浏览器镜像和沙箱配置来自 Playwright。沙箱的 `chroot` 仍受内核用户命名空间权限约束。

### v3 公开样本回放

回放了仓库中三种真实招聘 API 响应。首次经过 `fetch → evidence → probe → deploy(dry_run=true) → deploy(dry_run=false)`。随后从另一会话按字段筛选并下载 CSV。三项任务都命中已知记录，二次调用直接使用已发布作业。每项首次抓取和探测分别回源一次，试跑、发布和缓存复用回源次数均为 0。

| 样本 | 完整响应字节 | 单次聚焦工具返回字节 | 首次五步工具返回字节 | 复用工具返回与 CSV 字节 |
| --- | ---: | ---: | ---: | ---: |
| Cloudflare / Greenhouse | 215,827 | 3,627 | 11,418 | 571 |
| Ashby | 535,946 | 3,808 | 12,420 | 621 |
| Palantir / Lever | 258,679 | 3,713 | 15,535 | 796 |

表中工具返回大小按结构化回包的 JSON 序列化计算。回放环境中首次五步耗时 103–138 ms，复用和下载耗时 14–21 ms。该回放测量固定字段与已知结果的正确性、回源和载荷。

### v3 公网任务对照

使用 Codex CLI 0.171.0-alpha.13.2 和 `gpt-6.2-sol`（medium），对两页 Quotes to Scrape 和 Flask 的三条 GitHub Releases 做同题对照。首次读取 Einstein 语录和发布时间，另开会话读取 Mark Twain 语录和发布标志。依据直接下载的公开响应逐字段对账，每组各运行一次，人工介入为 0。本机隔离 WebLens 的抓取、发布和运行工具在评测会话中预授权。耗时包括宿主启动、模型请求、抓取和失败重试。Token 为未缓存输入与输出之和。 [语录第 1 页](https://quotes.toscrape.com/page/1/) · [语录第 2 页](https://quotes.toscrape.com/page/2/) · [发布 API](https://api.github.com/repos/pallets/flask/releases?per_page=3)

| 工具 | 首次正确题数 | 首次耗时 | 首次 Token | 跨会话正确题数 | 跨会话耗时 | 跨会话 Token |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| WebLens v3 | 2/2 | 123.19 s | 49,244 | 2/2 | 21.16 s | 31,159 |
| Codex 原生网页工具 | 0/2 | 30.12 s | 23,095 | 1/2 | 28.34 s | 17,344 |
| Firecrawl 免登录入口 | 0/2 | 31.89 s | 33,559 | 0/2 | 38.68 s | 22,694 |

- WebLens 首轮有 26 次 MCP 调用。模型为应对固定字段预览上限多次试跑和发布，期间一次 `probe_ref` 过期。第二轮两次调用均命中原作业，读取了 20 条语录和 3 条发布记录。随后补上了 `gorelay_run_source.max_field_chars`，默认仍为 240，可设到 2048，已保存的作业可以直接重读较长字段。上表记录修改前的模型运行。
- 原生网页工具两轮均无法读取指定的 GitHub Releases API，首轮还有语录因引用字数限制未完整输出。
- Firecrawl 两轮均报告匿名抓取不可用，直接 REST 探测返回 403。表中耗时和 Token 包含这次真实失败，已认证 Firecrawl 的速度和准确率仍未测量。 [Firecrawl 免登录访问范围](https://docs.firecrawl.dev/mcp-server/keyless)

默认部署面向个人或单一可信团队，复用 `GORELAY_ADMIN_TOKEN`。鉴权连接器和网页抓取通过 `GORELAY_AUTH_PROFILES_JSON` 配置。`allowed_hosts` 支持精确主机名及显式子域规则，例如 `*.example.com`。凭据从 `env_var` 读取，仅用于白名单内的 HTTPS 请求。继续读取鉴权抓取或作业证据时，应传同一个 `auth_profile`。匿名内容和各 profile 的内容分别归档与缓存。

证据归档提交后，Worker 异步生成带版本的正文切片。每次认领带有 60 秒租约与独立令牌。接管后，上一轮 Worker 的切片写入和失败标记都会被拒绝。拿到 `capture_ref` 后可以立即核验已归档正文。

Linux runner 子进程默认使用 `GOMEMLIMIT=128MiB` 与 `GOGC=50`，父进程每 75 毫秒采样 RSS，超过默认 192 MiB 时结束该进程组。部署可用 `GORELAY_RUNNER_MEMORY_MB` 调整子进程预算。Windows runner 在配置了预算时使用 Job Object 的进程内存上限。

多页 Lua 连接器可在 `checkpoint.get()` 为空时用 `SOURCE_RESPONSE` 解析首页，将下一页游标和首页记录传给 `checkpoint.save`。发布后，Worker 根据该游标继续。长任务返回 `job_id` 后，用 `gorelay_status` 等待完成，再向 `gorelay_run_source` 提交相同的筛选和导出条件。CSV 下载链接使用部署配置的 Bearer Token 访问。

<details>
<summary><strong>HTTP 管理、多格式导出接口与目录结构</strong></summary>

#### HTTP 接口（Bearer Token 鉴权）

| 路径 | 用途 |
| :--- | :--- |
| `POST/GET /mcp/v3` | WebLens v3 Streamable HTTP MCP，六个核心工具和可选搜索 |
| `POST/GET /mcp` | 兼容旧客户端的 Streamable HTTP MCP |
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
| [`internal/mcpserver`](internal/mcpserver) | MCP Server、JSON Schema 枚举、动态目录、自消融开关与结构化错误 |
| [`internal/probe`](internal/probe) | 目标探测、SSR 内嵌状态（`window.__INITIAL_STATE__`）提取与 10 分钟短缓存 |
| [`internal/connector`](internal/connector) | 连接器版本库、`http_api` 分页、200 并发 `dedupFlights` Singleflight 与 CheckpointHub |
| [`internal/fetchgov`](internal/fetchgov) · [`internal/luaprocess`](internal/luaprocess) | 共享 `SafeClient` 与 `-child` 独立进程沙箱 |
| [`internal/pipeline`](internal/pipeline) | 漂移门禁、文本净化、多视图下推、`job_record_hits` 隔离、同步 Gzip 与 BM25 倒排溯源 |
| [`internal/worker`](internal/worker) · [`internal/repository`](internal/repository) | Outbox 批投递、Redis Streams 消费组、租约续期、`XAUTOCLAIM` 与 CAS 提交 |
| [`cmd`](cmd) · [`internal/evalfixtures`](internal/evalfixtures) · [`configs/mcp`](configs/mcp) | 进程入口、压测/共享回放自消融 CLI、垂直源回放语料与 MCP 客户端模板 |

</details>

---

<p align="center">WebLens · <a href="LICENSE">MIT License</a></p>
