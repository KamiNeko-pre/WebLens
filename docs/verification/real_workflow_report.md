# GoRelay v3 端到端 Agent 工作流实测报告

> **测试日期**：2026-11-25（四类端到端任务完整实测）· 2026-11-26（`e05a6ac` 缺陷修复与实盘回归）  
> **代码版本对应关系**：  
> - 四类端到端盲测基线提交：`d7f5756`（5 容器完整环境：`mysql:8.4` + `redis:7.4` + `egress-proxy` + `browser-sidecar` + `app`，测试前执行 `docker compose down -v && up -d` 清空卷）  
> - 当前最新提交：`e05a6ac`（针对上述四类盲测暴露的 6 类查询/探针/证据/溯源边界缺陷完成修复，补充契约不变量单测并在重构后实盘容器完成回归验证，全量 `go test` 与 `v3-rigor` 全部通过）  
> **客户端范围与性质声明**：  
> - **原生 MCP 客户端（`gorelay_live`）**：执行了下述 4 类未指定目标数据源与采集规则的端到端 Agent 任务；  
> - **Codex CLI**：独立执行了公网同题对照任务（`Quotes to Scrape` 2 页 + `Flask GitHub Releases`，见 [`README.md`](../../README.md#v3-公网任务对照)），**未**用 Codex CLI 重复执行下述 4 类任务；  
> - **Claude Code / Cursor**：仅在 [`configs/mcp/`](../../configs/mcp/) 提供接入配置模板并保持 Streamable HTTP MCP 协议兼容，**未**单独计入端到端实测客户端；  
> - 本报告属于受控端到端客户端实测，**不代表**线上生产部署或外部用户持续采用。

---

## 1. 四类端到端 Agent 任务与数据源覆盖（原生 MCP 客户端）

测试约束：任务提示**不提供任何目标 URL、具体网站名称或采集规则模板**，4 个只读评估代理仅挂载 `gorelay_live` 的 6 个核心 MCP 工具，经对话日志逐条审计确认 `0` 次读取工作区源码、`0` 次调用外部搜索引擎。

| 任务类别 | 自主选择并覆盖的公开数据源（18+ 异构源） | MCP 调用数 | 沉淀连接器数 | 后台作业成功数 |
| :--- | :--- | ---: | :---: | :---: |
| **1. 开源供应链与许可证合规审计** | Rust `crates.io` API、RubyGems API、PyPI、npm、GitHub Raw、`rubyonrails.org` | `51` | `2` (`http_api`) | `8 / 8` |
| **2. 全球开放数据跨国查询** | World Bank API v2（12 国 65 年 32 页分页）、DataBank Glossary、WHO GHO | `43` | `1` (`http_api`) | `5 / 5` |
| **3. 协议规范深度核查** | IETF RFC 9114 / 9449、W3C WebAuthn-2（`>1 MiB`，触发浏览器渲染兜底）、WHATWG Fetch、IETF Datatracker API & HTML | `63` | `2` (`1 http_api + 1 lua_sandbox`) | `8 / 8` |
| **4. 异构多页工程情报追踪** | Python PEPs HTML 表、PostgreSQL RSS 2.0、Arch Linux 3 页新闻表、Kubernetes Blog 2 页卡片 | `57` | `4` (`lua_sandbox`) | `7 / 7` |
| **合计** | **18+ 个异构公开数据源（JSON API / HTML 表格与卡片 / RSS 2.0 / >1 MiB 规范页 / 403 浏览器降级页）** | **`214`** | **`9`**（`4 http_api + 5 lua_sandbox`） | **`28 / 28 (100%)`** |

---

## 2. 沉淀复用的 9 个连接器清单与 MySQL 实盘状态

以下数据直接摘自测试结束后的容器内 MySQL `connectors`、`crawl_tasks` 与 `source_records` 表查询结果：

| 连接器 ID (`source_id`) | 执行器 (`executor`) | 状态 | 当前版本 | 复用次数 (`reuse_count`) | 连续失败数 | 落库记录数 (`total / is_current=1`) |
| :--- | :---: | :---: | :---: | ---: | :---: | :---: |
| `wb_wdi_series` | `http_api` | `active` | `v1` | `6` | `0` | `1,560 / 1,560` |
| `ietf_wg_docs_tracker` | `http_api` | `active` | `v1` | `6` | `0` | `160 / 160` |
| `crates_versions_audit` | `http_api` | `active` | `v1` | `4` | `0` | `612 / 612` |
| `rubygems_versions_audit` | `http_api` | `active` | `v1` | `2` | `0` | `1,928 / 1,824` |
| `python_peps_topic` | `lua_sandbox` | `active` | `v1` | `4` | `0` | `182 / 182` |
| `ietf_wg_dashboard_html` | `lua_sandbox` | `active` | `v1` | `2` | `0` | `274 / 274` |
| `arch_news_archive` | `lua_sandbox` | `active` | `v1` | `0` | `0` | `150 / 150` |
| `k8s_blog_archive` | `lua_sandbox` | `active` | `v2` | `0` | `0` | `40 / 20` |
| `postgres_news_rss` | `lua_sandbox` | `active` | `v1` | `0` | `0` | `10 / 10` |

### 服务端健康审计关键指标
- **后台作业终态**：`crawl_tasks` 共 `28` 条（`id = 1..28`），**`28 / 28` 全部 `succeeded`**，`0` 条永久 `running`、`0` 条失败。
- **Worker 运行日志**：检查 `docker logs gorelay-tun-live-app-1` 中 `context canceled`、`panic`、`ERROR`、`reclaim`、`failed` 关键字，结果 **`0` 条**。
- **服务端本地查询延迟**：Gin `/mcp/v3` 本地查询请求日志实测为 **`4.8 ms – 19.8 ms`**（外网采集与浏览器渲染请求在 `0.3s – 4.2s` 区间）。

---

## 3. 盲测暴露的缺陷与 `e05a6ac` 修复回归

上述四类高难度盲测同时暴露了 6 类真实边界缺陷，已在 `e05a6ac` 中全部修复并通过自动化契约单测与重构后 5 容器实盘回归验证：

| # | 盲测发现的问题 | `e05a6ac` 修复内容 | 实盘 / 测试验证 |
| :---: | :--- | :--- | :--- |
| 1 | `exists`/`is_null` 筛选忽略 `value: false` | 支持布尔取反与可选 `value` Schema | `contract_invariants_test.go` + 实盘 `wb_live_verify` |
| 2 | 无 `order_by` 传 `limit` 时 `total_matched` 短路失真 | 准确统计全量匹配数并返回 `next_cursor` | `class_invariants_test.go` |
| 3 | `http_api` 强制刷新（数据未变化时）误报 `records_saved: 0` | 统计本次作业实际命中的 `job_record_hits` 行数 | `class_invariants_test.go` + 实盘刷新验证 |
| 4 | `gorelay_probe` `CIRCUIT_OPEN` 误拦截 `use_browser="always"`，且 `pagination` 草案输出非法枚举 | `use_browser="always"` 旁路纯 HTTP 熔断并合法化分页枚举 | `class_invariants_test.go` + `api.w3.org` 实盘验证 |
| 5 | `gorelay_evidence` 字面模式在换行 Markdown 上静默退化为跨段共现 | 引入空白折叠等价匹配，禁止静默跨段回退 | `capture_focus_test.go` + 40 样本标注评测（见 [`evidence_verification_report.md`](evidence_verification_report.md)） |
| 6 | 多页 `lua_sandbox` 导出缺 `_source_url` 且 HTML `<sup>` 渲染丢失上标 | 自动追踪行级 `_source_url`/`_capture_ref` 并保留 `^` 指数格式 | 实盘 `arch_prov_verify` + `rfc9114.html` 验证 |

此外，在 `e05a6ac` 运行实例上继续部署并运行了 `meituan_campus_jds`（Playwright XHR 探测 122 条）、`cursor_jds`（87 条）、`langchain_jds`（100 条）、`anthropic_jds` 等公开接口连接器，状态均为 `active`、`consecutive_failures = 0`。

---

## 4. 附：9 组跨站对照测试摘要（`/mcp/v3` vs `/mcp/v3-raw`）

- 完整实验设计见 [`README.md`](../../README.md#2-陌生智能体-9-项跨站端到端公平对照mcpv3-vs-mcpv3-raw-n1-本地隔离回放)。
- 在共享同一隔离 MySQL 与 1 小时 URL 快照缓存、双方均为 `9/9` 满分准确率的前提下：
  - Agent 规划轮次：`45 → 25`（`-44.44%`）
  - MCP 工具调用次数：`247 → 52`（**`-78.95%`**）
  - 服务端累计返回载荷：`477,436 B → 210,678 B`（`-55.87%`）
  - 非缓存 Token 消耗：`371,756 → 180,039`（**`-51.57%`**）
  - 含缓存读取总 Token：`3,136,400 → 998,244`（`-68.17%`）
