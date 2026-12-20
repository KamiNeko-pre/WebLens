<p align="center">
  <picture>
    <source media="(max-width: 640px)" srcset=".github/assets/readme-hero-mobile.svg">
    <img src=".github/assets/readme-hero.svg" alt="WebLens — 给 AI Agent 用的可复用数据源与规则维护 MCP 服务" width="1200">
  </picture>
</p>

<p align="center">
  <a href="#能帮你做什么">能帮你做什么</a> &nbsp;·&nbsp;
  <a href="#快速部署与接入">快速部署</a> &nbsp;·&nbsp;
  <a href="#架构概览">架构概览</a> &nbsp;·&nbsp;
  <a href="#工具接口与评测参考">工具与参考</a>
</p>

---

> **一个可自托管的 MCP 外置数据源与规则维护服务（Go 1.26 + 受限独立进程 Lua 沙箱 + MySQL 8.4 + Redis Streams）。通过标准 Streamable HTTP（`/mcp/v3`）接入 Claude Code、Cursor、Codex 或自定义 Agent，把 AI 首次探明的数据获取能力沉淀为版本化规则或受限 Lua 脚本，跨会话直接复用、越用越省；网站改版时先保旧数据并输出诊断助 AI 试跑修复，所有原文支持逐字溯源。**

---

## 能帮你做什么

<picture>
  <source media="(max-width: 640px)" srcset=".github/assets/workflow-mobile.svg">
  <img src=".github/assets/workflow.svg" alt="WebLens 三大核心能力与闭环">
</picture>

- **一次探索、跨会话直接复用，告别重复搜和烧 Token**：AI 第一次查某个网站摸清接口、字段和翻页后，WebLens 将这套解析能力沉淀为版本化声明式规则或受限 Lua 脚本；下次换会话、换查询条件或需要查新时直接复用，筛选、排序与分页全部在服务端完成（高载荷与分页接口降本显著，小体积静态页按需直读即可）。
- **网站改版自动保旧数据，输出诊断助 AI 修复**：面对多站点数据源频繁改版或软封禁，入库前自动执行字段完整性与软封禁门禁校验，异常时回滚保住旧版有效数据，并输出结构化漂移诊断让 AI 借助受限沙箱试跑迭代新规则，大幅减轻人工维护负担。
- **隔离沙箱安全出网，每条结论都能回查原文**：自定义解析脚本运行在无业务环境变量的独立子进程中，所有外网请求经宿主安全网关拦截 SSRF 与 DNS 重绑定（动态 SPA 按需走隔离 Playwright）；原始响应同步 Gzip 归档，随时按 `capture_ref` 或关键词逐字核验原件（已作为外部比价取证服务接入 [**ShopMind**](https://github.com/KamiNeko-pre/ShopMind)）。

---

## 快速部署与接入

### 1. 不装 Docker，10 秒跑通离线仿真（需要 Go 1.26+）

```bash
git clone https://github.com/KamiNeko-pre/WebLens.git
cd WebLens
go run ./cmd/bench-mcp -mode sim
```

命令会在内存中演示完整闭环：识别 JSON 接口 → 第 2 页断点续跑 → 服务端字段筛选下推 → 拦截伪 `200` 改版页并回滚保旧版。

### 2. Docker Compose 一键部署完整服务

默认启动 3 个容器（`mysql`、`redis`、`app`）：

```bash
cp .env.example .env
docker compose up -d --build --wait
curl -fsS http://127.0.0.1:8080/healthz
```

启动后可访问：
- **MCP v3 端点**：`http://127.0.0.1:8080/mcp/v3`
- **只读管理台**：`http://127.0.0.1:8080/`（查看已沉淀数据源、复用统计与漂移诊断）
- **原文核查页**：`http://127.0.0.1:8080/evidence`（按编号或关键词回查归档原件）

### 3. 粘贴接入 Claude Code / Cursor / Codex

在客户端 MCP 配置中加入以下片段（其他客户端模板见 [`configs/mcp/`](configs/mcp/)）：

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

接入后直接用自然语言调用：
1. **单页读取与核验**：`帮我读取 https://example.com/ 的正文，并核验原网页是否包含 "Example Domain"`
2. **沉淀可复用数据源**：`探测这个公开招聘接口的字段结构，试跑通过后发布成连接器，只返回 Go 后端岗位并导出 CSV`
3. **换会话直接复用**：`新开一个对话，直接复用刚才发布的数据源，按团队分组统计岗位数量`

也可用内置命令检查 MCP 握手是否畅通：

```bash
GORELAY_ADMIN_TOKEN=local-dev-admin-token go run ./cmd/mcp-check -url http://127.0.0.1:8080/mcp/v3
```

---

## 架构概览

<picture>
  <source media="(max-width: 640px)" srcset=".github/assets/architecture-mobile.svg">
  <img src=".github/assets/architecture.svg" alt="WebLens 进程与数据流拓扑">
</picture>

- **固定 6 工具 MCP 协议面**：不随接入站点数量膨胀 Tool Schema，基于 Streamable HTTP 收敛为 6 个核心工具（另有可选搜索工具），支持声明式 `http_api`、受限 Lua 脚本及按需 Playwright 动态页渲染。
- **异步调度与页级断点恢复**：接入层以 `Singleflight` 和 MySQL 在途唯一键防重；多页任务经 MySQL Outbox（`SKIP LOCKED`）与 Redis Streams 解耦派发，Worker 抢占租约签发 `run_token` 后再 `XACK`，超时由扫表重投，强杀接管后按页级检查点续跑并凭令牌 CAS 拦截过期写入。
- **进程沙箱与 SSRF 防护**：裁剪 Lua 危险库在受限容器以无环境变量子进程运行，配合进程组强杀、`/proc/statm` 看门狗与 `waitid WNOWAIT` 防 PID 复用；外网请求经 IPC 走宿主网关先解析校验公网 IP 再直连并保 SNI，Playwright 同走出口代理。
- **单表版本切换与原文溯源**：采集结果先以非活跃行写入 `source_records` 同表，过漂移门禁后凭 `is_current` 联合唯一索引单事务切换活跃版本，异常回滚保旧版；原文 Gzip 归档并建 MySQL `ngram` 明文切片索引，核验时召回并解压原件逐字比对。

---

## 工具、接口与评测参考

<details>
<summary><strong>MCP 工具速查、可选部署、HTTP 接口、目录结构与实测参考</strong></summary>

> **命名空间说明**：MCP 工具名与环境变量统一使用 `gorelay_*` 与 `GORELAY_*` 前缀。

#### 核心实测摘要

- **跨会话复用（12 源 48 问离线回放，对照带 1h 缓存直读）**：准确度持平（`47/48`），计入首次规则生成开销后合计 Token 降约 `40%`、工具返回体积降约 `65%`；收益集中于高载荷与分页接口（`5/12` 净省），小静态页适合直读。
- **多页故障恢复**：10 页 HTTP API 任务在中页与末页强杀接管，较整单重跑将已提交页重抓降至 `0 页`、`100` 条全量唯一入库，令牌 CAS 成功拦截过期写入并清理残留暂存。
- **沙箱隔离**：2 槽共享混入超时与超内存恶意脚本全部强制终止；正常任务剔除排队纯执行 P95 `15.4ms`，与无故障基线 `15.7ms` 持平。
- **改版保旧与原文核验**：故障注入下旧版无损，40 组中英样本拦截全部引文篡改与跨段拼接。

#### MCP 工具（`/mcp/v3` 6 核心 + 1 可选）

| 工具名 | 性质 | 用途 |
| :--- | :---: | :--- |
| `gorelay_fetch` | 写入 | 读取 HTTP(S) URL，返回聚焦正文与 `capture_ref`（默认缓存 1 小时） |
| `gorelay_evidence` | 只读 | 按 `capture_ref` / 哈希核验原始响应，或全文检索切片后解压原件逐字核验 |
| `gorelay_probe` | 只读 | 只读探测目标页或接口，返回字段样本、站内链接与建议规则形态 |
| `gorelay_deploy` | 写入 | 默认 `dry_run=true` 试跑校验；通过后发布不可变版本，支持 `rollback_to` 回退 |
| `gorelay_status` | 只读 | 查询数据源列表、可用 `auth_profile` 或异步分页作业进度 |
| `gorelay_run_source` | 读写 | 运行或复用已发布数据源，支持服务端筛选、排序、分组与 CSV 导出 |
| `gorelay_search` *(可选)* | 写入 | 配置 `GORELAY_BRAVE_SEARCH_API_KEY` 后启用，支持限定域名搜索与抓取 |

#### 常用可选部署
- **动态 SPA 浏览器渲染**：`docker compose -f docker-compose.yml -f docker-compose.browser.yml up -d --build`（隔离网络 Playwright 侧栏 + 出口代理）。
- **App 与 Worker 拆分部署**：在 `.env` 中设置 `GORELAY_ROLE=app`，执行 `docker compose --profile split up -d --build --wait`。
- **MinIO 对象存储归档**：配置 `GORELAY_MINIO_ENDPOINT` / `BUCKET` / `ACCESS_KEY` / `SECRET_KEY` 实现跨主机快照共享与自动 GC。
- **多调用方权限与域名鉴权隔离**：通过 `GORELAY_CALLER_TOKENS_JSON` 与 `GORELAY_AUTH_PROFILES_JSON` 按白名单域名隔离凭据与权限。

#### 管理与导出 HTTP 接口（Bearer Token 鉴权）

| 路径 | 用途 |
| :--- | :--- |
| `POST/GET /mcp/v3` | WebLens Streamable HTTP MCP 主入口 |
| `GET /api/v1/connectors` | 已沉淀数据源列表与缓存状态 |
| `GET /api/v1/metrics/summary` | 命中率、延迟、入库量与漂移汇总 |
| `GET /api/v1/traces` · `/traces/:trace_id` | MCP 工具调用与异步链路追踪 |
| `GET /api/v1/drift-events` | 漂移拦截告警与结构化诊断样本 |
| `GET /api/v1/sources/:id/export` · `/jobs/:id/export` | 导出全量或单次作业记录（`?format=csv\|json\|md`） |
| `GET /api/v1/evidence` | 证据检索与原始快照回查 |

#### 目录结构与工程文档

| 路径 | 说明 |
| :--- | :--- |
| [`internal/mcpserver`](internal/mcpserver) | MCP 协议服务端、Schema 收敛、漂移恢复引导与工具路由 |
| [`internal/probe`](internal/probe) · [`internal/connector`](internal/connector) | 页面探测、版本化数据源、页级检查点续跑与并发防重 |
| [`internal/fetchgov`](internal/fetchgov) · [`internal/luaprocess`](internal/luaprocess) | 统一出网网关 `SafeClient` 与独立进程受限 Lua 沙箱 |
| [`internal/pipeline`](internal/pipeline) · [`internal/worker`](internal/worker) | 漂移门禁、`is_current` 单事务版本切换、Gzip+`ngram` 溯源与 Outbox Worker |
| [`browser-sidecar`](browser-sidecar) | 受限出口代理的 Playwright SPA 渲染侧栏 |
| [`docs/architecture-v2.md`](docs/architecture-v2.md) | 架构与表结构设计文档 |
| [`docs/verification/`](docs/verification/) | 自动化基准、故障注入、漂移演练与原文核验报告 |

</details>

---

<p align="center">WebLens · <a href="LICENSE">MIT License</a></p>
