<p align="center">
  <picture>
    <source media="(max-width: 640px)" srcset=".github/assets/readme-hero-mobile.svg">
    <img src=".github/assets/readme-hero.svg" alt="WebLens — 给 AI Agent 用的可复用数据源与规则维护 MCP 服务" width="1200">
  </picture>
</p>

<p align="center">
  <a href="#为什么做-weblens">为什么做</a> &nbsp;·&nbsp;
  <a href="#快速开始">快速开始</a> &nbsp;·&nbsp;
  <a href="#工作原理">工作原理</a> &nbsp;·&nbsp;
  <a href="#实测效果与适用边界">实测效果</a> &nbsp;·&nbsp;
  <a href="#配置与开发参考">配置与开发</a>
</p>

---

> **为什么 AI 每次查同一个网站，都要重头摸索接口、字段和翻页？为什么不能把第一次学会的数据获取能力沉淀下来，换会话、换条件、换 Agent 直接复用？而一旦网站改版规则失效，为什么只能靠人去手工修？**

**WebLens** 是一个可自托管的 **MCP 外置数据源与规则维护服务**（Go 1.26 + 受限独立进程 Lua 沙箱 + MySQL 8.4 + Redis Streams）。通过标准 Streamable HTTP MCP（`/mcp/v3`）接入 **Claude Code、Cursor、Codex** 或自定义 AI Agent（已作为外部比价取证数据源接入 [**ShopMind**](https://github.com/KamiNeko-pre/ShopMind)），让 AI 获取外部信息的能力随使用持续积累，变得**更快、更省、更好维护**。

---

## 为什么做 WebLens

<picture>
  <source media="(max-width: 640px)" srcset=".github/assets/workflow-mobile.svg">
  <img src=".github/assets/workflow.svg" alt="WebLens 三大核心能力与闭环">
</picture>

- **一次探索，跨会话持续复用**：AI 第一次访问某个站点时，已经弄清了接口入口、参数、字段结构与翻页方式；WebLens 将这套解析能力沉淀为版本化声明式规则或受限 Lua 脚本，下次换会话、换查询条件、甚至需要获取最新数据时直接复用，筛选与分页下推服务端执行，不再把几百 KB 原始响应反复塞进上下文。
- **改版先保旧数据，输出诊断辅助 AI 修复**：多站点数据源最头疼的就是网站改版导致规则大面积失效。WebLens 在入库前自动执行字段完整性与软封禁门禁校验，异常时回滚保住旧版好数据，并输出结构化漂移诊断供 AI 借助后端受限 Lua 沙箱编写、试跑新规则，大幅降低人工维护多源的成本。
- **隔离沙箱执行，每条引用可逐字溯源**：AI 生成的解析脚本运行在无业务环境变量的受限容器独立子进程中，所有外网请求经 IPC 走宿主安全网关防护 SSRF 与 DNS 重绑定；每次获取同步 Gzip 归档原始响应并建明文切片索引，支持随时按证据编号或关键词逐字核验原文。

---

## 快速开始

### 1. 不装 Docker，10 秒体验完整链路仿真（需要 Go 1.26+）

```bash
git clone https://github.com/KamiNeko-pre/WebLens.git
cd WebLens
go run ./cmd/bench-mcp -mode sim
```

命令会在内存中跑通一条端到端流程：自动识别 JSON 接口 → 第 2 页断点续跑 → 服务端字段裁剪下推 → 拦截伪 `200` 改版页并回滚保旧版。

### 2. Docker Compose 一键启动完整服务

默认启动 3 个容器（`mysql`、`redis`、`app`）：

```bash
cp .env.example .env
docker compose up -d --build --wait
curl -fsS http://127.0.0.1:8080/healthz
```

启动后即可访问：
- **MCP v3 端点**：`http://127.0.0.1:8080/mcp/v3`
- **只读管理台**：`http://127.0.0.1:8080/`（查看已沉淀的数据源、复用统计与漂移诊断）
- **原文核查页**：`http://127.0.0.1:8080/evidence`（按编号或关键词回查归档原件）

### 3. 接入 Claude Code / Cursor / Codex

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

接入后直接用自然语言让你的 Agent 开始积累数据源：
1. **单页读取与原文核验**：`帮我读取 https://example.com/ 的正文，并核验原网页中是否包含 "Example Domain"`
2. **沉淀可复用数据源**：`探测这个公开招聘接口的字段结构，试跑通过后发布成连接器，只返回 Go 后端岗位并导出 CSV`
3. **新会话直接复用**：`新开一个对话，直接复用刚才发布的数据源，按团队分组统计岗位数量`

也可以用内置命令验证 MCP 握手与工具列表：

```bash
GORELAY_ADMIN_TOKEN=local-dev-admin-token go run ./cmd/mcp-check -url http://127.0.0.1:8080/mcp/v3
```

---

## 工作原理

<picture>
  <source media="(max-width: 640px)" srcset=".github/assets/architecture-mobile.svg">
  <img src=".github/assets/architecture.svg" alt="WebLens 进程与数据流拓扑">
</picture>

- **固定 6 工具 MCP 协议面**：不随接入站点数量膨胀 Tool Schema，服务端基于 Streamable HTTP 固定收敛为 6 个核心工具（另有可选搜索工具），支持声明式 `http_api`、受限 Lua 脚本及按需 Playwright 动态页渲染。
- **异步调度与页级故障恢复**：接入层用 `Singleflight` 与 MySQL 在途唯一键防并发重复触发；多页任务经 MySQL Outbox（`SKIP LOCKED`）与 Redis Streams 解耦派发，Worker 抢占 MySQL 租约并签发 `run_token` 后 `XACK`，超时任务由扫表重投；页级检查点配合令牌 CAS 拦截旧节点过期写入并清理对应暂存。
- **进程级沙箱与 SSRF 防护**：裁剪 Lua 危险标准库，在受限容器内以无业务环境变量子进程执行，配合进程组强杀、`/proc/statm` 内存看门狗与 `waitid WNOWAIT` 防 PID 复用；外网请求经 IPC 走宿主网关先解析校验公网 IP 再直连并保留 SNI，Playwright 渲染侧栏统一走出口代理。
- **MySQL 单表版本切换与原文溯源**：采集结果先以非活跃行写入 `source_records` 同表，经完整性与软封禁校验后凭 `is_current` 联合唯一索引单事务切换活跃版本，异常回滚保旧版并记录漂移诊断；原文以 Gzip 归档并建 MySQL `ngram` 明文切片索引，核验时召回并解压原件逐字比对。

---

## 实测效果与适用边界

| 维度 | 评测设置与对照组 | 实测表现 |
| :--- | :--- | :--- |
| **跨会话复用降本** | 12 个真实公开源 × 4 问跨会话回放，对照带缓存直读 | 准确度持平（`47/48`），计入首次规则生成开销后合计 Token 降约 `40%`、工具返回体积降约 `65%`；**适用边界**：收益集中在高载荷与分页接口（`5/12` 源净省），小体积静态页直接读取更划算 |
| **多页崩溃恢复** | 10 页 HTTP API 任务在中页与末页注入 `SIGKILL` 强杀接管 | 较整单重跑将已提交页重抓降至 `0 页`，`100` 条全量唯一入库；令牌 CAS 成功拦截过期旧节点写入并清理残留暂存 |
| **进程沙箱隔离** | 2 槽共享执行下混入超时与超内存恶意脚本压测 | 注入的超时与超内存脚本 `100%` 强制终止；正常任务剔除排队纯执行 P95 `15.4ms`，与无故障基线 `15.7ms` 持平 |
| **改版保旧与原文核验** | 漂移/软封禁故障注入 + 40 组中英篡改与跨段拼接核验 | 异常注入下旧版活跃记录无损；两阶段 `ngram` 召回 + 原件逐字比对拦截全部中英引文篡改与跨段拼接 |

---

## 配置与开发参考

<details>
<summary><strong>MCP 工具速查、可选扩展、HTTP 接口与目录结构</strong></summary>

> **命名空间说明**：MCP 工具名与环境变量统一采用 `gorelay_*` 与 `GORELAY_*` 前缀。

#### MCP 工具（`/mcp/v3` 6 核心 + 1 可选）

| 工具名 | 性质 | 用途 |
| :--- | :---: | :--- |
| `gorelay_fetch` | 写入 | 读取 HTTP(S) URL，返回聚焦正文与 `capture_ref`（默认热缓存 1 小时） |
| `gorelay_evidence` | 只读 | 按 `capture_ref` / 哈希核验原始响应，或全文检索切片后解压原件逐字核验 |
| `gorelay_probe` | 只读 | 只读探测目标页或接口，返回字段样本、站内链接与建议规则形态 |
| `gorelay_deploy` | 写入 | 默认 `dry_run=true` 试跑校验；通过后发布不可变版本，支持 `rollback_to` 回退 |
| `gorelay_status` | 只读 | 查询数据源列表、可用 `auth_profile` 或异步分页作业进度 |
| `gorelay_run_source` | 读写 | 运行或复用已发布数据源，支持服务端筛选、排序、分组与 CSV 导出 |
| `gorelay_search` *(可选)* | 写入 | 配置 `GORELAY_BRAVE_SEARCH_API_KEY` 后启用，支持限定域名搜索与抓取 |

#### 常用可选能力
- **动态 SPA 浏览器渲染**：`docker compose -f docker-compose.yml -f docker-compose.browser.yml up -d --build`（隔离网络 Playwright 侧栏 + 出口代理，按需渲染公开 SPA）。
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
