<p align="center">
  <picture>
    <source media="(max-width: 640px)" srcset=".github/assets/readme-hero-mobile.svg">
    <img src=".github/assets/readme-hero.svg" alt="WebLens — 给 AI Agent 用的受控网页采集与证据下推 MCP 服务" width="1200">
  </picture>
</p>

<p align="center">
  <a href="#解决什么问题">解决什么问题</a> &nbsp;·&nbsp;
  <a href="#快速开始">快速开始</a> &nbsp;·&nbsp;
  <a href="#工作原理">工作原理</a> &nbsp;·&nbsp;
  <a href="#配置与开发参考">配置与开发</a>
</p>

---

> **让 AI Agent 直接抓网页，动辄把几百 KB 脏 HTML 塞进上下文、既烧 Token 又容易胡编出处，站点改版还会把历史数据冲掉——WebLens 用一个可自托管的 MCP 服务，把“抓网页、做过滤、存证据、防越权”收进服务端，让 Agent 只拿干净且可核验的结果。**

**WebLens**（原名 GoRelay）基于 Go、独立进程 Lua 沙箱、MySQL 8.4 与 Redis Streams 构建，通过标准 Streamable HTTP MCP（`/mcp/v3`）接入 **Claude Code、Cursor、Codex** 及自定义 AI Agent（例如已作为外部比价取证服务接入 [**ShopMind**](https://github.com/KamiNeko-pre/ShopMind)）。

---

## 解决什么问题

<picture>
  <source media="(max-width: 640px)" srcset=".github/assets/workflow-mobile.svg">
  <img src=".github/assets/workflow.svg" alt="WebLens 三大核心痛点与使用闭环">
</picture>

- **陌生页面即抓即读，常查站点一键沉淀复用**：给它一个 URL 可以立刻读取聚焦正文；遇到需要反复关注的招聘页、Release 榜单或公开接口，可以直接试跑并发布为版本化连接器，后续在服务端完成筛选、排序、分组和 CSV 导出，默认热缓存期内零重复回源。
- **所有结果自带原文指纹，随时核查不靠猜**：每次抓取都会压缩归档原始响应并计算 SHA-256 哈希，工具回包附带 `capture_ref` 证据编号；Agent 或人工可以随时按编号回查原网页片段，也可以在内置 `/evidence` 页面直接核对原文。
- **统一安全出网，改版异常绝不覆盖好数据**：全部外网请求统一经过安全出网网关（阻断内网 SSRF、限速熔断、遵守 `robots.txt`），自定义分页脚本运行在只读无密钥的独立进程 Lua 沙箱中；落库前自动校验字段缺失与伪 `200` 拦截页，发现漂移自动回滚并保留旧版本，支持一键回退。

---

## 快速开始

### 1. 不装 Docker，10 秒体验离线仿真（需要 Go 1.26+）

```bash
git clone https://github.com/KamiNeko-pre/WebLens.git
cd WebLens
go run ./cmd/bench-mcp -mode sim
```

命令会在内存中跑完一条完整链路：自动识别 JSON 接口 → 第 2 页断点续跑 → 字段裁剪下推 → 拦截伪 `200` 改版页并回滚。

### 2. Docker Compose 一键启动完整服务

默认启动 3 个容器（`mysql`、`redis`、`app`）：

```bash
cp .env.example .env
docker compose up -d --build --wait
curl -fsS http://127.0.0.1:8080/healthz
```

启动后即可访问：
- **MCP v3 端点**：`http://127.0.0.1:8080/mcp/v3`（`/mcp` 保持兼容旧客户端）
- **只读管理台**：`http://127.0.0.1:8080/`（查看已发布连接器、复用统计与漂移告警）
- **原文核查页**：`http://127.0.0.1:8080/evidence`（按编号或关键词回查归档原文）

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

接入后即可直接用自然语言让 Agent 调用，例如：
1. **单页抓取与核验**：`抓一下 https://example.com/ 的正文，并核验原网页里是否包含 "Example Domain"`
2. **沉淀站点连接器**：`探测这个公开招聘接口的字段，试跑通过后发布成连接器，只返回北京/上海的 Go 岗位并导出 CSV`
3. **跨会话零回源复用**：`新开一个对话，直接从刚才发布好的连接器里按团队分组统计岗位数量`

也可以用内置命令快速验证握手是否畅通：

```bash
GORELAY_ADMIN_TOKEN=local-dev-admin-token go run ./cmd/mcp-check -url http://127.0.0.1:8080/mcp/v3
```

---

## 工作原理

<picture>
  <source media="(max-width: 640px)" srcset=".github/assets/architecture-mobile.svg">
  <img src=".github/assets/architecture.svg" alt="WebLens 进程与数据流拓扑">
</picture>

- **固定精简的 MCP 工具面**：不随连接器数量膨胀工具列表，固定暴露 6 个核心工具（抓取、核验、探测、发布、查状态、运行/导出，及可选搜索），保持握手提示轻量清晰。
- **统一出网代理与进程级沙箱**：标准 JSON 接口走声明式 `http_api`，复杂分页逻辑在受内存/时间限制、只读无密钥的独立子进程中执行 Lua，子进程所有网络请求均经管道由宿主 `SafeClient` 统一代理。
- **异步队列、断点续跑与并发防击穿**：多页任务通过 `MySQL Outbox → Redis Streams → Worker` 异步执行，支持租约续期、超时接管与页级 checkpoint 断点续跑；同一热源并发刷新自动合并去重，避免重复打爆目标站点。
- **漂移门禁与原文归档检索**：数据写入前自动剥离 `<script>` 与控制字符并执行结构校验，异常回滚不覆盖旧版；原始响应在提交前同步压缩归档（本地卷或 MinIO 私有桶），支持 MySQL 全文检索与按哈希精确回查。

---

## 配置与开发参考

<details>
<summary><strong>MCP 工具速查、可选扩展、HTTP 接口与目录结构</strong></summary>

> **兼容性说明**：为保持现有 MCP 客户端、脚本与部署配置向后兼容，代码内 MCP 工具名（`gorelay_*`）与环境变量前缀（`GORELAY_*`）沿用历史前缀，升级无需改动既有集成。

#### MCP 工具（`/mcp/v3` 6 核心 + 1 可选）

| 工具名 | 性质 | 用途 |
| :--- | :---: | :--- |
| `gorelay_fetch` | 写入 | 一步抓取 HTTP(S) URL，返回聚焦正文与 `capture_ref`（默认缓存 1 小时） |
| `gorelay_evidence` | 只读 | 按 `capture_ref` / 哈希核验原始响应，或全文检索已归档切片后核验原文 |
| `gorelay_probe` | 只读 | 只读探测目标页或 API，返回字段样本、站内链接与建议执行方式 |
| `gorelay_deploy` | 写入 | 默认 `dry_run=true` 试跑校验；确认后发布不可变连接器版本，支持 `rollback_to` 回滚 |
| `gorelay_status` | 只读 | 查询连接器列表、可用 `auth_profile` 或轮询异步作业进度 |
| `gorelay_run_source` | 读写 | 运行或复用已发布连接器，支持服务端多视图筛选/排序/分组与 CSV 导出 |
| `gorelay_search` *(可选)* | 写入 | 配置 `GORELAY_BRAVE_SEARCH_API_KEY` 后启用，支持 `site` 限定与前 5 条结果抓取 |

#### 常用可选能力
- **动态 SPA 浏览器渲染**：`docker compose -f docker-compose.yml -f docker-compose.browser.yml up -d --build`（Playwright 隔离网络 + 出口代理，按需渲染公开 SPA）。
- **App 与 Worker 拆分部署**：在 `.env` 中设置 `GORELAY_ROLE=app`，执行 `docker compose --profile split up -d --build --wait`。
- **MinIO 对象存储归档**：配置 `GORELAY_MINIO_ENDPOINT` / `BUCKET` / `ACCESS_KEY` / `SECRET_KEY` 实现跨主机共享快照与自动 GC。
- **多调用方权限与受限站点鉴权**：通过 `GORELAY_CALLER_TOKENS_JSON` 与 `GORELAY_AUTH_PROFILES_JSON` 按白名单域名隔离凭据与权限。

#### 管理与导出 HTTP 接口（Bearer Token 鉴权）

| 路径 | 用途 |
| :--- | :--- |
| `POST/GET /mcp/v3` | WebLens Streamable HTTP MCP 主入口（`/mcp` 兼容旧版） |
| `GET /api/v1/connectors` | 连接器列表与缓存状态 |
| `GET /api/v1/metrics/summary` | 命中率、延迟、入库量与漂移汇总 |
| `GET /api/v1/traces` · `/traces/:trace_id` | MCP 工具调用与异步链路追踪 |
| `GET /api/v1/drift-events` | 漂移拦截告警与诊断样本 |
| `GET /api/v1/sources/:id/export` · `/jobs/:id/export` | 导出全量或单次作业记录（`?format=csv\|json\|md`） |
| `GET /api/v1/evidence` | 证据检索与原始快照回查 |

#### 目录结构与工程文档

| 路径 | 说明 |
| :--- | :--- |
| [`internal/mcpserver`](internal/mcpserver) | MCP 协议服务端、Schema 定义与工具路由 |
| [`internal/probe`](internal/probe) · [`internal/connector`](internal/connector) | 页面探测、SSR 状态提取、版本化连接器与并发去重 |
| [`internal/fetchgov`](internal/fetchgov) · [`internal/luaprocess`](internal/luaprocess) | 统一安全出网网关 `SafeClient` 与独立进程 Lua 沙箱 |
| [`internal/pipeline`](internal/pipeline) · [`internal/worker`](internal/worker) | 漂移门禁、文本净化、多视图下推、Gzip 归档与 Outbox/Streams Worker |
| [`docs/architecture-v2.md`](docs/architecture-v2.md) | 完整架构与表结构设计文档 |
| [`docs/verification/`](docs/verification/) | 自动化基准、故障注入、漂移演练与证据核验报告归档 |

</details>

---

<p align="center">WebLens · <a href="LICENSE">MIT License</a></p>
