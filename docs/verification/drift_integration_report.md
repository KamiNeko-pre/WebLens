# GoRelay v3 站点结构漂移阻断与版本回滚集成验证报告

> **测试日期**：2026-11-26（`2026-11-26T16:36:16Z – 16:37:01Z`）  
> **被测代码 Commit SHA**：`e05a6ac`（`e05a6acb828126743eb6223cdeecbfc2778301e1`，容器镜像 `sha256:4e5e622893320277b7acc72142d74c84cfa2a788fc62fbd4231223b4f86524b2`）  
> **测试性质与边界声明**：本验证为**完整 Docker Compose 运行环境下的受控故障注入集成测试（Controlled Fault Injection）**，通过 GoRelay 内置受控回放路由（`GORELAY_ALLOW_REPLAY=1`）对可控测试上游 `drift-lab.example.com` 注入 HTTP 200 结构漂移与伪 200 拦截页，完整经过真实 MCP v3 接口、`SafeClient`、MySQL 8.4 事务、Redis Streams、Worker 与 Lua `-child` 独立进程沙箱；**并非**公网站点突发改版的线上观测。

---

## 1. 测试环境与验证链路

- **运行栈**：隔离 Docker Compose 项目 `gorelay-drift-verify`（`mysql:8.4` + `redis:7.4-alpine` + `app --role=all`，映射 `127.0.0.1:18088`）
- **回放注入配置**：
  - `GORELAY_ALLOW_REPLAY=1`
  - `GORELAY_REPLAY_UPSTREAM=http://host.docker.internal:18999`
  - `GORELAY_REPLAY_DOMAINS=drift-lab.example.com`
- **测试入口**：原生 Streamable HTTP MCP v3 客户端（`POST /mcp/v3`）+ 管理接口（`GET /api/v1/sources/:id/export?format=json`、`GET /api/v1/drift-events`）+ 直接查询容器内 MySQL `source_records` 表核对 `is_current=1` 行数。
- **验证目标**：
  1. 正常响应完成采集与 MySQL 持久化；
  2. 上游返回 **HTTP 200** 但内容发生字段改名、伪 200 反爬拦截或 DOM 改版归零时，运行时阻断数据覆写；
  3. MySQL 历史有效记录（`is_current=1`）与导出结果保持完全不变，同时持久化 `DriftEvent`；
  4. 适配改版发布 `v2` 后，调用 `gorelay_deploy(rollback_to=1)` 成功回滚至指定有效版本 `v1`。

---

## 2. 四个端到端受控场景实测结果（`4 / 4` 全部通过）

| 场景编号 | 连接器 ID / 执行器 | 注入故障类型（均为 HTTP 200） | 漂移前有效行数 (`MySQL is_current=1`) | 漂移刷新状态 | 持久化 `DriftEvent` 记录 | 漂移后有效行数 & 导出核验 | 结果 |
| :---: | :--- | :--- | :---: | :---: | :--- | :--- | :---: |
| **Case 1** | `verify_api_drift_r2` (`http_api`) | JSON Schema 字段改名（必填字段 `"version"` 改为 `"release_tag"`） | `5`（`v1.4.0..v1.5.1`） | `failed` | `id=4, job_id=11, code="SCHEMA_DRIFT_MISSING_FIELDS"`（`3/3 rows failed schema contract` + 诊断样本 `rel-201`） | **`5 / 5` 原记录完整保留**（`v1.4.0..v1.5.1`） | **PASS** |
| **Case 2** | `verify_soft200_r2` (`lua_sandbox`) | 伪 200 WAF / Cloudflare 验证页（`Just a moment... Access Denied`） | `3`（`GoRelay Release 1..3`） | `failed` | `id=5, job_id=14, code="SOFT_BLOCK_PAGE"`（匹配 `"access denied"` 且提取 0 行） | **`3 / 3` 原记录完整保留**（`GoRelay Release 1..3`） | **PASS** |
| **Case 3** | `verify_dom_drift_r2` (`lua_sandbox`) | HTML DOM 结构改版（`article.post` 变为 `section.card-v2`，提取 0 行） | `3`（`GoRelay Release 1..3`） | `failed` | `id=6, job_id=16, code="SILENT_EMPTY_RESULT"`（预期非空但提取 0 行） | **`3 / 3` 原记录完整保留**（`GoRelay Release 1..3`） | **PASS** |
| **Case 4** | `verify_rollback_v1v2` (`http_api`) | 完整版本生命周期：`v1` 发布 → `v2` 适配新字段路径 `/release_tag` 发布 → `rollback_to=1` | `v1: 5 行` → `v2: 8 行` | `rollback_to=1` 返回 `succeeded` | 无错误 | `gorelay_status` 确认 `active_version: 1, status: "active"`，历史记录完整无损 | **PASS** |

---

## 3. 关键运行时日志与接口响应摘录

### 3.1 `GET /api/v1/drift-events` 实测返回（Case 1–3）

```json
[
  {
    "id": 4,
    "source_id": "verify_api_drift_r2",
    "connector_version": 1,
    "job_id": 11,
    "code": "SCHEMA_DRIFT_MISSING_FIELDS",
    "reason": "3/3 rows failed schema contract (required field \"version\" missing or incompatible with type string)",
    "sample_json": "{\"_evidence_url\":\"https://drift-lab.example.com/api/releases\",\"id\":\"rel-201\",\"notes\":\"breaking schema rename\",\"published_at\":\"2026-11-20\",\"source_url\":\"https://drift-lab.example.com/api/releases\"}",
    "resolved_by_version": 0,
    "created_at": "2026-11-26T16:36:16.822Z"
  },
  {
    "id": 5,
    "source_id": "verify_soft200_r2",
    "connector_version": 1,
    "job_id": 14,
    "code": "SOFT_BLOCK_PAGE",
    "reason": "upstream body matched soft-block marker \"access denied\" with 0 extracted rows",
    "sample_json": "null",
    "resolved_by_version": 0,
    "created_at": "2026-11-26T16:36:18.021Z"
  },
  {
    "id": 6,
    "source_id": "verify_dom_drift_r2",
    "connector_version": 1,
    "job_id": 16,
    "code": "SILENT_EMPTY_RESULT",
    "reason": "connector yielded 0 rows when non-empty output was expected",
    "sample_json": "null",
    "resolved_by_version": 0,
    "created_at": "2026-11-26T16:36:18.618Z"
  }
]
```

### 3.2 发布前试跑门禁保护（Case 1 附带实测）

当在旧缓存响应上尝试发布字段映射不匹配的新版本时，`gorelay_deploy` 在激活前直接拦截并返回结构化错误，原有激活版本与数据不受影响：

```json
{
  "code": "DEPLOY_FAILED",
  "details": {
    "active_version": 1,
    "intact_cached_rows": 5,
    "drift": {
      "code": "SCHEMA_DRIFT_MISSING_FIELDS",
      "failed_rows": 5,
      "total_rows": 5
    }
  }
}
```

### 3.3 `v1 → v2 → rollback_to=1` 版本回滚实测摘要（Case 4）

```json
{
  "v1": 1,
  "v1_rows": ["v1.4.0", "v1.4.1", "v1.4.2", "v1.5.0", "v1.5.1"],
  "v2": 2,
  "v2_rows": ["v1.4.0", "v1.4.1", "v1.4.2", "v1.5.0", "v1.5.1", "v2.0.0", "v2.0.1", "v2.0.2"],
  "rb_ver": 1,
  "rb_status": "succeeded",
  "active_version": 1,
  "status": "active"
}
```
