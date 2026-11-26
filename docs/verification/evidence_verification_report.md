# GoRelay v3 原文溯源核验（`gorelay_evidence`）标注样本评测报告

> **测试日期**：2026-11-26（`2026-11-26T16:30:47Z – 16:33:42Z`）  
> **被测代码 Commit SHA**：`e05a6ac`（`e05a6acb828126743eb6223cdeecbfc2778301e1`）  
> **运行环境**：5 容器运行中的 GoRelay v3 实例（`http://127.0.0.1:18080/mcp/v3`，MySQL 8.4 `FULLTEXT ngram` + Gzip 原文归档）  
> **结论边界声明**：本评测使用 **40 条人工标注的双语（英文 + 中文）样本**，用于验证 `gorelay_evidence` 原文核验机制（以及“MySQL `ngram` 候选召回 → 归档原文逐字核验”两阶段链路）在 5 类典型场景下是否能正确放行精确原文、拒绝局部篡改/改写/跨段拼接/捏造引用。**由于样本规模为 40 条受控标注集，本结果仅证明核验机制按预期工作，不据此在简历或对外材料中宣称面向任意开放域文本的泛化“100% 准确率”。**

---

## 1. 被测归档公开文档（3 篇真实中英文长文档）

| 文档键名 | 来源 URL | 归档 `capture_ref` | 语言 / 文本类型 |
| :--- | :--- | :--- | :--- |
| `rfc9114` | `https://www.rfc-editor.org/rfc/rfc9114.html` | `cap_QANUYZ3OQCYW7OYEXFKAZIGXOB` | 英文 · IETF HTTP/3 协议规范 HTML |
| `tih_resume` | `https://raw.githubusercontent.com/yangshun/tech-interview-handbook/main/apps/website/contents/resume.md` | `cap_RAJLTAVFGE2WFLQRTBVZ3JXZZX` | 英文 · 开源工程文档 Markdown |
| `ali_interview` | `https://raw.githubusercontent.com/Snailclimb/JavaGuide/main/docs/high-quality-technical-articles/interview/some-secrets-about-alibaba-interview.md` | `cap_OIEVFOQL3ODVYCZII3ZCTLR43L` | 中文 · 技术长文 Markdown |

---

## 2. 标注样本集设计（5 类 × 8 条 = 40 条）

| 样本类别 | 样本数 | 预期标签 | 设计目的与示例 |
| :--- | :---: | :---: | :--- |
| **1. `exact_match`（完全匹配）** | `8` | `True`（应命中） | 核对过的原文逐字片段（如 RFC 9114 `"This document describes a mapping of HTTP semantics over QUIC."`、中文 `"阿里对待招聘非常负责任，面试官必须对每位同学的简历进行查看和筛选"`） |
| **2. `local_tamper`（局部篡改）** | `8` | `False`（应拒绝） | 篡改单个版本号、关键词、角色词或数字（如 `MUST` → `SHOULD`、`QUIC` → `TCP`、`ATS` → `BTS`、`面试官` → `HR`、`60—80` → `90—120`） |
| **3. `paraphrase_near`（近似改写）** | `8` | `False`（应拒绝） | 语义高度相近但非原文逐字表述（如 `"HTTP/3 maps HTTP semantics onto the QUIC transport"`、`"阿里面试官会认真审阅每一份校招简历"`） |
| **4. `cross_paragraph`（跨段干扰拼接）** | `8` | `False`（应拒绝） | 从同一文档不同段落中抽取两段真实存在的短语直接拼接，验证系统不会误判为连续原文 |
| **5. `nonexistent`（不存在引用）** | `8` | `False`（应拒绝） | 领域相关但原文中完全不存在的似真陈述 |

---

## 3. 两种运行模式的实测结果

### 3.1 模式 A：指定 `capture_refs` 直接逐字核验（总耗时 `1.83 s`）

- 混淆矩阵：**`TP = 8` · `FP = 0` · `TN = 32` · `FN = 0`**
- **`Precision = 1.0000` · `Recall = 1.0000` · `F1 = 1.0000`**

| 样本类别 | 总数 | 正确数 | FP（误放行） | FN（误拒绝） |
| :--- | :---: | :---: | :---: | :---: |
| `exact_match` | `8` | `8` | `0` | `0` |
| `local_tamper` | `8` | `8` | `0` | `0` |
| `paraphrase_near` | `8` | `8` | `0` | `0` |
| `cross_paragraph` | `8` | `8` | `0` | `0` |
| `nonexistent` | `8` | `8` | `0` | `0` |

### 3.2 模式 B：不传 `capture_refs` 两阶段检索（`MySQL FULLTEXT ngram` 召回 → 归档原文逐字核验，总耗时 `10.77 s`）

- 混淆矩阵：**`TP = 8` · `FP = 0` · `TN = 32` · `FN = 0`**
- **`Precision = 1.0000` · `Recall = 1.0000` · `F1 = 1.0000`**
- 说明：在未指定目标文档 `capture_refs` 的前提下，`MySQL FULLTEXT ngram` 索引对全部 `8/8` 真实原文正确召回候选归档，并经逐字核验阶段拦截全部 `32/32` 篡改、近似改写、跨段拼接与捏造样本。

---

## 4. 评测过程记录：首轮标注偏差暴露与机制自证

在首轮构造评测脚本时，2 条拟作为 `exact_match` 的 RFC 9114 英文引文凭记忆写成了近似表述（`"HTTP/3 is a mapping of HTTP semantics over QUIC"` 与 `"Each QUIC stream is independent"`），实际 RFC 9114 原文为 `"This document describes a mapping of HTTP semantics over QUIC."` 与 `"Each request-response pair consumes a single QUIC stream"`。`gorelay_evidence` 在首轮即准确拒绝了这两条非逐字表述（`FP = 0`）；将正样本校准为核对后的原文逐字句后，模式 A 与模式 B 均达到 `TP = 8, FP = 0, TN = 32, FN = 0`。
