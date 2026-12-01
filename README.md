# OWL Evolution

**在 [OWL](https://github.com/camel-ai/owl) / [CAMEL-AI](https://github.com/camel-ai/camel) 之上构建的持久化执行与自适应协作控制面。**

让多智能体任务在进程崩溃后能恢复、每一步状态可审计、工具副作用不会在重试时重复发生；
成员选择从“LLM 自由发挥”变成“硬约束 + 可解释评分 + Top-K 候选”。

![Python](https://img.shields.io/badge/python-3.10--3.12-3776AB)
![CAMEL](https://img.shields.io/badge/camel--ai-0.2.84-FF6F00)
![Tests](https://img.shields.io/badge/tests-256%20functions-2EA043)
![License](https://img.shields.io/badge/license-Apache--2.0-1F4E79)

> 上游 OWL 的原始 README 保留在 [README_owl.md](README_owl.md)；完整设计见 [EVOLUTION.md](EVOLUTION.md) 与 [`docs/`](docs)。

---

## 为什么需要这一层

OWL 把 Agent 装配、工具包和 UI 做得很薄，真正的调度能力来自 CAMEL 的 `Workforce`。但 `Workforce` 是**进程内**调度器：

- 任务队列、依赖图、assignee、并发计数、快照全部在 Python 内存里，进程退出即丢失；
- 工具调用直接执行 callable，没有幂等键、调用账本和副作用对账；
- 成员选择只依赖 Coordinator 对 worker description 的语义判断，没有权限、容量、预算和历史表现的确定性约束；
- `AllTasksCompletedEvent` 只说明“调度器认为都跑完了”，不构成验收证据。

这一层不 fork 内核，只在**外围**补齐执行真相：持久化状态机、安全检查点、崩溃恢复、工具账本、可解释选员。

## 三个能力

| 能力 | 做法 | 结果 |
|---|---|---|
| **Durable execution** | 五类安全检查点 + 单事务原子提交 + 租约与心跳 | 崩溃后从安全点继续，不重复已确认的工作 |
| **可控工具副作用** | canonical JSON 幂等键 + 三档策略 + 四类 reconciler | 不确定的副作用停在审批，而不是盲目重试 |
| **自适应组队** | 硬约束过滤 + 版本化评分 + Top-K 候选域 | 每次分配可解释，LLM 无法越界选人 |

## 架构

```mermaid
flowchart TB
    subgraph EXEC["执行面 · CAMEL / OWL"]
        A[ChatAgent] --- B[Task / Workforce]
        B --- C[TaskChannel]
    end
    subgraph CTRL["控制面 · owl/evolution"]
        D[domain<br/>7 类状态机]
        E[persistence<br/>原子提交 / UoW]
        F[camel_adapter<br/>callback · CP1–CP5 · 恢复]
        G[tools<br/>账本 · reconciler · 沙箱]
        H[registry + assignment<br/>评分 · Top-K 候选域]
    end
    B -- "WorkforceCallback → 不可变 Fact" --> F
    F -- "TransitionCommand" --> E
    E --> D
    G -- "tool ledger" --> E
    H -- "candidate scope / 授权" --> B
    E --> DB[(SQLite<br/>WAL · 34 张表)]
```

设计约束：

1. **不 fork 内核**：不改 CAMEL 安装包，数据库模型也不渗进 CAMEL，适配层只做双向映射。
2. **不序列化运行对象**：`Workforce`/`ChatAgent`/model client/event loop 无法可靠反序列化，恢复时按 `WorkerSpec` **重建**。
3. **只在安全点恢复**：不做 token 级恢复，任何“执行到一半”的中间态都显式建模为 `UNKNOWN`。
4. **控制面持有真相**：Workforce 的内存是执行缓存，数据库投影才是系统记录。

## 快速开始

不需要 LLM，也不需要 API Key——下面的示例只跑控制面本身（建库 → 原子提交 → 命令重放 → 重开库读取）：

```bash
git clone https://github.com/wwddyy1231/owl-evolution.git
cd owl-evolution
uv sync --python 3.12          # 或 pip install -e .
python examples/evolution_quickstart.py
```

实际输出：

```text
database   : .owl-evolution\quickstart.db
schema     : v5
committed  : run_v=1 event=77035bb9 checkpoint=911d0708
replayed   : already_applied=True (same payload hash)
rows       : {'runs': 1, 'durable_tasks': 1, 'execution_events': 1, 'checkpoints': 1, 'command_receipts': 1}
after reopen: task=READY failure_count=0
```

这一个提交里同时写入了 Run 投影、Task 投影、事件、checkpoint 和 command receipt；重复提交同一命令返回 `already_applied`，不会产生第二条事件。

跑测试（需要额外安装 `pytest`）：

```bash
pip install pytest pytest-timeout
python -m pytest tests/evolution -q
```

## 和上游的关系

| | 上游 OWL / CAMEL | 本仓库 |
|---|---|---|
| 任务状态 | 内存中的 pending / completed / assignees | SQLite 投影 + append-only 事件 + checkpoint |
| 崩溃恢复 | 仅内存快照，进程退出即失效 | 租约 + 心跳 + UNKNOWN 分级 + 工具对账 |
| 工具调用 | 直接执行 callable | 幂等键 + 调用账本 + reconciler + 受控执行器 |
| 成员选择 | Coordinator 语义判断 | 硬过滤 → 版本化评分 → Top-K 候选域 |
| 代码改动方式 | — | 不改内核：callback、受保护 hook、工具包装器 |

## 落库了什么

五类安全检查点（另有 `MANUAL_PAUSE` / `APPROVAL_WAIT` / `RUN_TERMINAL`）：

| 检查点 | 触发位置 | 落库内容 |
|---|---|---|
| `DECOMPOSITION_COMMITTED` | 任务分解完成后 | 任务图、依赖边、child 初态、DAG 校验 |
| `BEFORE_DISPATCH` | 任务投递前 | assignee、新 attempt、候选与评分决策 |
| `WORKER_RESULT_RECORDED` | worker 返回 channel **之前** | 原始结果 + hash、attempt 终态、工具汇总、artifacts |
| `RECOVERY_APPLIED` | 恢复策略应用后 | 策略、新任务图 / 成员 / attempt |
| `COMPOSITION_COMMITTED` | 父任务 compose 后 | child result hash 列表、父结果 |

| 指标 | 数值 |
|---|---|
| 控制面代码 | 13,390 行 / 55 个模块（`owl/evolution/`） |
| 测试 | 18 个模块 / 256 个测试函数 / 7,687 行 |
| 数据库 | 5 个 migration / 34 张表 / 11 个索引 |
| 状态机 | 7 类实体（Run/Task/Attempt/Tool/Approval/Worker/RegistryWorker） |
| 恢复策略覆盖 | retry / replan / reassign / decompose / create_worker 全链路契约测试 |

## 目录结构

```text
owl/evolution/
├─ domain/          # 枚举、领域模型、状态机与完成判定
├─ persistence/     # SQLite 连接、UoW、原子提交、repository、migrations 001–005
├─ camel_adapter/   # callback → fact → checkpoint → 重建（workforce/worker/recovery）
├─ tools/           # 幂等键、账本、reconciler、受控执行器
├─ registry/        # WorkerSpec 版本化、容量预留、drain、指标
├─ assignment/      # 候选集、授权 TTL、guard、原子派发
├─ adaptive/        # 需求分析、组队规划
└─ metrics/         # 采集、聚合、评分、快照
examples/evolution_quickstart.py
tests/evolution/    # 17 个单元模块 + 1 个集成模块
docs/               # 源码审计、总体设计、持久化、数据库、路线图、设计评审
```

## 非目标与已知限制

- 不承诺任意第三方副作用的 exactly-once：统一 at-least-once + 幂等 + 对账 + 人工审批。
- 不做 token 级恢复、跨机器迁移、分布式选主；单进程 + SQLite 单写者。
- CAMEL 的受保护 hook 不是稳定公共 API：升级必须重跑契约测试，失败则拒绝升级，不提供“非 durable 降级运行”。
- 动态建员的语义能力仍由 LLM 辅助判断；硬约束只保证安全边界，不保证质量最优。
- 目前只提供程序化 API，CLI 与 Gradio 控制台（roadmap T12–T13）尚未接入。

## 文档

| 文档 | 内容 |
|---|---|
| [EVOLUTION.md](EVOLUTION.md) | 项目总览：机制、检查点、恢复流程、目录与测试 |
| [docs/source-audit.md](docs/source-audit.md) | OWL / CAMEL v0.2.84 源码审计：能复用什么、缺什么 |
| [docs/development-design.md](docs/development-design.md) | 总体架构、控制面 / 执行面边界 |
| [docs/durable-execution-design.md](docs/durable-execution-design.md) | 状态机、安全检查点、UNKNOWN 分类、崩溃决策表 |
| [docs/database-design.md](docs/database-design.md) | 表结构、事务边界、租约、checkpoint 一致性校验 |
| [docs/adaptive-workforce-design.md](docs/adaptive-workforce-design.md) | WorkerSpec、硬过滤、评分公式、Top-K 强约束 |
| [docs/implementation-roadmap.md](docs/implementation-roadmap.md) | T0–T13 落地顺序与验收标准 |
| [docs/design-review-report.md](docs/design-review-report.md) | 设计评审：原子性、CP3 位置、Top-K 绕过、沙箱 |

## 许可证与致谢

基于 [OWL](https://github.com/camel-ai/owl) 与 [CAMEL-AI](https://github.com/camel-ai/camel)（均为 Apache-2.0）构建，沿用其许可证（见 [`LICENSE`](LICENSE)）与引用信息（见 [`CITATION.cff`](CITATION.cff)）。
上游能力归原作者所有；`owl/evolution/` 为在其之上的二次开发。
