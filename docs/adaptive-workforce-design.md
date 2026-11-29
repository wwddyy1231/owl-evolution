# Adaptive Workforce 设计

## 1. 设计目标

在 CAMEL 当前基于 worker description/tool 信息的 Coordinator 分配前，增加确定性能力与权限过滤和可解释的历史评分；最终仍由 CAMEL Coordinator 处理任务语义匹配。团队调整复用 CAMEL `reassign/create_worker/add_single_agent_worker`，但由 Evolution 控制预算、上下文交接和安全 drain。

选择流水线固定为：

```text
硬规则过滤 → 历史表现评分 → Top-K 候选 → CAMEL Coordinator 语义决策
```

## 2. WorkerSpec

新增 `owl/evolution/workforce/specs.py`：

```text
WorkerSpec
├─ id, name, version, agent_type
├─ description, capabilities[], supported_task_types[]
├─ tools: ToolCapability[]
├─ model: ModelSpec
├─ cost: CostProfile
├─ concurrency: ConcurrencyPolicy
├─ permissions: PermissionPolicy
├─ runtime_factory_key
├─ cold_start_prior
└─ enabled, created_at, updated_at
```

### 2.1 字段定义

| 字段 | 说明 |
|---|---|
| `agent_type` | `planner/analyst/architect/implementer/tester/reviewer/integrator/acceptance/generalist` |
| `capabilities` | 标准标签，如 `python`, `repo_analysis`, `testing`, `web_research`；带 proficiency 0..1 |
| `tools` | tool name/version/policy/required permission |
| `supported_task_types` | 与 DurableTask.task_type 对应；支持 wildcard 但降低置信度 |
| `model` | platform/type/config profile/context limit；不存 API key |
| `cost` | input/output token 单价、固定工具成本、预算等级 |
| `concurrency` | `max_concurrency`、pool size、是否允许 clone |
| `permissions` | workspace read/write、network、command、路径 allowlist、审批要求 |
| `runtime_factory_key` | 指向白名单 Python factory，如 `software.python_implementer`，不保存 callable |
| `cold_start_prior` | 无历史数据时的基础质量/可靠性先验 |

`historical_performance` 不作为 WorkerSpec 内可编辑事实，而由 `worker_metrics` 关联查询，避免配置和统计混杂。

## 3. 注册中心

`WorkerRegistry` 提供：

- `register(spec)`：schema/version/工具存在性校验；
- `get(id, version)`；
- `list_enabled()`；
- `resolve_factory(spec)`：白名单 factory 构造 `ChatAgent`；
- `capability_snapshot(run_id)`：冻结本 Run 使用的 spec 版本；
- `validate_permissions(spec, task)`；
- `record_membership(run_id, spec, reason)`。

CAMEL worker description 由 spec 生成，格式稳定包含能力、工具、限制和成本等级。`CamelWorkforceFactory` 再调用真实 `Workforce.add_single_agent_worker(description, worker)`。

## 4. 硬规则过滤

`CandidateSelector.filter(task, specs, run_policy)` 按顺序淘汰：

1. spec disabled 或版本不可解析；
2. task type 不支持；
3. required capability/proficiency 不满足；
4. required tool 缺失；
5. permissions 不允许所需路径、网络或命令；
6. concurrency 已满或 worker 正在 draining；
7. 单任务/Run 剩余预算不足；
8. 模型上下文长度低于最低要求；
9. 明确的 conflict-of-interest，如 implementer 不能作为自身唯一 reviewer。

若无候选：优先选择允许的 generalist；仍无候选则请求 CAMEL `create_worker`，但必须先生成并验证临时 WorkerSpec，且受 team size/预算限制。不能跳过权限约束。

## 5. 历史表现评分

### 5.1 指标来源

全部来自持久事实：

- success：TaskAttempt 最终状态；
- quality：CAMEL quality score、Reviewer/Acceptance 结果；
- latency：attempt timestamps；
- cost：token usage × 冻结单价 + tool cost；
- retry：每 task attempt 数和 recovery 次数；
- reliability：UNKNOWN/tool unreconciled/timeout 比率；
- recency：事件时间衰减；
- task-type similarity：同 task_type/capability bucket 优先。

### 5.2 评分公式

各项归一化至 `[0,1]`，越高越好：

```text
score = 100 × (
    0.30 × success_rate_bayes
  + 0.25 × quality_norm
  + 0.15 × reliability
  + 0.10 × latency_score
  + 0.10 × cost_score
  + 0.10 × capability_fit
) × confidence_factor
```

定义：

- `success_rate_bayes=(successes + α×prior)/(attempts + α)`，首版 `α=5`。
- `quality_norm=mean(quality_score)/100`；缺失使用 prior。
- `reliability=1-(unknown+timeout)/attempts`。
- `latency_score=1/(1+p50_latency/target_latency)`。
- `cost_score=1/(1+avg_cost/target_cost)`。
- `capability_fit` 是 required capability 的加权覆盖率。
- `confidence_factor=0.7+0.3×min(1, attempts/20)`，防止小样本偶然第一。

权重是第一版可解释默认值，保存在 run config；不做机器学习训练。安全/权限不是评分项，而是硬过滤。

评分策略采用不可变版本：`ScoringPolicyVersion(version, weights, priors, formula_hash)`。每个 assignment decision 保存 policy version、各 WorkerSpec version、metrics watermark 和分项输入。调整权重/先验只能新建版本；旧 Run 继续使用冻结版本，历史评分不回写重算，除非显式生成离线对比报告。

### 5.3 冷启动

- 使用 role template 的 `cold_start_prior`，默认 success 0.65、quality 0.70、reliability 0.90。
- 同角色全局聚合作弱先验，不直接复制其他 worker 的个体成绩。
- 新 worker 置信系数较低，但保留 exploration：当 Top-1 与新候选分差小于 5 分，可按 10% 确定性 seed 选择新候选。
- 高风险任务禁用 exploration。

### 5.4 交给 CAMEL Coordinator

Selector 取 Top-K（默认 3），把以下内容写入候选 worker description/assignment context：

- spec 能力与工具；
- 硬约束验证结果；
- performance score 及分项；
- 当前并发和成本；
- 近期相关失败摘要。

随后复用 Workforce `_find_assignee()` 的 Coordinator 语义决策和 `_validate_assignments()`，但增加程序级候选 scope，不能只改 prompt。

### 5.5 CAMEL v0.2.84 的 Top-K 强约束实现

真实源码路径：

- `_find_assignee()`（`workforce.py:3809-3911`）从 `_get_valid_worker_ids()` 得到合法 ID，调用 `_call_coordinator_for_assignment()`，然后以 `_validate_assignments(assignments, valid_worker_ids)` 验证。
- `_call_coordinator_for_assignment()`（`:3541-3648`）通过 `_get_child_nodes_info()` 把 worker 信息写入 prompt。
- 无效或缺失分配会进入 `_handle_assignment_retry_and_fallback()` / `_handle_task_assignment_fallbacks()`（`:3700-3776`, `:3674-3698`），后者默认动态创建 worker。
- `_post_ready_tasks()`（`:4157-4215`）把最终 assignment 写入 `_assignees` 并发 callback。

`DurableWorkforce` 的实现路径：

1. override `_find_assignee(tasks)`，逐个 task 调用 selector 得到独立 `candidate_ids`，避免批次 union 让 A 任务选到只属于 B 的候选。
2. 用 `contextvars` 建立 `AssignmentScope(task_id, candidate_ids, decision_id)`。
3. override `_get_valid_worker_ids()`：scope 内返回 `super()` 结果与 `candidate_ids` 的交集。
4. override `_get_child_nodes_info()`：scope 内只序列化 candidate nodes，使非候选既不出现在 prompt，也不在合法 ID 集。
5. 调用 `await super()._find_assignee([task])`，继续复用 Coordinator、structured output、retry 和 dependency update。
6. 返回后做第二次程序验证：task id 必须匹配、assignee 必须在 candidate IDs、worker 仍 ACTIVE、权限/并发/预算未变化。验证失败不得 dispatch。
7. override `_handle_task_assignment_fallbacks()`：scope 内禁止父类直接创建未审查 worker。若策略允许动态建员，先由 registry 生成/验证临时 WorkerSpec，加入当前 candidate set 后再创建；否则返回可诊断的 no-candidate failure/approval。
8. `_post_task()` 在 CP2 transaction 中再次验证 decision id 和 candidate membership，防止选员后到投递前状态变化。

`REASSIGN` 在 CAMEL `_apply_recovery_strategy()` 中再次调用 `_find_assignee([task])`（`:1717`）；同一 override 自动生效。selector 必须显式排除 original assignee，除非没有替代且策略允许人工决定。

因此非候选 Agent 无法通过 prompt injection 被选择；即使 Coordinator 返回其 ID，也会被父类候选 valid IDs 和 adapter 最终验证双重拒绝。

## 6. 团队生命周期

`owl/evolution/workforce/lifecycle.py` 定义 run member 状态：

```text
PROPOSED → ACTIVE → DRAINING → REMOVED
                    └→ ACTIVE（取消移除）
ACTIVE → FAILED/QUARANTINED
```

### 6.1 Agent 新增

触发：无合格候选、持续技能不匹配、队列积压超过阈值，或 CAMEL 选择 `CREATE_WORKER`。

流程：

1. 从 task 生成所需能力，不让 LLM直接获得任意权限。
2. 选最近 role template，生成临时 spec 差异。
3. 校验工具/权限/模型/预算/team size。
4. 持久化 `run_workers(PROPOSED)`。
5. 若 Workforce 正在运行：自动 recovery 创建路径可由 CAMEL `_create_worker_node_for_task()` 执行；手工添加则先 `pause()`，再 `add_single_agent_worker()`。
6. callback/adapter 确认 worker created 后置 `ACTIVE`。

### 6.2 Agent 替换与任务重新分配

触发：task failure、低质量、超时、权限不符、worker quarantined。

流程：

1. 当前 attempt 结束为 `FAILED/UNKNOWN`；
2. 对 UNKNOWN tool 先 reconcile；
3. CAMEL recovery 使用 `REASSIGN`，Evolution 先提供过滤/评分后的候选；
4. 创建新 attempt，保留旧 attempt 历史；
5. 通过 context handoff 传递任务/依赖/失败/artifact，不复制整个旧 Agent memory。

### 6.3 Agent 移除

CAMEL v0.2.84 没有公开 `remove_worker()`。第一版采用安全 drain，不直接修改 `_children`：

1. `run_worker=DRAINING`；selector 不再给它新任务；
2. 等待其 active attempts 全部终止；
3. 如任务可中断，先 pause 后 reassign；不可中断工具必须等待或超时后 UNKNOWN；
4. 标记 `REMOVED`；当前 Workforce 实例中节点可保留但不再成为候选；
5. 下次 checkpoint rebuild 时不再注册该 worker。

这样避免直接操作 CAMEL 私有 `_children`。若必须立即释放资源，只能在 Workforce pause/stop 后重建新的 Workforce。

### 6.4 团队结构调整

首版只支持扁平专业 worker + coordinator/task agent，不自动构建嵌套 Workforce。结构调整限于 add、replace、drain 和 rebuild；这足以演示 Adaptive Workforce，同时避免个人项目承担复杂层级调度。

## 7. 上下文交接

`ContextHandoffBuilder` 输出结构化 handoff：

```text
- task goal / acceptance criteria / current content version
- dependency results and artifact hashes
- completed actions
- failed attempt summary and recovery reasoning
- successful tool ledger entries
- unresolved UNKNOWN operations
- repository revision and changed files
- permissions, budget, remaining retries
```

交接作为新 attempt `input_json` 和 Agent 首条上下文。禁止把旧 Agent 的整段聊天无筛选复制给新 Agent，以免 token 膨胀、错误传播和敏感信息泄露。

## 8. 第一版软件项目角色模板

| WorkerSpec | capabilities | tools/权限 | 并发 |
|---|---|---|---:|
| `software.planner.v1` | decomposition, acceptance | repo read | 1 |
| `software.repo_analyst.v1` | repo_analysis, dependency_mapping | repo read/search | 2 |
| `software.architect.v1` | architecture, api/data design | repo read | 1 |
| `software.python_impl.v1` | python, patching | workspace read/write, approved commands | 2 |
| `software.test.v1` | pytest, integration_test | read/write tests, run tests | 2 |
| `software.reviewer.v1` | code_review, security_basics | repo read, test results | 2 |
| `software.integrator.v1` | integration, conflict_resolution | workspace write with tighter approval | 1 |
| `software.acceptance.v1` | acceptance, traceability | repo read, run tests | 1 |

实现者和 reviewer 必须不同 run worker id。外部网络默认只给 analyst；文件写入只给 implementation/test/integrator。

## 9. 历史指标更新

attempt 终态后异步但同进程更新 aggregation：

- 按 `(worker_spec_id, worker_spec_version, task_type)` 聚合；
- 使用 event/attempt id 去重；
- quality 后补时可重算；
- UNKNOWN 最初计入 reliability penalty，reconcile 后修正；
- 统计窗口保留 lifetime + 最近 30 次，首版无需复杂时序数据库。

## 10. 安全与成本控制

- `max_team_size` 默认 8；动态 worker 默认最多 2 个。
- 每 Run token/cost/工具调用预算；超过阈值 pause 并审批。
- spec 权限只可收紧，LLM 不能自行扩大。
- quarantine 条件：连续 3 次相关失败、UNKNOWN 比率过高、权限违规。
- 动态 worker 的 tool allowlist 必须来自注册模板。

## 11. 测试与验收

### 单元测试

- 硬过滤对 capability/tool/permission/concurrency/budget 的每一规则。
- 评分公式、Bayesian prior、confidence 和 deterministic exploration。
- 冷启动、缺指标、异常值和零成本边界。
- lifecycle 的合法/非法转换。
- handoff 不包含 secret/无关聊天。

### 集成测试

- 三个 spec 中硬过滤掉无权限者，Top-K 顺序正确，Coordinator 只能从候选选择。
- worker 失败后 reassign 产生新 attempt 并保留旧上下文。
- dynamic worker 超过 team limit 被拒绝。
- draining worker 不再接新任务；in-flight 完成后 rebuild 时移除。
- 服务重启后 team membership/spec version 和 metrics 保持一致。
- 恶意 Coordinator 返回非候选但真实存在的 worker ID，必须被拒绝且不得进入 `_post_task()`。
- 不同 task 的 Top-K 不同，逐 task scope 不发生候选串用。
- fallback 建员没有通过 registry/权限检查时不得添加或分配。

### 验收标准

- 每次分配可解释：能输出过滤原因、各项评分和 Coordinator 最终选择。
- 至少演示一次因技能不匹配新增 worker、一次失败后替换 worker。
- 不销毁正在执行不可中断操作的 Agent。
- 历史表现确实影响候选排序，但无法绕过权限硬约束。

