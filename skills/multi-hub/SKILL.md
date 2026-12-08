---
name: multi-hub
description: 用本机 Multi Hub 调度 Codex、Claude Code、DSH 和 Antigravity 处理复杂任务。适合需要独立提案、证据验证、逐项表决、机主签发及多分支交付的任务，也可查看、审阅和接管已有运行。
---

# Multi Hub

从当前克隆目录运行 `python -B -m multi_hub <子命令>`。先在当前项目或技能的实际所在目录查找同时包含 `multi_hub/` 和 `config.example.json` 的安装根目录。复制安装时可用 `MULTI_HUB_CONFIG` 指向克隆目录内的配置文件。使用 MCP 前核对它指向同一个 Hub。完整参数见仓库 README 和各子命令的 `--help`。

## 入口

当前客户端已加载 `hub_*` MCP 工具时优先用 MCP。其余情况使用 CLI。启动、查询和接管都沿用同一份平台配置。

| 操作 | MCP | CLI 子命令 |
| --- | --- | --- |
| 检查环境 | `hub_preflight` | `env` |
| 启动或复用服务 | `hub_up` | `up` |
| 创建运行 | `hub_create` | `create` |
| 查找、读状态、导出报告 | `hub_list`、`hub_status`、`hub_report` | `list`、`status RUN --json`、`report RUN` |
| 追加机主说明或更新目标 | `hub_message` | `message RUN` |
| 安全暂停、继续、取消 | `hub_control` | `pause RUN`、`resume RUN`、`cancel RUN` |
| 中断在途轮次或派发、重试失败席位 | `hub_interrupt` | 使用看板；重试席位可用 `retry-hub` |
| 比较候选或交付 | `hub_compare` | `compare RUN --stage docket` 或 `--stage delivery` |
| 准备签发 | `hub_prepare_approval`（兼容别名 `hub_approve`） | 在看板核对待签发版本 |
| 重试子任务或分支 | `hub_retry_branch` | `retry-branch RUN SCOPE` |
| 记录机主选中的交付 | `hub_select_branch` | `select-branch RUN SCOPE --sha256 HASH` |

## 创建和接管

- 对新任务先判断是否值得多席协作。强顺序依赖、单一小模块改动、分支必须写同一份且无法隔离的外部状态，若同时占两项，先向机主说明单代理处理的取舍，按其选择继续。需多轮交锋和分叉实施时用 `standard`。开放选型只需独立初稿和一轮核验时可用 `fast_select`。
- 先自检用户指定的线路，再启动或复用服务。常用配置有 `mock`（离线）、`official`（官方 DeepSeek）、`hybrid`、`hybrid-agy` 和 `radeon`。按任务需要选择席位、子任务和审核线路。关键线路未就绪时说明缺口，沿用机主已经授权的替代线路。
- 运行目录取用户指定的项目绝对路径，未指定时用当前任务的项目目录。保留原题、硬约束和验收条件，`goal` 写需要探索的问题。项目 `reference/` 只放本任务获准共享的资料。运行记录、交锋及交付落在 `<project_dir>/multi-hub-runs/<run_id>/`。创建后回报运行 ID、实际线路、讨论档、预算、看板和 `discussion.md`。
- MCP 创建参数用 `project_dir`、`task` 或 `task_file`、`profile`、`hubs`、`seat_routes`、`sub_route`、`review_route`、`branch_sub_routes`、`goal`、`acceptance`、`constraints`、`preferences`。CLI 对应用 `create --project-dir <项目> --workflow branched --task-file <文件>` 或 `--task <正文>`，按需附 `--profile`、`--hub`、`--seat A=线路`、`--sub-route`、`--review-route`、`--goal`、`--acceptance`、`--constraint`、`--preference`。席位、验收项与硬约束参数可重复传入。
- `execution_policy`、`deliberation_mode`、`blind_deliberation`、`max_hub_rounds`、`adaptive_no_progress_rounds`、`first_draft_deadline_seconds`、`budget_max_total_tokens`、`budget_scope` 可按任务覆盖，CLI 用 `--limit key=value`。沿用配置默认的无 token 硬预算，机主指定时才设 `budget_max_total_tokens`。分叉默认统计各角色已计量 token，预算按 70% 预警、90% 软暂停、超限收口处理。
- 接管时先查 `list`、状态和报告，核对阶段、已有会话和原派发。暂停、继续、恢复都沿用原运行。软暂停时读 `recent_events`，按实际原因决定补指令、恢复或介入。旧运行可用 `export-discussion RUN --project-dir <项目>` 补导出讨论记录。

## 交锋和验收

1. **独立探索与验证。** 各席独立提交初稿，收到同行结论后用本席工具或 `task_request` 核验会影响取舍的争议。鼓励提出可验证的替代方案和反例。引用平台登记的证据与候选版本。分叉默认使用盲标和每席独立的表决顺序，模型应使用发给它的候选 ID。按席位提示用 `evidence_cli.py` 的 `search` 或 `visit` 读取授权快照，也可用 `request_evidence`。可附 `confidence`（0–100）和 `basis`（`verified_evidence`、`inference`、`tradeoff_preference`）。仅版本绑定的验证证据可排除违反明确硬约束的方案。
2. **给机主看完整卷宗。** 展示共识、冲突备选、已挂载的共用任务、分歧分支、待确认项和排除原因。分歧附逐席表决、关键证据和未验证依赖风险。预算允许且机主需要对比时，可用 AB/BA 换序比较辅助判断。缺票和单纯弃权列为待确认，以平台实际提供的可试做范围供机主选择。
3. **由机主签发。** MCP 两个签发入口仅预检。正式签发由机主在看板操作，或自行运行 `approve RUN --plan ID --version N --sha256 HASH --branch BRANCH`。多分支重复 `--branch`，只签共识用 `--common-only`。区分批准范围和事后选用交付。按原批准版本与分支隔离实施，共用产物须经核验才能供下游使用。
4. **跟进实施和交付。** 子任务可走 ADMS 或已配置的直连线路。`tooling.mode` 控制子任务权限，`tooling.hub_mode` 控制中枢，未指定时中枢最高使用 `workspace`，审核席只读。审核依据签发方案、实际工件与检查回执。确定性检查失败可直接驳回，能力缺口可按实际配置提前接力。核对 `delivery.scopes`、项目内 `branches/DELIVERY.json` 与工件 SHA‑256，逐个报告成功、部分交付、失败和阻塞。
5. **定向恢复和最终选用。** 失败子任务用 `retry-branch RUN SCOPE --task TASK_ID` 重试。中断派发用同一范围续跑。按情况选择 `retry_failed`、`review_only` 或 `rerun_scope`。多条路径都交付时保留各自结果，可用只读 `delivery` 比较。机主确定采用哪份后，再通过看板或 `hub_select_branch` 记录 `scope` 和 `result_sha256`。
