# Multi Hub

本机多中枢协作平台。各席独立提案，用证据核验争议，再逐项表决。机主签发共识和要试做的分支后，平台分别派发、审校和交付。运行历史保存在本机，界面默认监听 `127.0.0.1:8787`。

## 从克隆目录启动

需要 Python 3.10 或更新版本。在克隆目录执行以下命令。离线演示使用内置 ADMS 运行代码，无需安装模型客户端或配置 API Key。

```powershell
python -m pip install -r requirements.txt
python -B -m multi_hub up
python -B -m multi_hub create --profile mock --workflow branched --task-file tests/fixtures/collaboration.md
```

打开 [本地看板](http://127.0.0.1:8787)，查看卷宗并签发，或运行 `python -B -m multi_hub status <运行ID>` 查询。退出看板后，后台继续运行。用 `python -B -m multi_hub down` 停止后台服务。

Windows x64 可以运行 `python -B desktop/build.py` 构建桌面窗口。它需要 Windows .NET Framework 编译器和 WebView2 Runtime，构建时从 NuGet 获取 WebView2 SDK。构建后打开 `desktop/bin/MultiHub.exe`，可自行给它创建桌面快捷方式。窗口和 CLI 共用配置及历史记录。

## 配置自己的模型

将 `config.example.json` 复制为 `config.json`，再按需修改。平台按命令行 `--config`、`MULTI_HUB_CONFIG`、当前目录 `config.json`、示例配置的顺序选取配置。本机配置文件由 Git 忽略。使用前运行 `python -B -m multi_hub env` 查看适配器和已有线路的预检结果。修改凭据或进程环境后，关闭后台再从新终端启动。

| 连接方式 | 配置 |
| --- | --- |
| Codex CLI | 安装并登录 Codex CLI。Hub 复用本机认证，读取 `$CODEX_HOME/models_cache.json` 或用户目录下的 `.codex/models_cache.json`。 |
| Claude Code | 安装并登录 Claude Code。用 `claude-local` 走当前 CLI 配置，或在 `routes` 里指定 CLI 支持的模型。 |
| DSH | 安装 DeepSeek Harness 与 Node.js。Hub 可以查找常见的 npm 安装，也支持设置 `dsh.root`、`dsh.bin` 和 `dsh.home`。 |
| Antigravity | 安装并登录 Antigravity CLI。Hub 用 `agy models` 读取当前账户的模型与推理档。 |

DSH 的 DeepSeek 官方线路从 `DEEPSEEK_API_KEY` 获得 API Key。Claude Code 转接 DeepSeek 的 `claude-deepseek` 线路也使用此变量。可以在启动 Hub 的终端设置变量，或在系统的用户环境变量里配置。Windows PowerShell 中可用下面的方式输入 Key，输入过程不回显。

```powershell
$env:DEEPSEEK_API_KEY = [System.Net.NetworkCredential]::new('', (Read-Host 'DeepSeek API Key' -AsSecureString)).Password
python -B -m multi_hub up
```

其他云服务可通过 DSH 配置。例如把下面的 provider 加到实际使用的 DSH profile，或按 DSH 文档配置为机器级 provider。将示例地址、模型和环境变量名替换为服务商给出的值。Key 放进对应环境变量，或者通过 DSH 的模型设置保存。已有 provider 配置时请合并保留。

```yaml
- id: llm-pi-ai
  config:
    providers:
      my-gateway:
        apiKeyEnv: GATEWAY_API_KEY
        api: openai-completions
        baseURL: https://gateway.example/v1
        models:
          - id: my-model
```

[DeepSeek Harness 的供应商配置说明](https://github.com/deepseek-ai/deepseek-harness/blob/master/docs/user/guide/providers.md)

只装 DSH 时可以用 `--profile official` 让中枢、子任务和独立审核都使用 DeepSeek。需要混用客户端时按自己的环境设置 `profiles`。如果已配置专门的子任务审核模型，可打开 `review.pipeline.enabled`，再选择 AGY Neon 或 Codex Astra。示例配置默认使用当前 profile 的审核线路。

## 探测模型和选择席位

在新建任务面板点击 **刷新模型目录**，或运行 `python -B -m multi_hub models --refresh`。Codex、Antigravity 和 DSH 的探测沿用本机已配置的 CLI、模型缓存和 DSH patch，读取目录时不提交推理请求。DSH 读取当前 profile（默认 `headless`）和 DSH home 的共享 patch。若模型只加在 `web` profile，需要把 provider 配给 Hub 实际使用的 profile。Claude Code 使用 CLI 默认模型或手工添加的线路，Hub 不枚举它的账户模型清单。

探测到的模型可在看板作为席位选择，也可以传给 `--seat`。例如 `--seat A=catalog:dsh:my-gateway/my-model`。供应商相同模型名会保留各自线路。要让已发现的模型承担执行任务，也可以指定 `--sub-route catalog:dsh:my-gateway/my-model`。模型出现在目录里表示已找到配置。凭据是否有效、余额和限流以供应商实际响应为准。

如需安装随库提供的 [multi-hub 技能](skills/multi-hub/SKILL.md)，将该技能目录链接到客户端的技能目录。若是复制安装，可用 `MULTI_HUB_CONFIG` 指向克隆目录里的 `config.json`。客户端支持 MCP 时，可在该客户端注册本地 stdio 服务，在克隆目录运行 `python -B -m multi_hub.mcp_server`。使用绝对配置路径时，通过 `--config` 或进程环境传入。

## 签发、返修与重议

签发前，平台检查目标、输出归属、依赖和可观察的验收项，并给出带摘要的交接预览。待补细节的任务及其下游暂缓，独立任务继续派发。局部补签保留其他任务原来的签发记录。

分支联合验收失败时，平台保存工件、命令和回执。看板支持复测、定向返修和二期重议。可以给相应的审核线路声明 `review_capabilities: ["branch_attribution"]`，让模型提出返修范围和结构化诊断探针。探针在隔离副本复验，正式交付沿用冻结的 `stage: "delivery"` 验收。机主可以在 `review.probe_runners` 注册固定命令的探针执行器。

二期重议沿签发依赖传播变更，将受影响的旧工件绑定到验证任务或具名验证器。下游等待验证通过，最终验收覆盖旧工件、二期改动和公共集成。沿用 `decision_key` 的议题会保留原票、改票理由及相关证据。

默认的分支执行策略为 `adaptive`。工具调用和累计 token 用量用于记录，阶段持续满 15 分钟时在时间线提示并继续运行。用 `--limit long_running_warning_seconds=900` 配置提示阈值。

## 4. CLI

所有命令都接受 `--config` / `--data-dir` / `--url`；服务地址默认从数据目录的 `multi_hub.pid` 读取。

| 命令 | 作用 |
| --- | --- |
| `up` | 启动分离的后台服务，等健康检查通过后打印 PID/URL/ready |
| `serve` | 前台运行（调试用；Ctrl+C 停止） |
| `down` | 停止后台服务 |
| `create --task-file F --profile P` | 提交任务并启动运行；`--constraint/--preference/--limit/--idempotency-key` |
| `list` | 运行列表 |
| `status RUN` | 阶段、各席路由与会话、候选、方案、批准、派发、用量、正式交付 |
| `watch RUN [--after N]` | 跟随 SSE 事件流，断线可从游标续读 |
| `pause` / `resume` / `cancel RUN` | 安全暂停 / 续跑 / 取消 |
| `approve RUN --plan ID --version N --sha256 H --branch BRANCH` | 签发共识及所选分支，可重复写 `--branch`，只执行共识用 `--common-only` |
| `approve RUN … --preview` / `approve RUN … --handoff-sha256 H` | 查看交接清单，或签发对应的清单版本 |
| `supplement-handoff RUN --task ID --parent-sha256 H --clarification TEXT` | 补签一个待完善的任务 |
| `retry-branch RUN SCOPE [--task TASK_ID]` | 重试该范围中的失败 ADMS 任务，或继续已中断的原派发 |
| `select-branch RUN SCOPE --sha256 H` | 用验收结果哈希记录机主最终选型 |
| `message RUN --text "..." [--constraint "..."]` | 机主追加指令或补充事实 |
| `evidence RUN EV_ID` | 读一条证据 |
| `report RUN [--out FILE]` | 生成可追溯清单（会话、候选版本、方案、批准、证据、派发、用量、关键事件） |
| `retry-hub RUN HUB` | 把 failed / timeout / unavailable 的席位放回复试（必要时补一轮额度） |
| `confirm-dispatch RUN KEY --launched\|--not-launched` | 对"是否真的启动过"给出操作员结论 |
| `env` | 打印解释器、DSH、ad-multi-sys 盘点 |

退出码：`0` 成功；`1` 运行期错误（含 HTTP 4xx/5xx）；`2` 用法或配置错误；`130` Ctrl+C。

---

## 5. 看板

服务启动后打开 `http://127.0.0.1:8787`（默认端口见配置 `http.port`）。

- 左侧运行列表，右侧中枢泳道（状态、轮次、待发/已送阅/已处理/跳过、会话 ID、工作区、路由）。
- 五个页签：事件时间轴、候选与方案、证据、子派发、用量与投递。
- 事件流用 `EventSource` 同类语义手写实现：每条事件按 `event_id` 去重，断线后带游标 `?after=` 重连，只补读增量。
- 审批按钮只在 `awaiting_approval` 且 `approval_ready` 时可用，点击会显示将要批准的 `plan_id / version / sha256`。
- 派发处于 `uncertain` 时，表格里直接给出"确认已启动 / 确认未启动"两个按钮。
- 每个席位显示**实时进度**：`排队 / 等待模型 / 等待工具 / 已结束`，附步数、工具调用次数与最近工具；子派发显示旧系统 `multi_progress` 的同类字段。
- 运行中的席位带"中断本轮"按钮，运行中的派发带"中断"按钮；中断后该轮/该派发按未完成处理，席位保持可用。
- 写入类操作需要操作端凭据（`data/operator.token`）：CLI 自动带，看板由服务端注入同源 meta；其他来源的写请求返回 401。

---

## 6. 配置

`config.example.json` 是完整示例。关键两节：

**routes**（写清 `adapter`、`provider`、`model` 和可选推理档）：`mock` / `official-flash-high` / `official-flash-max` / `radeon-flash`。
**profiles**（把 `hub`、`sub`、`checker` 三个角色映射到 route）：`mock` / `official` / `mixed` / `radeon`。

运行设置（`defaults`，可被 `--limit k=v` 覆盖）。初稿截止、单轮时限、无进展上限和 token 预算适用于显式选择的固定策略。自适应策略按状态提示。

| 键 | 默认 | 含义 |
| --- | --- | --- |
| `hubs` | `["A","B","C"]` | 席位 ID 列表（数据用 `hub_id`，已为多席位预留） |
| `first_draft_deadline_seconds` | 90 | 初稿截止；到点即开放证据交换 |
| `turn_timeout_seconds` | 240 | 单轮中枢超时 |
| `max_hub_rounds` | 4 | 单席最多参与的轮次，超出后把剩余消息标注 `round_limit` 停放 |
| `max_plan_versions` | 3 | 一个运行最多生成几个方案版本；到顶后不再因候选修订而重综合 |
| `max_format_retries` | 2 | 输出不合契约时的格式修正次数上限 |
| `stall_seconds` | 900 | 无进展上限 |
| `budget_max_total_tokens` | `null` | 总 token 上限 |
| `execution_wait_seconds` | 1800 | 正式执行任务时限 |
| `long_running_warning_seconds` | 900 | 自适应阶段的耗时提示阈值，单位为秒 |
| `idle_warning_seconds` | 300 | 派发空闲超过该秒数时发**告警**（不中断） |
| `repeat_tool_warning` | 3 | 连续重复同一工具的告警阈值（不中断） |

`verifiers` 是确定性验证器列表：`{"name","argv","cwd","timeout_seconds","blocking"}`。方案候选生成时会按顺序执行；`blocking: true` 的验证器失败会让 `approval_ready=false`，批准接口直接拒绝。

**`tooling`**（项目级工具与权限，中枢与执行型 sub 共用）：

```json
"tooling": {"mode": "workspace", "hub_disable_tools": [], "declare": true}
```

`mode` 取 `full` / `workspace` / `readonly`，分别映射到 `DSH_PERMISSION_MODE=danger-full-access` / `workspace-write` / `read-only`。
中枢可以用 `tooling.hub_mode` 单独设置，checker 的独立审查固定只读。`declare=true` 时，中枢提示与派发任务里都会写明实际生效的权限档、工作区与常用解释器，避免模型对着不存在的工具反复试错。

Windows 使用独立安装的 Codex CLI 时，可填写 `codex.bin` 的绝对路径并设置 `codex.standalone` 为 `true`。Hub 用独立 CLI 的沙箱启动子进程，并沿用上面的权限档。桌面 MSIX 的二进制使用默认配置。

**`review`**（checker 独立审卷）：

```json
"review": {"enabled": true, "timeout_seconds": 240, "mock_verdict": null}
```

审查输入只含：原题、硬约束、**绑定到来源**的验收项、平台自己算的产物哈希、确定性检查的 exit/stdout；
中枢自己的论证不会进入审查提示。每次审查把完整提示写到 `runs/<id>/reviews/<request_key>.prompt.txt`，
结论只取 `pass / reject / incomplete`，`incomplete` 不算通过。`mock_verdict` 仅供离线用例强制某种结论。

`adms.mock_route` 是离线验收时给旧系统 lint 用的已配置路由（`mock` 子任务会声明它但 `adapter=mock`，不发起任何模型调用）。

**`down` 的语义**：只终止服务进程本身，不会连带杀掉在途的 ADMS 派发与中枢子进程——
按计划要求，已启动的单项派发允许按既定边界收尾。再次 `up` 时按请求键 + jobs 哈希对账：
能收到结果的直接回收，监管进程已经消失且没有 `summary.json` 的记为失败并写明原因，
无法证明是否启动过的停在 `uncertain` 等操作员确认。

---

## 7. 数据布局

在看板的「任务工作目录」填写项目文件夹。CLI 使用 `create --project-dir <文件夹>`。只提供现有任务文件时，使用任务文件的父目录。新运行的席位、子任务、讨论和签批交付都存进项目下的 `multi-hub-runs/<run_id>/`，任务原始文件由项目自行管理。

从项目里的 `discussion.md` 查看交锋、表决、签发及交付。`discussion.json` 保存候选原文、版本和完整结构化信息。分支模式的正式工件在 `branches/<范围>/published/` 下按签发的相对路径保存，`branches/APPROVAL.json` 与 `branches/DELIVERY.json` 记录签发和交付状态。旧模式沿用 `published/<approval_id>/`。

旧运行的会话路径保持在原处。用 `python -B -m multi_hub export-discussion RUN --config .\config.json --project-dir <文件夹>` 把旧运行的讨论记录复制进项目。命令沿用原运行的审批、证据与交付状态。

```text
data/                                  # data_dir，不入版本库
  multi_hub.sqlite3                    # 全部业务状态（WAL）
  multi_hub.pid                        # 服务 PID / URL
  logs/service.{log,stdout,stderr}.log # 服务与 HTTP 日志
  runs/<run_id>/                      # 旧运行及未指定项目的接口任务

<任务工作目录>/multi-hub-runs/<run_id>/
    discussion.md                      # 讨论记录和发布文件链接
    discussion.json                    # 消息、证据、方案及签批的结构化记录
    task.json                          # 原题、约束、角色、限制、题面哈希
    logs/prompts/<turn_id>.prompt.txt   # 每轮输入快照（可复现投递内容）
    patches/                            # 每路由一份 headless patch
    hubs/<H>/                           # 该席的中枢会话工作区
    hubs/<H>/adms/                      # 该席的 ad-multi-sys 项目（独立 main/）
    branches/APPROVAL.json              # 签发范围与哈希
    branches/DELIVERY.json              # 共用包和各分支的验收状态
    branches/<scope>/adms/              # 每个执行包的独立 ADMS 项目
    branches/<scope>/published/         # 通过审查的文件
    integration/adms/                   # 机主批准后的唯一整合项目
    integration/APPROVAL.md             # 签批计划记录
    published/<approval_id>/            # 按已提交清单公开的整组工件
    evidence/                           # 引用的不可变证据副本
    verification/<name>.log             # 验证器输出
```

SQLite 表：`runs`、`hubs`、`turns`、`events`、`inbox`、`deliveries`、`proposals`、`evidence`、`dispatches`、`plans`、`approvals`、`idempotency`、`counters`。

---

## 8. 协议要点

**阶段**：`created → exploring → exchanging → awaiting_approval → executing → completed`，另有 `failed` / `cancelled`。

**中枢输出**：一个 JSON 对象 `{"actions":[...]}`，`kind` 取 `proposal / revision / challenge / evidence / task_request / resolution / synthesize / no_new_findings`。平台先做字段校验；结构不符时留原文并按 `max_format_retries` 发起格式修正，耗尽则该轮失败。模型在正文里写"已批准/已验证"不改变任何状态。

**初稿隔离**：探索期中枢只收到题面与自己的记录，消息先落库不发收件记录；进入交换时 `open_deliveries` 才一次性放出。

**剪枝（每收件人）**：按直接收件人、主题订阅、引文关系选卡片；跳过已处理的重复（相同证据+目标版本+适用条件）、无进展报告和纯铺陈；会改判的反例、硬约束变化和易被误读的数值即使很长也保留原限定语、数值、单位和检查状态；长日志只给标题与 ID，按 ID 回查。每次决定都写进 `pruning` 事件，并分别记 `full_chars` 与 `delivered_chars`。

**消息去重**：`inbox(run_id, dedupe_key)` 唯一索引，键为 `<HUB>-r<轮次>:<动作序号>`，轮次重试不会重复创建。

**批准**：绑定 `run_id + plan_id + version + plan_sha256`。可以选任一有效的并列计划。版本过期、哈希不符或当前证据证明违反硬约束时，拒绝批准。
若某个席位在方案生成之后又修订了被引用的候选，方案立即标为 `stale`、阶段退回 `exchanging` 重新综合（受 `max_plan_versions` 限制，到顶后保留该版本并在事件里说明，由机主定夺）。

**执行和恢复**：批准时同一 SQLite 事务冻结签批版本及完整任务清单。每个相对目标归属于一个任务，一个任务可声明多个目标。恢复按签批清单补登记。原生回执按派发目录和作业哈希核对，无法唯一归属时记录待确认。

**交付**：独立 checker 提交与派发、签批和工件哈希绑定的逐项依据。平台复算整组暂存字节，按配置完成联合验收后提交 `delivery` 指针。看板和 `status RUN --json` 的 `delivery` 显示正式工件，过程工件保存在作业目录。单文件交付保留原 `integration/` 路径镜像。

**联合验收**：机主配置 `verifiers` 条目时，可用 `stage: "delivery"` 声明整组验证器。综合方案在 `joint_verifiers` 列出名称后，签批会冻结这些配置。验证器在暂存目录运行，环境变量 `MULTI_HUB_DELIVERY_MANIFEST` 指向含所有工件的 JSON。退出码非零会阻止完成，并在运行记录中留下原因。
离线 profile 没有真实 worker 产出内容，此时由平台按批准版本填充产物，并显式记为 `verified_by=checks`。

**子任务回传**：中枢的 `task_request` 派发由调度器持续轮询；终态后按原生 `summary.json` 的 `counts` / `review_approved` / 产物哈希
生成证据。等效验证请求共享派发，结论定向返回请求及相关席位。反例结案引用对应版本已经独立核实的反证。

**故障**：单席超时/无效 JSON/路由不可用只降级该席，另两席继续；看板与日志明确标注 `timeout / failed / unavailable` 及原因。预算或停滞命中时列出受影响席位与缺失项。
降级席位可用 `retry-hub` 放回复试；若该席已用满轮次额度，复试会补发一轮并在 `hub_retry` 事件里记 `extra_round_granted`。
方案结构不合法（例如两个任务抢同一个目标文件）只会驳回那一次 `synthesize` 动作，不会打死席位。

**恢复**：重启后重读 SQLite，把停在 `running` 的轮次标 `interrupted` 并把"已送阅未处理"的消息放回队列；子派发按请求键 + jobs 哈希对账，已验收结果直接回收；无法证明是否启动过的派发停在 `uncertain`，等操作员 `confirm-dispatch`。

---

## 9. 测试

```powershell
python -B -m unittest discover -s tests
```

覆盖：协议校验与哈希、SQLite 事务/迁移/幂等、剪枝规则与账本、A02 并发与初稿隔离、A03 反例→修订→综合、A04 真实 ADMS 派发正反两例、A05 批准门与验证器阻塞、A06 HTTP + SSE 补读、A07 暂停边界与重启对账、A08 三席故障隔离、A09 零供应商调用。

---

## 10. 已知边界

- `tooling.mode` 设置子任务权限。中枢使用独立的 `tooling.hub_mode`，留空时沿用项目权限并以 `workspace` 为上限。审核席固定只读。实际边界由各 CLI 的权限模式执行。
- Hub 直接启动的 DSH、Codex、Claude 和 Antigravity 按线路保留已知供应商凭据。自定义线路可用 `api_key_env` 指定所需变量名。原生 ADMS 的进程和凭据治理仍由其自身实现。
- `usage_by_role` 从 DSH 尝试日志和平台审查记录归集已有的输入、输出和缓存用量。缺失用量单列。`budget_max_total_tokens` 仍只覆盖中枢轮次的 input + output。
- 自动规则目前**只告警不中断**：连续重复同一工具（默认 3 次）或派发空闲超过 `idle_warning_seconds`（默认 300s）会写 `stall_warning` 事件，杀不杀由操作员决定。
- 逐轮会话 ID 从 schema v4 起才有；更早的轮次只能从 `hubs.session_id` 与该轮进度快照里追溯。
- 离线（`mock`）执行任务没有真实 worker 产出内容，交付清单由平台按批准版本生成、由 ADMS `checks` 独立核验，因此该次 `verified_by=checks`；真实线路的产物由真实 worker 产出。
- 单数据目录只允许一个调度器（`serve` 会检查 `multi_hub.pid`）。
- SSE 是单机内存循环读库实现，不做跨机分发；断线补读依赖 `events(event_id)` 单调自增。
- 席位数量和模型线路由运行配置指定。长期记忆、跨机器调度和原生 worker 外部副作用的严格一次执行仍有各自的验收边界。
