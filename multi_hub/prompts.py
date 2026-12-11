"""Prompt construction for hub turns.

Two layers are deliberately kept separate (plan section 5.1):

* the platform chooses which *messages* a hub has not seen yet and sends only
  that delta on later turns;
* the hub's own DSH session keeps the provider-side conversation history.

So the first turn carries the stable header, the original task and the common
constraints; later turns carry a one-line header, the delta cards, and a short
contract reminder. ``stable_prefix`` is deterministic for a given run and hub so
the provider prefix stays cache-friendly across turns.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Sequence

ACTION_CONTRACT_START = """## 输出契约（必须遵守）

只输出一个 JSON 对象，前后不要有任何解释文字或 Markdown 围栏。结构：

{"actions": [ {"kind": "...", ...}, ... ]}

`kind` 只能是以下之一：

1. proposal —— 提交一条候选方案
   {"kind":"proposal","title":"...","approach":"...","assumptions":["关键假设"],
    "verification":"如何验证这条假设","evidence_ids":["ev-0001","proposal-A-01"],
    "confidence":80,"basis":"inference",
    "card":{"headline":"一句话结论","detail":"可选补充"}}
2. revision —— 修订自己的候选，或从其他席的具体版本派生一份署名分支
   {"kind":"revision","target":"proposal-A-01","target_version":1,"change_note":"为什么改",
    "title":"...","approach":"...","assumptions":["..."],"verification":"...",
    "evidence_ids":["..."],"carries_challenges":["chg_0001"],
    "confidence":85,"basis":"verified_evidence",
    "card":{"headline":"..."}}
   说明：仍适用于新版本的反例必须写进 `carries_challenges`；没写进去的反例会被标成
   orphaned（仍留档，但对新版本不成立，需要重新验证）。
3. challenge —— 反例/反驳，必须指向具体候选和当前版本
   {"kind":"challenge","target":"proposal-A-01","target_version":1,
    "claim":"具体错在哪","conditions":"在什么条件下才成立","changes_judgement":true,
    "evidence_ids":["ev-0002"],"requested_check":"希望复算什么","constraint_refs":[1],
    "confidence":85,"basis":"verified_evidence",
    "card":{"headline":"一句话反例"}}
   平台会给它分配 `chg_0001` 这样的编号，之后结案要按这个编号指。
   （注：`proposal` / `revision` / `challenge` 的 `confidence` 取 0..100，`basis` 取 `verified_evidence` | `inference` | `tradeoff_preference`；若选 `verified_evidence` 则 `evidence_ids` 不能为空，否则平台自动降级为 `inference`。）
4. evidence —— 一条可核查的证据
   {"kind":"evidence","summary":"结论","conditions":"适用条件",
    "source":"来源任务或消息 ID","target":"proposal-A-01","target_version":1,
    "detail":{"numbers":"数值与单位"},"numbers":["3.2 MB","8 KB"],
    "constraint_refs":[1],"card":{"headline":"..."}}
   说明：`source` 区分来源，`numbers` 写清带单位的数值（不填则由平台从正文提取），
   `constraint_refs` 是硬约束编号（从 1 起）。中枢陈述先记为待核对。
5. task_request —— 申请派发一个可独立验收的子任务
   {"kind":"task_request","question":"要回答的问题","purpose":"为什么需要",
    "input_evidence_ids":["ev-0001"],"expected_outputs":["out/report.md"],
    "acceptance":["可核查的验收条件"],"checks":[{"argv":["python","-c","..."]}],
    "risk":"low","timeout_seconds":600,
    "review_mode":"checker"}
   说明：产物路径写相对路径（如 out/report.md），平台会自动落到该任务自己的工作区；
   验证某条反例时填 `challenge_id`，例如 `chg_0001`。验证硬约束时可附 `constraint_refs`。
   子任务权限默认沿用项目。产物经确定性检查及平台独立审查。
   对会影响签发的硬约束验证可填 "version_bound":true；复核已阻塞的历史证据时填 rechecks_evidence_id，并重放收到的原验收命令。
   需要自动复核时，引用机主配置的 replay_verifier，并用 recheck_anchor 的 path 和 runtime_files 指明当前候选的参考锚点和运行期输入。
6. resolution —— 给反例结案
   {"kind":"resolution","about":"chg_0001","status":"resolved",
    "reason":"依据","evidence_ids":["ev-0003"],"card":{"headline":"..."}}
   说明：结案要引用同版本、同反例且经独立验证得出反证的证据。其余回应保留为席位意见。
7. request_evidence —— 按 ID 回查证据原文片段
   {"kind":"request_evidence","evidence_ids":["ev-0003"],
    "proposal_id":"proposal-A-01","version":2,
    "fields":["numbers","conditions"],"note":"想看原始数值与限定语"}
   说明：平台会把来源、适用条件、带单位的数值和必要原文片段，作为一条只发给本席的
   消息放进下一轮。回查不会唤醒其他席位。
"""

SYNTHESIZE_ACTION = """synthesize —— 产出综合方案（会成为待机主批准的候选版本）
   {"kind":"synthesize","title":"综合版本标题","summary":"整合了什么",
    "items":[{"proposal_id":"proposal-A-01","version":2,"note":"采用"}],
    "key_differences":["候选之间的关键差异"],"unresolved":["仍未解决的问题"],
    "execution_tasks":[{"title":"正式执行任务","owner_hub":"A",
      "target_files":["integration/design-A.md"],
      "acceptance":["可核查条件"],"checks":[{"argv":["python","-c","..."]}],
      "purpose":"该任务的作用"}],
    "joint_verifiers":[],"card":{"headline":"一句话综合结论"}}
   注意：每个目标文件只能由一个任务负责，`target_files` 必须全局唯一——
   如有跨工件的硬约束，在 joint_verifiers 引用平台给出的整组验收器名称。
"""

ACTION_CONTRACT_END = """no_new_findings —— 本轮没有值得追加的发现
   {"kind":"no_new_findings","reason":"..."}

约束：
- 引用候选必须写成 `proposal-<席位>-<序号>`，引用证据写成 `ev-<序号>`，只能引用下面给过你的 ID。
- 数值一律带单位和适用范围；只说自己确认过的事。
- 你在正文里写「已批准」「已验证」「已发布」不改变平台状态；只有平台验证器或机主批准才算数。
- 对会改变决策的争议，先用本席可用工具独立核验，或用 task_request 申请子任务。可以选择多个互补条件，验证深度由争议决定。
- 引用实际工具输出、复算条件或独立复核回执。只有推演或尚未取得回执时，标明待验证。
- 简短：每个动作的正文控制在 300 字以内，不复述题面，不写大段推导；公式、数值、单位、成立条件必须写全。
"""

BALLOT_CONTRACT = (
    '只返回 ballot。格式 {"actions":[{"kind":"ballot","docket_sha256":"卷宗哈希",'
    '"votes":[{"proposal_id":"proposal-A-01","version":1,"verdict":"support",'
    '"reason":"理由","evidence_ids":[],"confidence":80,"basis":"inference"}]}]}。'
    'basis 可选 verified_evidence / inference / tradeoff_preference（选 verified_evidence 须附非空 evidence_ids）；可补投漏项，已提交的票保留。'
)

BALLOT_CONTRACT_BLIND = (
    '只返回 ballot。格式 {"actions":[{"kind":"ballot","docket_sha256":"卷宗哈希",'
    '"votes":[{"proposal_id":"cand-a1b2c3","version":1,"verdict":"support",'
    '"reason":"理由","evidence_ids":[],"confidence":80,"basis":"inference"}]}]}。'
    '引用候选必须原样使用卷宗给出的 cand-... 编号；basis 可选 verified_evidence / inference / tradeoff_preference（选 verified_evidence 须附非空 evidence_ids）；可补投漏项，已提交的票保留。'
)


def action_contract(workflow: str | None, *, blind: bool = False) -> str:
    if workflow == "branched":
        text = ACTION_CONTRACT_START + "8. " + ACTION_CONTRACT_END
    else:
        text = ACTION_CONTRACT_START + "8. " + SYNTHESIZE_ACTION + "9. " + ACTION_CONTRACT_END
    if blind:
        text = text.replace("proposal-A-01", "cand-a1b2c3")
        text = text.replace(
            "- 引用候选必须写成 `proposal-<席位>-<序号>`，引用证据写成 `ev-<序号>`，只能引用下面给过你的 ID。",
            "- 引用候选必须原样使用平台给出的 `cand-...` 盲标编号，引用证据写成 `ev-<序号>`，只能引用下面给过你的 ID，不要猜测或按席位区分来源。",
        )
    return text


ROLE_NOTE = """你是一个独立席位，与其他席位平权。各席保有自己的候选和判断。交锋时使用平台投递的证据和你独立取得的验证结果。"""


def tooling_block(tooling: dict[str, Any] | None, workdir: str) -> str:
    """Tell the model what it can actually do, before it guesses wrong."""
    if not tooling or not tooling.get("declare", True):
        return ""
    mode = tooling.get("mode") or "workspace"
    dsh_mode = tooling.get("dsh_permission_mode") or ""
    disabled = list(tooling.get("disable_tools") or [])
    lines = [
        "## 工具与权限（本轮实际生效）",
        f"- 权限档：{mode}（DSH_PERMISSION_MODE={dsh_mode}）",
        f"- 工作目录：{workdir}",
    ]
    if mode == "readonly":
        lines.append("- 只能读取；任何写入都会被拒绝。要产出文件请用 task_request。")
    elif mode == "workspace":
        lines.append("- 只能写工作目录之内；越界写入会被拒绝，也不会进入证据。")
    else:
        lines.append("- 权限为 full；仍只应改动本任务范围内的文件，越界改动会被记录。")
    if disabled:
        lines.append("- 本席已关闭的工具：" + "、".join(disabled))
    lines.append(
        "- 常用解释器：python；示例：`python -c \"print(1)\"`。"
        "命令失败时先看退出码与 stderr，不要反复用同一命令试错。"
    )
    if tooling.get("evidence_index"):
        script = Path(__file__).with_name("evidence_cli.py").resolve().as_posix()
        command = f'python -B "{script}" --index "{tooling["evidence_index"]}"'
        lines.append(
            f'- 本地同步只读证据/候选检索：`{command} search "<关键词>"` 或 `{command} visit <id>`'
            "（单轮即时查看原文，免耗下一轮；无 shell 工具时仍可用 `request_evidence`）。"
        )
    if tooling.get("inventory"):
        lines.extend(tooling["inventory"])
    return "\n".join(lines) + "\n"


def tooling_facts() -> list[str]:
    """Pre-flight inventory handed to a dispatched worker."""
    import platform
    import shutil
    import sys

    lines = [f"- python: {sys.version.split()[0]}（{sys.executable}）"]
    node = shutil.which("node")
    if node:
        lines.append(f"- node: {node}")
    lines.append(f"- 平台: {platform.system()} {platform.release()}")
    lines.append("- 约定：产物写到本任务工作区内的相对路径；检查命令用 python -c 形式最稳。")
    return lines


def stable_prefix(
    run: dict[str, Any],
    hub: dict[str, Any],
    limits: dict[str, Any],
    tooling: dict[str, Any] | None = None,
    *,
    hub_label: str | None = None,
) -> str:
    """Deterministic per-run, per-hub header. Never changes across turns."""
    hub_id = hub_label or hub["hub_id"]
    roles = run.get("roles") or {}
    hub_route = hub.get("route") or roles.get("hub") or {}
    project_dir = run.get("project_dir")
    project_note = (
        f"任务项目目录：{project_dir}。任务参考优先从本席工作目录的 reference/ 副本读取。"
        "本轮按平台投递取得其他席位的观点，独立探索时不读取其他席位的工作区或讨论记录。\n"
        if project_dir else ""
    )
    workdir = str(hub.get("workdir") or "")
    if hub_label and workdir:
        # Avoid leaking canonical seat ID via the trailing `.../hubs/<seat>` folder segment in blind prompts,
        # without fabricating a non-existent `.../hubs/<peer>` absolute path on disk.
        import pathlib as _p

        wp = _p.Path(workdir)
        if wp.name == str(hub.get("hub_id")):
            workdir = ".（当前进程工作目录；请使用相对路径访问 reference/ 与本席文件）"
    return (
        f"# multi-hub 运行 {run['run_id']} · 席位 {hub_id}\n"
        f"运行题面：{run.get('task_title') or '(未命名)'}\n"
        f"路线：{hub_route.get('provider')}/{hub_route.get('model')}"
        f"（adapter={hub_route.get('adapter')}）\n"
        f"{ROLE_NOTE}\n{project_note}"
        + tooling_block(tooling, workdir)
    )


def task_block(run: dict[str, Any]) -> str:
    constraints = list(run.get("constraints") or [])
    preferences = list(run.get("preferences") or [])
    lines = ["## 原始任务", run.get("task_body") or ""]
    goal = (run.get("limits") or {}).get("goal")
    if goal:
        if goal["objective"] != run.get("task_body"):
            lines.extend(["", f"## 本轮目标 v{goal['version']}", goal["objective"]])
        if goal["acceptance"]:
            lines.extend(["## 验收条件", *(f"- {item}" for item in goal["acceptance"])])
    lines.append("")
    lines.append("## 共同硬约束（不得违反）")
    if constraints:
        lines.extend(f"{index}. {item}" for index, item in enumerate(constraints, 1))
    else:
        lines.append("（本运行未登记硬约束）")
    if preferences:
        lines.append("")
        lines.append("## 机主偏好（可权衡）")
        lines.extend(f"- {item}" for item in preferences)
    return "\n".join(lines)


BRANCH_PROPOSALS = """把每个可独立表决的共用改进或可单独试验的替代方案写为一条 proposal。
尽量提交能把指标推进到更好的可行方案，交锋时大胆、客观地质疑并用工具验证；权衡型分歧可保留。
对会改变选型的判断给出 claims，例如
  [{"statement":"该方案在给定时钟下满足时序","conditions":"目标器件及约束版本",
    "falsifier":"相同条件下实现后 WNS 为负","evidence_ids":[]}].
无回执的主张保留为假设。提交验证时写中立的测量问题、原始输入和条件，随后再比较提案预期。
批量验证前先核对参数、单位、维度与计分分母，用可快速返回的代表输入核对日志。已有可复验回执时，回查证据并补测影响判断的差异条件。长计算可交给独立子任务，席位继续处理其它证据。
只有新方案、能改变判断的反例或证据才继续交锋，没有新发现就用 no_new_findings。
可执行 proposal 和 revision 的 execution_tasks 示例：
  [{"title":"实现并验证","purpose":"具体交付目标","target_files":["src/main.py"],
    "acceptance":["可核对的验收项"],"checks":[{"argv":["python","-m","unittest"]}],
    "inputs":[],"depends_on":[],"requires_common":[],"stage":0}]
inputs 写任务项目中需要读取的已有文件相对路径。depends_on 写同包输出路径。requires_common 写所需的共用输出路径。
task_key 填稳定的英文标识；execution_anchor 写出源码契约、状态不变量、接口或输入输出示例。
interfaces 填直接依赖的接口契约，evidence_ids 填适用证据。关键条件须机主确定时，在 needs_detail 写明待定事项。
需要给分支预先保留公共注册或胶水文件时，在提案的 integration_write_paths 中列出具体路径。
重议时用 changed_artifacts 和 changed_contracts 声明改变的工件路径与一期接口契约。
用 artifact_dispositions 中的 path、state、verification_task_key 或 verifier 指定旧工件的核验归属。
任务用 requires_retained 声明必须先通过核验的旧工件。继续一期候选时，沿用 checkpoint.json 的 decision_key。
revision 要跟上该版本完整的执行任务清单。暂不能执行的方案保留原文。最终由平台直接对原文逐项计票。
"""


def explore_prompt(
    run: dict[str, Any],
    hub: dict[str, Any],
    limits: dict[str, Any],
    *,
    role_hint: str = "",
    tooling: dict[str, Any] | None = None,
) -> str:
    """First turn: original task, common constraints, explore instruction."""
    parts = [
        stable_prefix(run, hub, limits, tooling),
        task_block(run),
        "",
        "## 本轮任务",
        "这是独立探索阶段，你看不到其他席位的初稿。请独立完成：",
        "1. 拆解题面与硬约束，指出最关键的不确定点。",
        "2. 用 `proposal` 提交至少一条候选方案，必须写清关键假设、依据和验证条件。",
        "3. 如果有一个小而可逆的验证能明显降低不确定性，用 `task_request` 申请它。",
    ]
    if limits.get("workflow") == "branched":
        parts.append(BRANCH_PROPOSALS)
    if role_hint:
        parts.append(role_hint)
    parts.extend(["", action_contract(limits.get("workflow"))])
    return "\n".join(parts)


def repair_prompt(error: str, previous: str, *, contract: str) -> str:
    """One bounded format-repair attempt after unparseable output."""
    excerpt = (previous or "").strip()
    if len(excerpt) > 1200:
        excerpt = excerpt[:600] + "\n…(截断)…\n" + excerpt[-600:]
    return (
        "## 格式修正\n"
        f"你上一条输出没有通过平台校验：{error}\n"
        "请只重新输出一个符合契约的 JSON 对象，不要重复解释，也不要丢掉你原本要提交的内容。\n"
        "你上次的输出片段如下：\n"
        "```\n"
        f"{excerpt}\n"
        "```\n\n"
        + contract
    )


def render_card_block(
    item: dict[str, Any],
    *,
    include_detail: bool,
    blind_codec: Any = None,
) -> str:
    """Render one delivered message as model-facing text."""
    if blind_codec is not None:
        item = blind_codec.mask_card(item)
    card = item.get("card") or {}
    payload = item.get("payload") or {}
    header = f"[{item['message_id']}] {item.get('kind')} 来自 {item.get('from_hub') or '平台'}"
    if item.get("thread_id"):
        header += f" · 主题 {item['thread_id']}"
    lines = [header]
    headline = card.get("headline") or payload.get("claim") or payload.get("summary") or ""
    if headline:
        lines.append(f"结论：{headline}")
    if include_detail and card.get("detail"):
        lines.append(f"补充：{card['detail']}")
    lines.extend(_payload_lines(payload, include_detail=include_detail))
    return "\n".join(lines)


def _payload_lines(payload: dict[str, Any], *, include_detail: bool) -> list[str]:
    lines: list[str] = []
    for key, label in (
        ("evidence_id", "证据编号"),
        ("status", "核验状态"),
        ("challenge_id", "反例编号"),
        ("challenge_outcome", "验证结论"),
        ("source", "来源"),
        ("target", "针对候选"),
        ("target_version", "目标版本"),
        ("conditions", "适用条件"),
        ("requested_check", "希望对方做的检查"),
        ("approach", "做法"),
        ("change_note", "改动原因"),
        ("verification", "验证方式"),
        ("summary", "摘要"),
    ):
        value = payload.get(key)
        if value not in (None, "", []):
            lines.append(f"{label}：{value}")
    if payload.get("confidence") is not None:
        lines.append(f"置信度：{payload['confidence']}/100")
    if payload.get("basis"):
        downgraded = "（无实证回执，已由平台降级）" if payload.get("basis_downgraded") else ""
        lines.append(f"依据类型：{payload['basis']}{downgraded}")
    assumptions = payload.get("assumptions")
    if assumptions:
        lines.append("关键假设：" + "；".join(str(a) for a in assumptions))
    evidence_ids = payload.get("evidence_ids")
    if evidence_ids:
        lines.append("引用：" + ", ".join(str(x) for x in evidence_ids))
    numbers = payload.get("numbers") or (payload.get("detail") or {}).get("numbers")
    if numbers:
        lines.append(f"数值（原样保留）：{numbers}")
    if include_detail:
        body = payload.get("text")
        if body:
            lines.append(f"回查正文：\n{body}")
    return lines


def exchange_prompt(
    run: dict[str, Any],
    hub: dict[str, Any],
    limits: dict[str, Any],
    *,
    cards: Sequence[dict[str, Any]],
    phase: str,
    candidate_ids: Sequence[str],
    unresolved: Sequence[str],
    instruction: str | None = None,
    candidate_details: Sequence[dict[str, Any]] | None = None,
    tooling: dict[str, Any] | None = None,
    blind_codec: Any = None,
) -> str:
    """A later turn: only the delta the hub has not processed yet."""
    detail_ids = {
        item["message_id"]
        for item in cards
        if item.get("decision_changing")
    }
    blocks = [
        render_card_block(item, include_detail=item["message_id"] in detail_ids, blind_codec=blind_codec)
        for item in cards
    ]
    if blind_codec is not None:
        shown_candidates = sorted(blind_codec.mask_proposal_id(str(cid)) for cid in candidate_ids)
        shown_unresolved = [blind_codec.mask_text(str(item)) for item in unresolved]
        hub_label = blind_codec.mask_hub(hub["hub_id"])
    else:
        shown_candidates = list(candidate_ids)
        shown_unresolved = list(unresolved)
        hub_label = None
    parts = [
        stable_prefix(run, hub, limits, tooling, hub_label=hub_label),
        f"## 当前阶段：{phase}",
        "以下是平台投递给你的、你还没处理过的消息：",
        "",
        "\n\n".join(blocks) if blocks else "（本轮没有新消息）",
        "",
        "## 现有候选（只列 ID 与版本，可全部按 ID 回查）",
        "、".join(shown_candidates) if shown_candidates else "（暂无）",
    ]
    if candidate_details:
        parts.append("")
        parts.append("## 候选清单明细（主持人整理）")
        details_iter = list(candidate_details)
        if blind_codec is not None:
            details_iter = sorted(
                details_iter,
                key=lambda item: blind_codec.mask_proposal_id(str(item.get("proposal_id") or "")),
            )
        for item in details_iter:
            if blind_codec is not None:
                pid_disp = blind_codec.mask_proposal_id(str(item["proposal_id"]))
                title_disp = blind_codec.mask_text(str(item["title"]))
                app_disp = blind_codec.mask_text(str(item["approach"])[:200])
                line = f"- {pid_disp} v{item['version']}（{item['status']}）{title_disp}：{app_disp}"
            else:
                line = (
                    f"- {item['proposal_id']} v{item['version']}（席位 {item['hub_id']}，"
                    f"{item['status']}）{item['title']}：{item['approach'][:200]}"
                )
            if item.get("assumptions"):
                assump = "；".join(str(a) for a in item["assumptions"])[:200]
                if blind_codec is not None:
                    assump = blind_codec.mask_text(assump)
                line += " 假设：" + assump
            if item.get("verification"):
                verif = str(item["verification"])[:160]
                if blind_codec is not None:
                    verif = blind_codec.mask_text(verif)
                line += f" 验证：{verif}"
            parts.append(line)
    if shown_unresolved:
        parts.append("")
        parts.append("## 未决分歧")
        parts.extend(f"- {item}" for item in shown_unresolved)
    parts.append("")
    parts.append("## 本轮要求")
    if limits.get("workflow") == "branched" and limits.get("deliberation_mode") == "fast_select":
        parts.append(
            "当前为 `fast_select` 快速选型模式：本轮是进入投票前的唯一核验轮，"
            "请只针对会改判的硬缺陷提出 `challenge` 或做必要 `revision`，避免泛泛讨论。"
        )
    parts.append(
        instruction
        or "针对上面的消息更新你的判断：可以修订自己的候选、提出反例、补充证据、申请验证，"
        "或明确表示本轮没有新发现。不要重复已经说过的内容。"
    )
    if limits.get("workflow") == "branched":
        parts.append(BRANCH_PROPOSALS)
    parts.extend(["", action_contract(limits.get("workflow"), blind=blind_codec is not None)])
    return "\n".join(parts)


def synthesize_instruction() -> str:
    return (
        "请结合各席独立候选与已验证证据，用 `synthesize` 产出一个候选版本："
        "写明采用哪些候选及版本、候选之间的关键差异、仍未解决的分歧，并给出机主批准后要执行的"
        "正式任务（owner_hub、目标文件、验收条件、可运行的 checks）。若某个硬约束被证据证明违反，"
        "不要把它写进综合版本。"
    )
