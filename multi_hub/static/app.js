/* multi-hub dashboard: plain JS, no build step.
 *
 * One invariant matters most here: every event id is rendered at most once,
 * across refreshes, disconnects and reconnects. The SSE cursor is held in
 * `state.lastEventId`, and `state.seen` guards the DOM.
 */
"use strict";

const state = {
  runId: null,
  view: null,
  lastEventId: 0,
  seen: new Set(),
  controller: null,
  streamRunId: null,
  streamActive: false,
  loadToken: 0,
  quiet: false,
  tab: "timeline",
  reconnects: 0,
  statusTimer: null,
  planChoice: "",
  branchChoice: new Map(),
  submittingNewRun: false,
  submitIdempotencyKey: null,
  submitPayloadSig: null,
};

const $ = (id) => document.getElementById(id);

const OPERATOR_TOKEN =
  (document.querySelector('meta[name="operator-token"]') || {}).content || "";

function makeIdempotencyKey() {
  const cryptoObj = typeof crypto !== "undefined" ? crypto : (typeof window !== "undefined" ? window.crypto : null);
  if (cryptoObj && typeof cryptoObj.randomUUID === "function") return `ui-${cryptoObj.randomUUID()}`;
  return `ui-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}-${Math.random().toString(36).slice(2, 10)}`;
}

async function api(path, options = {}) {
  const method = (options.method || "GET").toUpperCase();
  const headers = { "Content-Type": "application/json" };
  if (method !== "GET" && OPERATOR_TOKEN) headers["X-Operator-Token"] = OPERATOR_TOKEN;
  if (options.headers) Object.assign(headers, options.headers);
  const response = await fetch(path, { ...options, headers });
  const text = await response.text();
  let payload = null;
  try { payload = text ? JSON.parse(text) : null; } catch { payload = { raw: text }; }
  if (!response.ok) {
    const message = (payload && payload.error && payload.error.message) || `HTTP ${response.status}`;
    const error = new Error(message);
    error.payload = payload;
    throw error;
  }
  return payload;
}

function el(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs)) {
    if (value === null || value === undefined || value === false) continue;
    if (key === "class") node.className = value;
    else if (key === "html") node.innerHTML = value;
    else if (key.startsWith("on")) node.addEventListener(key.slice(2), value);
    else node.setAttribute(key, value);
  }
  for (const child of children.flat()) {
    if (child === null || child === undefined) continue;
    node.append(child instanceof Node ? child : document.createTextNode(String(child)));
  }
  return node;
}

function badge(text, tone = "") {
  return el("span", { class: `badge ${tone}` }, text);
}

function phaseTone(phase) {
  if (phase === "completed") return "ok";
  if (phase === "failed" || phase === "cancelled") return "bad";
  if (phase === "awaiting_approval" || phase === "voting") return "warn";
  if (phase === "executing") return "info";
  return "";
}

function hubTone(status) {
  if (["failed", "timeout", "unavailable"].includes(status)) return "bad";
  if (status === "running") return "info";
  if (status === "idle" || status === "done") return "ok";
  return "";
}

/* ------------------------------------------------------------------ events */

function shouldHideEvent(type) {
  if (!state.quiet) return false;
  return [
    "pruning",
    "hub_turn_started",
    "hub_turn_progress",
    "hub_turn_completed",
    "dispatch_progress",
    "message_no_new_findings",
  ].includes(type);
}

function eventSummary(event) {
  const d = event.data || {};
  const parts = [];
  if (event.type === "phase_changed") parts.push(`${d.from} → ${d.to}`);
  for (const key of ["reason", "summary", "claim", "title", "question", "error", "kind", "status"]) {
    if (d[key]) parts.push(`${key}=${String(d[key]).slice(0, 140)}`);
  }
  if (d.card && d.card.headline) parts.push(d.card.headline);
  if (d.plan_sha256) parts.push(`sha=${String(d.plan_sha256).slice(0, 12)}…`);
  if (d.counts) parts.push(`counts=${JSON.stringify(d.counts)}`);
  if (d.delivered !== undefined && d.full_chars !== undefined) {
    parts.push(`delivered ${d.delivered_chars}/${d.full_chars} chars`);
  }
  if (d.affected_hubs && d.affected_hubs.length) {
    parts.push("affected=" + d.affected_hubs.map((h) => h.hub_id).join(","));
  }
  return parts.join("  ").slice(0, 320);
}

function renderEvent(event) {
  if (state.seen.has(event.event_id)) return;
  state.seen.add(event.event_id);
  if (shouldHideEvent(event.type)) return;
  const li = el(
    "li",
    {},
    el("span", { class: "eid" }, String(event.event_id)),
    el("span", { class: "ets" }, (event.ts || "").slice(11, 19)),
    el("span", { class: "etype" }, event.type === "long_running_warning" ? "耗时提示" : event.type),
    el("span", { class: "ehub" }, event.hub_id || ""),
    el("span", { class: "edata" }, eventSummary(event)),
  );
  const list = $("timeline");
  list.append(li);
  while (list.children.length > 800) list.removeChild(list.firstChild);
  $("event-count").textContent = `${state.seen.size} 条（游标 ${state.lastEventId}）`;
}

function rerenderTimeline() {
  const list = $("timeline");
  list.innerHTML = "";
  const events = (state.view && state.view.recent_events) || [];
  state.seen.clear();
  for (const event of events) renderEvent(event);
  $("event-count").textContent = `${state.seen.size} 条（游标 ${state.lastEventId}）`;
}

/* ------------------------------------------------------------------ stream */

function stopStream() {
  if (state.controller) {
    state.controller.abort();
    state.controller = null;
  }
  state.streamActive = false;
  state.streamRunId = null;
  if (state.statusTimer) {
    clearInterval(state.statusTimer);
    state.statusTimer = null;
  }
  $("stream-state").textContent = "未连接";
}

async function startStream(runId, after) {
  stopStream();
  const controller = new AbortController();
  state.controller = controller;
  state.streamRunId = runId;
  state.streamActive = true;
  let cursor = after || 0;
  let attempts = 0;
  $("stream-state").textContent = "连接中…";
  try {
    while (!controller.signal.aborted && state.runId === runId) {
      try {
        const response = await fetch(`/api/runs/${runId}/events?after=${cursor}`, {
          signal: controller.signal,
          headers: { Accept: "text/event-stream" },
        });
        if (!response.ok || !response.body) throw new Error(`stream HTTP ${response.status}`);
        if (controller.signal.aborted || state.runId !== runId) return;
        $("stream-state").textContent = "已连接（实时）";
        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = "";
        let eventId = null;
        let eventType = "message";
        let dataLines = [];
        while (true) {
          const { value, done } = await reader.read();
          if (done || controller.signal.aborted || state.runId !== runId) break;
          buffer += decoder.decode(value, { stream: true });
          let index;
          while ((index = buffer.indexOf("\n")) >= 0) {
            const raw = buffer.slice(0, index).replace(/\r$/, "");
            buffer = buffer.slice(index + 1);
            if (raw === "") {
              if (dataLines.length) {
                let payload = {};
                try { payload = JSON.parse(dataLines.join("\n")); } catch { payload = { raw: dataLines.join("\n") }; }
                if (controller.signal.aborted || state.runId !== runId) return;
                if (eventType === "hello") {
                  cursor = payload.cursor ?? cursor;
                } else if (eventType === "stream_end") {
                  $("stream-state").textContent = `已结束（${payload.phase}）`;
                  if (eventId !== null) cursor = Math.max(cursor, eventId);
                  return;
                } else {
                  const event = Object.assign({}, payload, { event_id: eventId ?? payload.event_id, type: payload.type || eventType });
                  if (typeof event.event_id === "number") cursor = Math.max(cursor, event.event_id);
                  state.lastEventId = cursor;
                  renderEvent(event);
                  if ([
                    "phase_changed", "approval_granted", "branch_delivery", "branch_retry",
                    "hub_turn_started", "hub_turn_progress", "hub_turn_completed", "hub_turn_failed",
                    "hub_session", "turn_interrupted", "model_mismatch_warning",
                    "dispatch_requested", "dispatch_started", "dispatch_progress", "dispatch_collected",
                    "dispatch_failed", "dispatch_uncertain", "dispatch_confirmed", "dispatch_interrupted",
                    "proposal_created", "proposal_revised", "plan_candidate", "plan_created",
                    "evidence_verified", "evidence_failed",
                  ].includes(event.type)) scheduleViewRefresh();
                }
              }
              dataLines = [];
              eventType = "message";
              eventId = null;
              continue;
            }
            if (raw.startsWith(":")) continue;
            const colon = raw.indexOf(":");
            const field = colon >= 0 ? raw.slice(0, colon) : raw;
            let valueText = colon >= 0 ? raw.slice(colon + 1) : "";
            if (valueText.startsWith(" ")) valueText = valueText.slice(1);
            if (field === "data") dataLines.push(valueText);
            else if (field === "event") eventType = valueText;
            else if (field === "id") {
              const parsed = Number(valueText);
              if (!Number.isNaN(parsed)) eventId = parsed;
            }
          }
        }
        if (controller.signal.aborted || state.runId !== runId) return;
        attempts = 0;
        $("stream-state").textContent = "重连中…";
      } catch (error) {
        if (controller.signal.aborted || state.runId !== runId) return;
        attempts += 1;
        state.reconnects += 1;
        const backoff = Math.min(8000, 400 * attempts);
        $("stream-state").textContent = `断线（第 ${attempts} 次），${backoff}ms 后从游标 ${cursor} 补读`;
        await new Promise((resolve) => setTimeout(resolve, backoff));
      }
    }
  } finally {
    if (state.controller === controller) {
      state.controller = null;
      state.streamActive = false;
      state.streamRunId = null;
    }
  }
}

let viewRefreshTimer = null;
function scheduleViewRefresh() {
  if (viewRefreshTimer) return;
  viewRefreshTimer = setTimeout(async () => {
    viewRefreshTimer = null;
    if (state.runId) await loadRun(state.runId, { keepTimeline: true });
  }, 400);
}

/* -------------------------------------------------------------------- runs */

async function loadRunList() {
  const payload = await api("/api/runs?limit=50");
  const list = $("run-list");
  list.innerHTML = "";
  for (const run of payload.runs || []) {
    const li = el(
      "li",
      {
        class: run.run_id === state.runId ? "active" : "",
        onclick: () => openRun(run.run_id),
      },
      el("span", { class: "rid" }, run.run_id),
      el("span", { class: "rtitle" }, run.title || "（无标题）"),
      el("span", { class: "rhubs" },
        `${run.phase} · ` + run.hubs.map((h) => `${h.hub_id}:${h.status}${h.submitted_first_draft ? "" : "*"}`).join(" ")),
    );
    list.append(li);
  }
  if (!payload.runs || !payload.runs.length) {
    list.append(el("li", { class: "muted" }, "还没有运行"));
  }
  return payload.runs || [];
}

async function openRun(runId) {
  const targetHash = `#/runs/${runId}`;
  if (location.hash !== targetHash) location.hash = targetHash;
  await loadRun(runId, { reset: true });
}

async function loadRun(runId, { reset = false, keepTimeline = false, reconnect = false } = {}) {
  const changed = state.runId !== runId;
  const token = ++state.loadToken;
  if (changed) {
    stopStream();
    if (viewRefreshTimer) {
      clearTimeout(viewRefreshTimer);
      viewRefreshTimer = null;
    }
    state.planChoice = "";
    state.branchChoice.clear();
  }
  state.runId = runId;
  const view = await api(`/api/runs/${runId}`);
  if (token !== state.loadToken || state.runId !== runId) return;
  state.view = view;
  renderView(view);
  const isTerminal = ["completed", "failed", "cancelled"].includes(view.phase);
  const needStream =
    reset
    || changed
    || reconnect
    || (!isTerminal && (!state.streamActive || state.streamRunId !== runId));
  if (reset || changed) {
    state.lastEventId = view.cursor || 0;
    rerenderTimeline();
    startStream(runId, state.lastEventId);
  } else if (needStream) {
    if (typeof view.cursor === "number" && view.cursor > state.lastEventId) {
      rerenderTimeline();
      state.lastEventId = view.cursor;
    }
    startStream(runId, state.lastEventId);
  }
  await loadRunList();
}

/* ------------------------------------------------------------------ render */

function renderView(view) {
  $("empty").classList.add("hidden");
  $("run-view").classList.remove("hidden");
  const run = view.run;
  $("run-title").textContent = run.title || run.run_id;
  const subRole = run.roles?.sub;
  const subLabel = subRole
    ? ` · sub=${subRole.route_name || subRole.model || subRole.adapter}${subRole.reasoning ? `(${subRole.reasoning})` : ""}`
    : "";
  $("run-sub").textContent =
    `${run.run_id} · profile=${run.profile}${subLabel} · 创建于 ${run.created_at}` +
    (run.execution_policy === "adaptive" ? " · 探索不限时" : "") +
    (run.goal ? ` · 目标 v${run.goal.version}` : "") +
    (run.task_sha256 ? ` · 题面 sha256=${run.task_sha256.slice(0, 16)}…` : "");
  $("run-files").textContent = run.run_dir ? `运行文件：${run.run_dir}` : "";
  const phase = $("phase-badge");
  phase.textContent = view.delivery?.status === "partial" && view.phase === "completed"
    ? "部分交付" : view.phase === "voting" ? "逐项表决" : view.phase;
  phase.className = `badge ${phaseTone(view.phase)}`;
  const pause = $("pause-badge");
  if (view.pause_state === "none") pause.classList.add("hidden");
  else {
    pause.classList.remove("hidden");
    pause.textContent = view.pause_state === "paused" ? "已暂停" : "正在暂停";
    pause.className = `badge ${view.pause_state === "paused" ? "warn" : "info"}`;
  }
  const errBox = $("run-error");
  if (run.error) { errBox.textContent = `运行失败原因：${run.error}`; errBox.classList.remove("hidden"); }
  else errBox.classList.add("hidden");

  $("btn-pause").disabled = view.pause_state !== "none" || ["completed", "failed", "cancelled"].includes(view.phase);
  $("btn-resume").disabled = view.pause_state === "none";
  $("btn-cancel").disabled = ["completed", "cancelled"].includes(view.phase);
  const candidates = view.plans || [];
  const selector = $("plan-choice");
  const key = (plan) => `${plan.plan_id}@${plan.version}`;
  const defaultPlan = view.approval || view.pending_approval || view.latest_plan;
  const selected = candidates.find((item) => key(item) === state.planChoice)
    || (defaultPlan && candidates.find((item) => key(item) === key(defaultPlan)));
  selector.replaceChildren(...candidates.map((plan) => el("option", { value: key(plan) },
    `${plan.plan_id} v${plan.version} · ${plan.author_hub} · ${plan.validity.valid ? "有效" : "待核清"}`)));
  selector.hidden = !selected;
  if (selected) selector.value = key(selected);
  const pending = view.approval ? null : selected;
  const approveBtn = $("btn-approve");
  approveBtn.dataset.plan = pending ? pending.plan_id : "";
  approveBtn.dataset.version = pending ? pending.version : "";
  approveBtn.dataset.sha = pending ? pending.sha256 : "";
  approveBtn.disabled = !(pending?.validity.approval_ready && pending.status === "candidate" && view.phase === "awaiting_approval");
  const picker = $("branch-selection");
  picker.replaceChildren();
  const branching = pending?.body.workflow === "branched" && view.phase === "awaiting_approval";
  approveBtn.textContent = branching ? "签发所选范围" : "批准当前版本";
  picker.classList.toggle("hidden", !branching);
  if (branching) {
    const body = pending.body;
    const choices = state.branchChoice.get(pending.sha256) || new Set();
    state.branchChoice.set(pending.sha256, choices);
    const approvable = !approveBtn.disabled;
    const refresh = () => { approveBtn.disabled = !approvable || !(body.execution_tasks.length || choices.size); };
    picker.append(el("span", {}, `共用任务 ${body.execution_tasks.length} 项 · 选取要试验的分支`));
    const alternatives = body.alternatives || [];
    for (const branch of [...alternatives, ...body.branches]) {
      const box = el("input", { type: "checkbox", disabled: Boolean(branch.execution_error || !branch.tasks.length) });
      box.checked = choices.has(branch.id);
      box.addEventListener("change", () => {
        if (box.checked) choices.add(branch.id);
        else choices.delete(branch.id);
        refresh();
      });
      const label = branch.selection_reason === "abstention"
        ? `可选试做（${Object.values(branch.votes).filter((vote) => vote?.verdict === "abstain").length} 席弃权） · `
        : alternatives.includes(branch) ? "全票备选 · " : "";
      picker.append(el("label", {}, box, `${label}${branch.title} · ${branch.id}`,
        branch.execution_error ? `（${branch.execution_error}）` : null));
    }
    refresh();
  }
  let hint = "";
  if (pending) {
    hint = `${pending.plan_id} v${pending.version} · sha ${pending.sha256.slice(0, 12)}…`;
    if (pending.validity.reasons.length) hint += ` · ${pending.validity.reasons.join("，")}`;
  } else if (view.approval) {
    hint = `已批准 ${view.approval.plan_id} v${view.approval.version}`;
  } else {
    hint = "尚未产生待批准的方案版本";
  }
  $("approve-hint").textContent = hint;

  renderHubs(view);
  renderPlan(view, selected);
  renderEvidence(view);
  renderDispatches(view);
  renderUsage(view);
}


function phaseLabel(phase) {
  const map = {
    queued: "排队",
    waiting_model: "等待模型",
    waiting_tool: "等待工具",
    finished: "已结束",
  };
  return map[phase] || phase || "-";
}

function progressLine(hub) {
  const p = hub.progress || {};
  if (!p || !p.phase) return hub.busy ? "启动中" : "—";
  const parts = [phaseLabel(p.phase)];
  if (p.steps) parts.push(`第 ${p.steps} 步`);
  if (p.tool_calls) parts.push(`${p.tool_calls} 次工具`);
  if (p.last_tool) parts.push(p.last_tool);
  if (p.elapsed_ms) parts.push(`${(p.elapsed_ms / 1000).toFixed(0)}s`);
  if (hub.busy && p.updated_at && Date.now() - Date.parse(p.updated_at) > 300000) parts.push("最近无新事件");
  return parts.join(" · ");
}

function interruptTurn(hub) {
  if (!hub.turn_id) return;
  if (!window.confirm(`中断席位 ${hub.hub_id} 当前轮次？该轮按未完成处理，席位仍可继续。`)) return;
  api(`/api/runs/${state.runId}/turns/${hub.turn_id}/interrupt`, {
    method: "POST",
    body: JSON.stringify({ reason: "operator interrupt" }),
  }).then(() => loadRun(state.runId, { keepTimeline: true }))
    .catch((error) => window.alert(`中断失败：${error.message}`));
}

function interruptDispatch(requestKey) {
  if (!window.confirm(`中断派发 ${requestKey}？其产物按未完成处理。`)) return;
  api(`/api/runs/${state.runId}/dispatches/${encodeURIComponent(requestKey)}/interrupt`, {
    method: "POST",
    body: JSON.stringify({ reason: "operator interrupt" }),
  }).then(() => loadRun(state.runId, { keepTimeline: true }))
    .catch((error) => window.alert(`中断失败：${error.message}`));
}

function formatToolStep(step) {
  const icon = step.status === "error" ? "✗" : step.status === "completed" ? "✓" : "…";
  const label = step.target ? `${step.tool}: ${step.target}` : step.tool;
  return `${icon} ${label}`;
}

function renderHubTrace(hub) {
  const prog = hub.busy ? (hub.progress || {}) : (hub.latest_progress || hub.progress || {});
  const thinking = String(prog.thinking_excerpt || "").trim();
  const steps = Array.isArray(prog.tool_steps) ? prog.tool_steps : [];
  if (!thinking && !steps.length) return null;
  const recentSteps = steps.slice(-3);
  const wrap = el("div", { class: "hub-live-trace" });
  if (thinking) {
    wrap.append(el("div", { class: "hub-thinking" }, `💭 ${thinking}`));
  }
  if (recentSteps.length) {
    wrap.append(
      el("div", { class: "hub-tool-list" }, recentSteps.map((s) => {
        const cls = s.status === "error" ? "bad" : s.status === "completed" ? "ok" : "";
        return el("span", { class: `hub-tool-pill ${cls}`, title: formatToolStep(s) }, formatToolStep(s));
      })),
    );
  }
  if (steps.length > 3 || thinking.length > 90) {
    const traceKey = `${state.runId || ""}:${hub.hub_id}`;
    state.openTraces ||= new Set();
    const details = el("details", { class: "hub-trace-details" });
    if (state.openTraces.has(traceKey)) details.setAttribute("open", "open");
    details.addEventListener("toggle", () => {
      if (details.open) state.openTraces.add(traceKey);
      else state.openTraces.delete(traceKey);
    });
    details.append(el("summary", {}, `展开本轮轨迹（${steps.length} 个工具步）`));
    if (thinking) details.append(el("p", { class: "hub-thinking" }, thinking));
    if (steps.length) {
      details.append(el("ol", {}, steps.map((s) => el("li", {}, formatToolStep(s)))));
    }
    wrap.append(details);
  }
  return wrap;
}

function renderHubs(view) {
  const box = $("hubs");
  box.innerHTML = "";
  for (const hub of view.hubs) {
    const flags = [];
    if (hub.busy) flags.push("运行中");
    if (!hub.submitted_first_draft) flags.push("未提交初稿");
    if (hub.failure_kind) flags.push(hub.failure_kind);
    if (hub.route && hub.route.calibrated === false) flags.push("未校准");
    if (view.collaboration_audit?.per_hub?.[hub.hub_id]?.bystander_flag) flags.push("贡献偏低");
    const detail = hub.detail || {};
    const prog = hub.busy ? (hub.progress || {}) : (hub.latest_progress || {});
    const effModel = hub.busy
      ? (prog.effective_model || detail.effective_model)
      : (detail.effective_model || prog.effective_model);
    const effEffort = hub.busy
      ? (prog.effective_model ? prog.effective_effort : (prog.effective_effort || detail.effective_effort))
      : (detail.effective_model ? detail.effective_effort : (detail.effective_effort || prog.effective_effort));
    const effText = effModel
      ? `${effModel}${effEffort ? ` (${effEffort})` : ""}`
      : (effEffort || null);
    const mismatch = detail.model_mismatch;
    box.append(
      el("article", { class: `hub-card ${hub.status}` },
        el("header", {}, el("span", { class: "hid" }, hub.hub_id), badge(hub.status, hubTone(hub.status))),
        el("dl", {},
          el("dt", {}, "轮次"), el("dd", {}, String(hub.rounds_completed)),
          el("dt", {}, "队列"), el("dd", {}, `待发 ${hub.pending_messages} / 已送阅 ${hub.delivered_messages} / 已处理 ${hub.processed_messages} / 跳过 ${hub.skipped_messages}`),
          el("dt", {}, "会话"), el("dd", {}, hub.session_id || "（尚未建立）"),
          el("dt", {}, "工作区"), el("dd", {}, hub.workdir),
          el("dt", {}, "路由"), el("dd", {}, `${hub.route.provider}/${hub.route.model} · ${hub.route.adapter}`),
          el("dt", {}, "推理档"), el("dd", {}, hub.route.reasoning || "线路默认"),
          effText ? el("dt", {}, "实际生效") : null, effText ? el("dd", { class: "mono" }, effText) : null,
          el("dt", {}, "标记"), el("dd", {}, flags.join(" ") || "—"),
          el("dt", {}, "进度"), el("dd", {}, progressLine(hub)),
        ),
        mismatch ? el("div", { class: "hub-mismatch" }, `⚠ 实际模型/档位偏离请求：${mismatch.reason}`) : null,
        renderHubTrace(hub),
        hub.last_error ? el("div", { class: "err" }, hub.last_error) : null,
        hub.busy && hub.turn_id
          ? el("button", { class: "tiny", onclick: () => interruptTurn(hub) }, "中断本轮")
          : null,
        !view.approval && !["completed", "failed", "cancelled"].includes(view.phase)
          && ["failed", "timeout", "unavailable"].includes(hub.status)
          ? el("button", { class: "tiny", onclick: () => retryHub(hub.hub_id) }, "重试本席")
          : null,
      ),
    );
  }
}

async function retryHub(hubId) {
  try {
    await api(`/api/runs/${state.runId}/hubs/${encodeURIComponent(hubId)}/retry`, {
      method: "POST", body: "{}",
    });
    await loadRun(state.runId, { keepTimeline: true });
  } catch (error) {
    window.alert(`重试失败：${error.message}`);
  }
}

function renderPlan(view, selected) {
  const box = $("plan-body");
  box.innerHTML = "";
  const latest = selected || view.latest_plan;
  if (!latest) {
    box.append(el("p", { class: "muted" }, view.run.workflow === "branched"
      ? "交锋结束后，平台会将各席对精确版本的投票汇编到这里。"
      : "轮值主持人完成综合方案后会显示在这里。"));
  } else if (latest.body.workflow === "branched") {
    const body = latest.body;
    box.append(el("h3", {}, `${latest.plan_id} v${latest.version} · ${body.title}`),
      el("p", { class: "mono" }, `卷宗 SHA-256 ${body.docket.sha256}`));
    for (const [key, label] of Object.entries({
      consensus: "共用任务",
      alternatives: "全票备选（独立交付）",
      attached_consensus: "随备选挂载的共用任务",
      cross_group_consensus: "跨分歧组联合验证（按组合自动触发）",
      branches: "分歧方案",
      pending: "待确认",
      excluded: "已证实违反硬约束",
    })) {
      const items = body[key] || [];
      if ((key === "attached_consensus" || key === "cross_group_consensus") && !items.length) continue;
      box.append(el("h4", {}, `${label} · ${items.length}`));
      for (const item of items) {
        const attachedNote = (item.attached_proposals || []).length
          ? el("p", { class: "muted" }, `已挂载共用测试/下游：${item.attached_proposals.join("、")}`)
          : ((item.attached_to || []).length
            ? el("p", { class: "muted" }, `已随以下备选独立执行：${item.attached_to.join("、")}`)
            : ((item.required_groups || []).length
              ? el("p", { class: "muted" }, `跨组依赖（覆盖 ${item.required_groups.join(" + ")} 后自动生成下游集成范围）：${(item.required_targets || []).join("、")}`)
              : null));
        box.append(el("details", { class: "plan-block" },
          el("summary", {}, `${item.id} · ${item.title}${item.selection_reason === "abstention" ? " · 可选试做" : ""}`),
          attachedNote,
          item.unverified_dependency_risk ? el("p", { class: "muted" },
            `依赖传播风险 ${item.unverified_dependency_risk.risk_level} · ` +
            `未验证依据 ${item.unverified_dependency_risk.unverified_ancestors} · ` +
            `未关闭质询 ${item.unverified_dependency_risk.open_challenges}`) : null,
          el("p", {}, item.approach),
          ...(item.claims || []).map((claim) => el("p", {},
            `${claim.statement} · 条件 ${claim.conditions} · 反例 ${claim.falsifier} · ` +
            (claim.receipts.map((receipt) => `${receipt.evidence_id} ${receipt.status}`).join(", ") || "待验证"))),
          el("ul", {}, Object.entries(item.votes).map(([seat, vote]) =>
            el("li", {}, vote ? [
              `${seat} · ${vote.verdict} · ${vote.reason} ${vote.evidence_ids.join(" ")}`,
              vote.previous_vote ? el("p", { class: "muted" },
                `原票 ${vote.previous_vote.run_id} / ${vote.previous_vote.proposal_id}@${vote.previous_vote.version} ${vote.previous_vote.verdict} · ${vote.change.kind} ${vote.change.dimension || ""} ${vote.change.cost || ""}`)
                : null,
            ] : `${seat} · 缺票`))),
          el("ul", {}, item.violations.map((entry) => el("li", {}, `${entry.evidence_id} · ${entry.summary}`))),
          el("ul", {}, item.tasks.map((task) => el("li", {}, `${task.title} → ${task.target_files.join(", ")}`))),
          item.execution_error ? el("p", { class: "err" }, item.execution_error) : null,
        ));
      }
    }
  } else {
    const body = latest.body;
    box.append(
      el("div", { class: "plan-block" },
        el("h3", {}, `${latest.plan_id} v${latest.version} · ${body.title || ""}`),
        el("dl", { class: "kv" },
          el("dt", {}, "状态"), el("dd", {}, latest.status + (latest.validity.approval_ready ? "（可批准）" : "（待核清）")),
          el("dt", {}, "主持人"), el("dd", {}, latest.author_hub),
          el("dt", {}, "plan_sha256"), el("dd", {}, latest.sha256),
          el("dt", {}, "阻塞验证"), el("dd", {}, (body.blocking_failures || []).join(", ") || "无"),
        ),
        el("h4", {}, "摘要"), el("p", {}, body.summary || ""),
        el("h4", {}, "采用的候选及版本"),
        el("ul", {}, (body.items || []).map((item) =>
          el("li", {}, `${item.proposal_id} v${item.version} — ${item.title}（席位 ${item.hub_id}，${item.status}）`))),
        el("h4", {}, "关键差异"),
        el("ul", {}, (body.key_differences || []).map((item) => el("li", {}, item))),
        el("h4", {}, "未决分歧"),
        el("ul", {}, (body.unresolved || []).map((item) => el("li", {}, item))),
        el("h4", {}, "验证器结果"),
        el("ul", {}, (body.verifier_results || []).map((item) =>
          el("li", {}, `${item.name}: ${item.status}（exit=${item.exit_code}，${item.evidence_id}）`))),
        el("h4", {}, "正式执行任务"),
        el("ul", {}, (body.execution_tasks || []).map((task) =>
          el("li", {}, `[${task.owner_hub}] ${task.title} → ${task.target_files.join(", ")}`))),
      ),
    );
  }
  if (view.delivery?.workflow === "branched") {
    box.append(el("h4", {}, "分支交付"), el("p", {}, view.delivery.root));
    for (const task of (view.delivery.needs_detail || [])) {
      box.append(el("div", { class: "plan-block" },
        el("strong", {}, `待补签 · ${task.title}`),
        el("p", {}, task.reason),
        el("button", { class: "tiny", onclick: () => supplementHandoff(task.task_id) }, "澄清并补签"),
      ));
    }
    if (view.selected_result) {
      box.append(el("p", {}, `机主已选 ${view.selected_result.scope} · ${view.selected_result.selected_at}`));
    }
    for (const [scope, result] of Object.entries(view.delivery.scopes)) {
      const failedTasks = ["failed", "partial"].includes(result.status)
        ? (result.tasks || []).filter((task) => task.status !== "approved" && task.task_id)
        : [];
      const approvedTasks = (result.tasks || []).filter((task) => task.status === "approved" && task.review_approved);
      const gateFailed = ["failed", "partial"].includes(result.status) && result.dispatch_state !== "interrupted"
        && ((result.gate_failures || []).length > 0 || (failedTasks.length === 0 && approvedTasks.length > 0));
      const dispatchFailed = Boolean(result.launch_failed)
        || result.dispatch_state === "confirmed_missing"
        || (result.status === "failed" && result.dispatch_state !== "interrupted" && failedTasks.length === 0);
      box.append(el("div", { class: "plan-block" }, el("strong", {},
        `${scope} · ${result.status}${result.selection_reason === "abstention" ? " · 可选试做" : ""}`),
        result.error ? el("p", { class: "err" }, result.error) : null,
        result.delivery_failure ? el("p", { class: "mono" },
          `联合验收回执 · ${result.delivery_failure.classification} · ${result.delivery_failure.receipt_path}`) : null,
        result.delivery_failure?.classification === "needs_attribution" && view.handoff
          ? el("button", { class: "tiny", onclick: () => queueRepair(scope, result.delivery_failure.fingerprint) }, "定向返修")
          : null,
        result.delivery_failure?.classification === "needs_attribution" && view.handoff
          ? el("button", { class: "tiny", onclick: () => diagnoseRepair(scope, result.delivery_failure.fingerprint) }, "模型归因并返修")
          : null,
        result.delivery_failure?.classification === "needs_attribution" && view.handoff
          ? el("button", { class: "tiny", onclick: () => reconsiderBranch(scope, result.delivery_failure.fingerprint) }, "发起二期重议")
          : null,
        ...(result.diagnostic_probes || []).filter(item => item.status === "needs_probe_review")
          .map(item => el("button", { class: "tiny", onclick: () => reviewProbe(scope, item.fingerprint) }, "复核失败探针")),
        ...(result.tasks || []).filter((task) => task.review_rounds).map((task) => el("p", {},
          `${task.task_id} · 审核 ${task.review_rounds} 轮${task.repair_route ? ` · 接力 ${task.repair_route}` : ""} · ${task.error || task.review_reason || task.status}`)),
        ...(result.plan_notes || []).map((note) => el("p", {},
          `${note.task_id} · ${note.kind === "defect" ? "方案缺陷" : "改进建议"}${note.source === "worker" ? "（子任务报告，待核实）" : ""} · ${note.text}${note.evidence ? ` · 证据 ${note.evidence}` : ""}`)),
        result.dispatch_state === "interrupted"
          ? el("button", { class: "tiny", onclick: () => retryBranch(scope, null) }, "续跑本范围")
          : null,
        gateFailed
          ? el("button", { class: "tiny", onclick: () => retryBranch(scope, null, "review_only") }, "仅重跑验收")
          : null,
        (gateFailed || dispatchFailed)
          ? el("button", { class: "tiny", onclick: () => retryBranch(scope, null, "rerun_scope") }, "重跑本范围实施")
          : null,
        failedTasks.length > 1 && result.dispatch_state !== "interrupted"
          ? el("button", { class: "tiny", onclick: () => retryBranch(scope, null, "retry_failed") },
            `一键重试失败任务（${failedTasks.length}）`)
          : null,
        view.phase === "completed" && !result.reconsideration_internal && result.status === "published" && result.result_sha256
          ? el("button", { class: "tiny", onclick: () => selectResult(scope, result.result_sha256) }, "选用此交付")
          : null,
        result.summary_path ? el("p", { class: "mono" }, result.summary_path) : null,
        el("ul", {}, (result.artifacts || []).map((artifact) =>
          el("li", { title: artifact.sha256 }, `${artifact.absolute_path} · ${artifact.verified_by}`))),
        ...failedTasks.map((task) => el("button", { class: "tiny", onclick: () => retryBranch(scope, task.task_id) },
          `重试 ${task.task_id} · ${task.status}`))));
    }
  } else if (view.delivery) {
    box.append(el("h4", {}, "已提交交付"), el("ul", {}, (view.delivery.artifacts || []).map((entry) =>
      el("li", {}, `${entry.target} · ${entry.path}`))));
  }

  box.append(el("h2", {}, "候选清单（最新版本）"));
  const table = el("table", {},
    el("thead", {}, el("tr", {},
      el("th", {}, "候选"), el("th", {}, "版本"), el("th", {}, "席位"),
      el("th", {}, "状态"), el("th", {}, "标题"), el("th", {}, "关键假设"), el("th", {}, "验证条件"))),
    el("tbody", {}, view.proposals.map((p) =>
      el("tr", {},
        el("td", { class: "mono" }, p.proposal_id),
        el("td", { class: "num" }, `v${p.version}`),
        el("td", {}, p.hub_id),
        el("td", {}, badge(p.status, p.status === "active" ? "ok" : "")),
        el("td", {}, p.title),
        el("td", {}, (p.assumptions || []).join("；")),
        el("td", {}, p.verification || ""),
      ))),
  );
  box.append(table);

  if ((view.proposal_history || []).length > view.proposals.length) {
    box.append(el("h2", {}, "版本历史"));
    box.append(el("table", {},
      el("thead", {}, el("tr", {},
        el("th", {}, "候选"), el("th", {}, "版本"), el("th", {}, "状态"), el("th", {}, "sha256"))),
      el("tbody", {}, view.proposal_history.map((p) =>
        el("tr", {},
          el("td", { class: "mono" }, p.proposal_id),
          el("td", { class: "num" }, `v${p.version}`),
          el("td", {}, p.status),
          el("td", { class: "mono" }, (p.sha256 || "").slice(0, 16) + "…"),
        ))),
    ));
  }
}

function renderEvidence(view) {
  const box = $("evidence-body");
  box.innerHTML = "";
  if (!view.evidence.length) {
    box.append(el("p", { class: "muted" }, "还没有证据记录。"));
    return;
  }
  box.append(el("table", {},
    el("thead", {}, el("tr", {},
      el("th", {}, "ID"), el("th", {}, "状态"), el("th", {}, "来源"),
      el("th", {}, "结论"), el("th", {}, "适用条件"), el("th", {}, "哈希 / 路径"))),
    el("tbody", {}, view.evidence.map((item) => {
      const tone = item.status === "verified" ? "ok" : item.status === "failed" ? "bad" : "warn";
      return el("tr", {},
        el("td", { class: "mono" }, item.evidence_id),
        el("td", {}, badge(item.status, tone)),
        el("td", {}, `${item.source_kind}${item.hub_id ? " / " + item.hub_id : ""}`),
        el("td", {}, item.summary),
        el("td", {}, item.conditions || ""),
        el("td", { class: "mono" }, (item.sha256 ? item.sha256.slice(0, 16) + "…" : "") + (item.path ? "\n" + item.path : "")),
      );
    })),
  ));
}

function renderDispatches(view) {
  const box = $("dispatch-body");
  box.innerHTML = "";
  if (!view.dispatches.length) {
    box.append(el("p", { class: "muted" }, "还没有子派发。中枢提交 task_request 后出现在这里。"));
    return;
  }
  box.append(el("table", {},
    el("thead", {}, el("tr", {},
      el("th", {}, "请求键"), el("th", {}, "席位"), el("th", {}, "用途"),
      el("th", {}, "状态"), el("th", {}, "派发 ID"), el("th", {}, "结果"), el("th", {}, ""))),
    el("tbody", {}, view.dispatches.map((item) => {
      const counts = (item.result || {}).counts;
      const progress = item.progress || {};
      const reviewPhase = {
        hub_review_queued: "待审核", hub_task_review: "正在审核",
        hub_review_decided: "已出审核意见", hub_task_takeover: "升级接力",
      }[progress.raw_phase];
      const reviewStatus = reviewPhase && [progress.task_id, reviewPhase,
        progress.review_round && `第 ${progress.review_round} 轮`, progress.model, progress.outcome].filter(Boolean).join(" · ");
      const tone = item.state === "collected" ? "ok" : item.state === "failed" ? "bad" : "warn";
      return el("tr", { class: `dispatch-row ${item.state}` },
        el("td", { class: "mono" }, item.request_key),
        el("td", {}, item.hub_id),
        el("td", {}, item.purpose),
        el("td", {}, badge(item.state, tone)),
        el("td", { class: "mono" }, item.dispatch_id || "—"),
        el("td", { class: "mono" },
          counts
            ? JSON.stringify(counts)
            : (item.error || reviewStatus || (
                phaseLabel((item.progress || {}).phase)
                + (typeof (item.progress || {}).tool_calls === "number" ? ` ${item.progress.tool_calls} 次工具` : "")
              )),
          !counts && (item.state === "launched" || item.state === "launching") && (progress.tool || progress.thinking_excerpt)
            ? el("div", { class: "dispatch-live-note" }, [
                progress.tool ? `🔧 ${progress.tool}` : "",
                progress.thinking_excerpt ? `💭 ${progress.thinking_excerpt}` : "",
              ].filter(Boolean).join(" · "))
            : null,
        ),
        el("td", {}, (item.state === "launched" || item.state === "launching")
          ? el("button", { class: "tiny", onclick: () => interruptDispatch(item.request_key) }, "中断")
          : item.state === "uncertain"
          ? el("span", {},
            el("button", { class: "tiny", onclick: () => confirmDispatch(item.request_key, true) }, "确认已启动"),
            " ",
            el("button", { class: "tiny", onclick: () => confirmDispatch(item.request_key, false) }, "确认未启动"))
          : null),
      );
    })),
  ));
}

async function confirmDispatch(requestKey, launched) {
  const why = launched
    ? "确认这个派发其实已经创建，继续跟踪它？"
    : "确认这个派发从未创建，允许重新派发？";
  if (!window.confirm(why)) return;
  try {
    await api(`/api/runs/${state.runId}/dispatches/${encodeURIComponent(requestKey)}/confirm`, {
      method: "POST",
      body: JSON.stringify({ launched, actor: "owner" }),
    });
    await loadRun(state.runId, { keepTimeline: true });
  } catch (error) {
    window.alert(`确认派发失败：${error.message}`);
  }
}

function formatCost(costObj) {
  if (!costObj || costObj.status === "unpriced") return "订阅/未配价";
  const entries = Object.entries(costObj.by_currency || {});
  if (!entries.length) return "订阅/未配价";
  const sym = { USD: "$", CNY: "¥", RMB: "¥" };
  const text = entries.map(([cur, val]) => `${sym[cur] || cur + " "}${Number(val).toFixed(4)}`).join(" + ");
  return costObj.status === "partial" ? `${text}（含未配价项）` : text;
}

function formatHitRate(rate) {
  return typeof rate === "number" ? `${rate.toFixed(1)}%` : "—";
}

function renderUsage(view) {
  const box = $("usage-body");
  box.innerHTML = "";
  const byRole = view.usage_by_role || {};
  if (byRole.hub || byRole.sub || byRole.checker) {
    const hubR = byRole.hub || {};
    const subR = byRole.sub || {};
    const chkR = byRole.checker || {};
    const subHasTokens = Boolean(subR.tokens && typeof subR.tokens === "object");
    const chkHasTokens = Boolean(chkR.tokens && typeof chkR.tokens === "object");
    const subT = subHasTokens ? subR.tokens : {};
    const chkT = chkHasTokens ? chkR.tokens : {};
    const tokCell = (hasTokens, value) => (hasTokens ? String(value || 0) : "未上报");
    const roleRows = [
      {
        name: "Hub 中枢",
        calls: `${hubR.turns || 0} 轮`,
        inp: String(hubR.input_tokens || 0),
        out: String(hubR.output_tokens || 0),
        think: String(hubR.thinking_tokens || 0),
        cr: String(hubR.cache_read_tokens || 0),
        cw: String(hubR.cache_write_tokens || 0),
        hit: hubR.cache_hit_rate,
        cost: hubR.cost,
      },
      {
        name: "Sub 子代理（含 ADMS / 直连 / 接管）",
        calls: `${subR.tool_calls || 0} 工具`,
        inp: tokCell(subHasTokens, subT.input_tokens),
        out: tokCell(subHasTokens, subT.output_tokens),
        think: tokCell(subHasTokens, subT.thinking_tokens),
        cr: tokCell(subHasTokens, subT.cache_read_tokens),
        cw: tokCell(subHasTokens, subT.cache_write_tokens),
        hit: subR.cache_hit_rate,
        cost: subR.cost,
      },
      {
        name: "Checker 独立审校（含逐项审校）",
        calls: `${chkR.checker_calls || 0} 次`,
        inp: tokCell(chkHasTokens, chkT.input_tokens),
        out: tokCell(chkHasTokens, chkT.output_tokens),
        think: tokCell(chkHasTokens, chkT.thinking_tokens),
        cr: tokCell(chkHasTokens, chkT.cache_read_tokens),
        cw: tokCell(chkHasTokens, chkT.cache_write_tokens),
        hit: chkR.cache_hit_rate,
        cost: chkR.cost,
      },
    ];
    box.append(el("h2", {}, "三路统一用量、缓存命中率与费用口径"));
    box.append(el("table", { class: "usage-role-table" },
      el("thead", {}, el("tr", {},
        el("th", {}, "角色"), el("th", {}, "活动"), el("th", {}, "输入"), el("th", {}, "输出"),
        el("th", {}, "思考"), el("th", {}, "缓存命中"), el("th", {}, "缓存写入"),
        el("th", {}, "缓存命中率"), el("th", {}, "参考费用"))),
      el("tbody", {}, roleRows.map((r) => el("tr", {},
        el("td", {}, r.name),
        el("td", { class: "num" }, r.calls),
        el("td", { class: "num" }, String(r.inp)),
        el("td", { class: "num" }, String(r.out)),
        el("td", { class: "num" }, String(r.think)),
        el("td", { class: "num" }, String(r.cr)),
        el("td", { class: "num" }, String(r.cw)),
        el("td", { class: "num" }, formatHitRate(r.hit)),
        el("td", { class: "mono" }, formatCost(r.cost)),
      ))),
    ));
  }
  const totals = view.usage.totals;
  const rows = Object.entries(view.usage.per_hub);
  box.append(el("h2", {}, "按席用量（供应商返回值，缺失记 unknown）"));
  box.append(el("table", {},
    el("thead", {}, el("tr", {},
      el("th", {}, "席位"), el("th", {}, "轮次"), el("th", {}, "输入"), el("th", {}, "输出"),
      el("th", {}, "思考"), el("th", {}, "缓存命中"), el("th", {}, "缓存写入"), el("th", {}, "unknown 轮"))),
    el("tbody", {}, rows.map(([hubId, item]) =>
      el("tr", {},
        el("td", { class: "mono" }, hubId),
        el("td", { class: "num" }, String(item.turns)),
        el("td", { class: "num" }, String(item.input_tokens)),
        el("td", { class: "num" }, String(item.output_tokens)),
        el("td", { class: "num" }, String(item.thinking_tokens || 0)),
        el("td", { class: "num" }, String(item.cache_read_tokens)),
        el("td", { class: "num" }, String(item.cache_write_tokens)),
        el("td", { class: "num" }, String(item.unknown_usage_turns)),
      ))),
  ));
  box.append(el("p", { class: "muted" },
    `合计：轮次 ${totals.turns}，输入 ${totals.input_tokens}，输出 ${totals.output_tokens}，思考 ${totals.thinking_tokens || 0}，缓存命中 ${totals.cache_read_tokens}，unknown 轮 ${totals.unknown_usage_turns}`));
  const delivery = view.usage.delivery;
  const ratio = delivery.full_chars ? (100 * delivery.delivered_chars / delivery.full_chars).toFixed(1) + "%" : "—";
  box.append(el("h2", {}, "投递账本（剪枝后的净成本）"));
  box.append(el("p", {},
    `完整消息 ${delivery.full_chars} 字符 → 实际投递 ${delivery.delivered_chars} 字符（${ratio}，共 ${delivery.rows} 条收件记录）。`));
  box.append(el("p", { class: "muted" },
    "字符数与真实 token 用量分开记；未在 config.json 配置单价或订阅制 CLI 明确标注「订阅/未配价」。"));
}

/* ----------------------------------------------------------------- actions */

async function control(action) {
  try {
    await api(`/api/runs/${state.runId}/${action}`, { method: "POST", body: JSON.stringify({ actor: "owner" }) });
    await loadRun(state.runId, { keepTimeline: true });
  } catch (error) {
    window.alert(`${action} 失败：${error.message}`);
  }
}

async function approveCurrent() {
  const btn = $("btn-approve");
  const payload = {
    plan_id: btn.dataset.plan,
    version: Number(btn.dataset.version),
    plan_sha256: btn.dataset.sha,
    approver: "owner",
  };
  if (!payload.plan_id) return;
  if (state.view.run.workflow === "branched") {
    payload.branches = [...(state.branchChoice.get(payload.plan_sha256) || [])];
  }
  const choice = payload.branches
    ? `\n共用任务及所选分支：${payload.branches.join(", ") || "只执行共用任务"}` : "";
  const runId = state.runId;
  try {
    let handoff = "";
    if (payload.branches) {
      const preview = await api(`/api/runs/${runId}/handoff-preview`, {
        method: "POST", body: JSON.stringify(payload),
      });
      payload.handoff_sha256 = preview.manifest_sha256;
      const scopes = Object.entries(preview.scopes)
        .map(([id, scope]) => `${id}（${scope.task_ids.length} 项）`).join("、");
      const deferred = preview.needs_detail
        .map(task => `· ${task.title}（${task.reason}）`).join("\n");
      handoff = `\n执行清单：${scopes}\n交接摘要：${payload.handoff_sha256}`;
      if (deferred) handoff += `\n待补细节，暂缓派发：\n${deferred}`;
      const ready = Object.values(preview.task_slices).map(({ local }) =>
        `· ${local.title} → ${local.write_paths.join("、")} · 验收 ${local.acceptance.join("；")}`);
      if (ready.length) handoff += `\n\n可派发任务\n${ready.join("\n")}`;
      for (const [id, scope] of Object.entries(preview.scopes)) {
        const impact = Object.entries(scope.artifact_impact || {}).map(([path, item]) =>
          `· ${path} · ${item.state} ${item.reasons.join("；")} ${item.verifier || item.verification_task_key || ""}`);
        if (impact.length) handoff += `\n\n${id} 的旧工件\n${impact.join("\n")}`;
      }
    }
    if (!window.confirm(`签发 ${payload.plan_id} v${payload.version}？\nsha256=${payload.plan_sha256}${choice}${handoff}`)) return;
    await api(`/api/runs/${runId}/approve`, { method: "POST", body: JSON.stringify(payload) });
    if (state.runId === runId) await loadRun(runId, { keepTimeline: true });
  } catch (error) {
    window.alert(`批准失败：${error.message}`);
  }
}

async function supplementHandoff(taskId) {
  const runId = state.runId;
  const parent = state.view.handoff?.manifest_sha256;
  if (!parent) return;
  const clarification = window.prompt("输入要签发的任务澄清。适用的全局约束与原写入范围继续生效。");
  if (!clarification?.trim()) return;
  try {
    await api(`/api/runs/${runId}/handoff-supplement`, {
      method: "POST",
      body: JSON.stringify({ task_id: taskId, parent_sha256: parent, clarification: clarification.trim() }),
    });
    if (state.runId === runId) await loadRun(runId, { keepTimeline: true });
  } catch (error) {
    window.alert(`补签失败：${error.message}`);
  }
}

async function queueRepair(scope, fingerprint) {
  const runId = state.runId;
  const taskId = window.prompt("单任务修复填写已签发任务 ID。跨任务集成修复留空。");
  if (taskId === null) return;
  const paths = window.prompt("列出需返修的签发文件，用逗号分隔。");
  if (!paths?.trim()) return;
  const rationale = window.prompt("填写故障归因、复现和须保留的接口契约。");
  if (!rationale?.trim()) return;
  try {
    await api(`/api/runs/${runId}/branches/${encodeURIComponent(scope)}/repair`, {
      method: "POST",
      body: JSON.stringify({
        fingerprint, task_id: taskId.trim() || null,
        kind: taskId.trim() ? "targeted_subtask_repair" : "branch_integration_repair",
        paths: paths.split(/[,，]/).map(path => path.trim()).filter(Boolean), rationale: rationale.trim(),
      }),
    });
    if (state.runId === runId) await loadRun(runId, { keepTimeline: true });
  } catch (error) {
    window.alert(`返修派发失败：${error.message}`);
  }
}

async function diagnoseRepair(scope, fingerprint) {
  const runId = state.runId;
  try {
    const result = await api(`/api/runs/${runId}/branches/${encodeURIComponent(scope)}/diagnose`, {
      method: "POST", body: JSON.stringify({ fingerprint, queue_repair: true }),
    });
    window.alert(`${result.repair_queued ? "已派发" : "待处理"} · ${result.kind}\n${result.rationale}`);
    if (state.runId === runId) await loadRun(runId, { keepTimeline: true });
  } catch (error) {
    window.alert(`模型归因失败：${error.message}`);
  }
}

async function reviewProbe(scope, fingerprint) {
  const runId = state.runId;
  try {
    const result = await api(`/api/runs/${runId}/branches/${encodeURIComponent(scope)}/review-probe`, {
      method: "POST", body: JSON.stringify({ fingerprint }),
    });
    window.alert(`${result.verdict}\n${result.rationale}`);
    if (state.runId === runId) await loadRun(runId, { keepTimeline: true });
  } catch (error) {
    window.alert(`探针复核失败：${error.message}`);
  }
}

async function reconsiderBranch(scope, fingerprint) {
  const runId = state.runId;
  const assumption = window.prompt("填写验收证据推翻的设计假设。提交后将创建独立的二期讨论。");
  if (!assumption?.trim()) return;
  try {
    const child = await api(`/api/runs/${runId}/branches/${encodeURIComponent(scope)}/reconsider`, {
      method: "POST", body: JSON.stringify({ fingerprint, assumption: assumption.trim() }),
    });
    if (state.runId === runId) window.location.hash = `#/runs/${child.run.run_id}`;
  } catch (error) {
    window.alert(`发起重议失败：${error.message}`);
  }
}

async function retryBranch(scope, taskId, mode = null) {
  const promptText = mode === "review_only"
    ? `仅重跑 ${scope} 的平台审校与联合验收（不重跑子任务）？`
    : mode === "rerun_scope"
      ? `重跑 ${scope} 全部子任务并重新验收？`
      : mode === "retry_failed"
        ? `重试 ${scope} 本次派发的失败任务？仍有效的已通过结果将复用。`
        : (taskId ? `重试 ${scope} 的 ${taskId}？` : `继续 ${scope} 的原派发？`);
  if (!window.confirm(promptText)) return;
  try {
    const body = { task_id: taskId };
    if (mode) body.mode = mode;
    await api(`/api/runs/${state.runId}/branches/${encodeURIComponent(scope)}/retry`, {
      method: "POST", body: JSON.stringify(body),
    });
    await loadRun(state.runId, { keepTimeline: true, reconnect: true });
  } catch (error) {
    window.alert(`重试失败：${error.message}`);
  }
}

async function selectResult(scope, sha256) {
  if (!window.confirm(`采用 ${scope} 的这个验收结果？\nSHA-256 ${sha256}`)) return;
  try {
    await api(`/api/runs/${state.runId}/branches/${encodeURIComponent(scope)}/select`, {
      method: "POST", body: JSON.stringify({ result_sha256: sha256 }),
    });
    await loadRun(state.runId, { keepTimeline: true });
  } catch (error) {
    window.alert(`选型失败：${error.message}`);
  }
}

/* ------------------------------------------------------------------- forms */

let taskMeta;

function renderPreflightSummary() {
  const strip = $("f-preflight");
  if (!strip || !taskMeta?.preflight?.adapters) return;
  strip.replaceChildren();
  const labels = taskMeta.adapter_labels || { codex: "Codex", claude: "Claude Code", dsh: "DSH", antigravity: "Antigravity", mock: "离线" };
  for (const [name, info] of Object.entries(taskMeta.preflight.adapters)) {
    const ok = Boolean(info.available);
    const tip = ok ? `${labels[name] || name} 就绪 (${info.backend || "ok"})` : (info.missing || []).join("；");
    strip.append(el("span", { class: `seat-state ${ok ? "ok" : "bad"}`, title: tip },
      `${labels[name] || name} ${ok ? "✓" : "✗"}`));
  }
}

function updateSubRouteBadge() {
  const select = $("f-sub-route");
  const badge = $("f-sub-state");
  if (!select || !badge || !taskMeta) return;
  const profileName = $("f-profile")?.value;
  const defaultRoute = taskMeta.sub_defaults?.[profileName] || "official-flash";
  const effectiveRoute = select.value || defaultRoute;
  const check = taskMeta.preflight?.routes?.[effectiveRoute];
  if (!check) {
    badge.className = "seat-state";
    badge.textContent = "未知";
    badge.title = "";
  } else if (check.available) {
    badge.className = "seat-state ok";
    badge.textContent = "就绪";
    badge.title = `ADMS 子代理：${effectiveRoute}（后端：${check.backend || "ok"}）`;
  } else {
    badge.className = "seat-state bad";
    badge.textContent = "不可用";
    badge.title = (check.missing || []).join("；");
  }
}

function renderSubRouteControl(keepSelection = false) {
  const select = $("f-sub-route");
  if (!select || !taskMeta) return;
  const prev = keepSelection ? select.value : "";
  const profileName = $("f-profile")?.value;
  const defaultRoute = taskMeta.sub_defaults?.[profileName] || "official-flash";
  const defaultInfo = taskMeta.routes?.[defaultRoute];
  const labels = taskMeta.adapter_labels || { codex: "Codex", claude: "Claude Code", dsh: "DSH", antigravity: "Antigravity", mock: "离线" };
  const routeChecks = taskMeta.preflight?.routes || {};
  const defaultSummary = defaultInfo
    ? `${labels[defaultInfo.adapter] || defaultInfo.adapter} · ${defaultInfo.model}${defaultInfo.reasoning ? ` · ${defaultInfo.reasoning}` : ""}`
    : defaultRoute;
  select.replaceChildren(el("option", { value: "" }, `默认（${defaultSummary}）`));
  for (const choice of taskMeta.adms_sub_routes || []) {
    const check = routeChecks[choice.route];
    const mark = check && !check.available ? " [不可用]" : "";
    select.append(el("option", { value: choice.route }, `${choice.label}（${choice.route}）${mark}`));
  }
  const allowed = new Set(["", ...(taskMeta.adms_sub_routes || []).map((c) => c.route)]);
  select.value = allowed.has(prev) ? prev : "";
  updateSubRouteBadge();
}

function renderReviewEffort(previous) {
  const route = $("f-review-route").value;
  const effort = $("f-review-effort");
  const defaultRoute = taskMeta?.task_review?.default || null;
  const available = taskMeta?.reasoning_choices?.[route] || [];
  effort.replaceChildren(...available.map((item) => el("option", { value: item }, item)));
  const initial = (
    defaultRoute && route === defaultRoute.route_name
      ? defaultRoute.reasoning
      : taskMeta?.routes?.[route]?.reasoning
  ) || "high";
  effort.value = available.includes(previous)
    ? previous
    : (available.includes(initial) ? initial : (available[0] || ""));
  effort.disabled = available.length === 0;
}

function renderReviewControls(keepSelections) {
  const container = $("f-review-controls");
  if (!container || !taskMeta) return;
  const policy = taskMeta.task_review;
  const subOverride = ($("f-sub-route")?.value || "").trim();
  const effSubName = subOverride || taskMeta.sub_defaults?.[$("f-profile").value] || "official-flash";
  const effSubRoute = taskMeta.routes?.[effSubName];
  const mock = effSubName === "mock" || effSubRoute?.adapter === "mock";
  container.classList.toggle("hidden", !policy || mock);
  if (!policy || mock) return;
  const select = $("f-review-route");
  const previous = keepSelections ? select.value : "";
  const previousEffort = keepSelections ? $("f-review-effort").value : "";
  const labels = { "antigravity-neon": "AGY Neon", "codex-astra": "Codex Astra" };
  const choices = policy.choices || [];
  select.replaceChildren(...choices.map((name) => {
    const unavailable = taskMeta.preflight?.routes?.[name]?.available === false;
    return el("option", { value: name }, (labels[name] || name) + (unavailable ? " [不可用]" : ""));
  }));
  const fallbackChoice = policy.default?.route_name || choices[0] || "";
  select.value = choices.includes(previous) ? previous : fallbackChoice;
  let warnEl = container.querySelector(".review-policy-warn");
  if (policy.error) {
    if (!warnEl) {
      warnEl = el("div", { class: "err review-policy-warn" });
      container.append(warnEl);
    }
    warnEl.textContent = `审核默认档位校准异常：${policy.error}`;
  } else if (warnEl) {
    warnEl.remove();
  }
  renderReviewEffort(previousEffort);
}

function renderSeatControls(keepSelections = false) {
  renderPreflightSummary();
  renderSubRouteControl(keepSelections);
  renderReviewControls(keepSelections);
  const catalogNote = $("f-catalog-note");
  const dynamicRoutes = taskMeta.model_catalog?.dynamic_routes || [];
  const dynamicByName = Object.fromEntries(dynamicRoutes.map((d) => [d.route_name, d]));
  if (catalogNote) {
    const cal = taskMeta.model_catalog?.calibrated || {};
    const calList = Object.entries(cal).filter(([, v]) => v).map(([k]) => k);
    catalogNote.textContent = calList.length
      ? `本机模型目录已校准：${calList.join(" / ")}（动态新发现 ${dynamicRoutes.length} 个模型，不支持的推理档提交时强校验拦截）。`
      : "当前未命中本机动态模型目录，推理档按静态规则回退（未校准）。";
  }
  const box = $("f-seats");
  const previous = keepSelections ? Object.fromEntries([...box.children].map((row) => [row.dataset.seat, {
    route: row.querySelector(".seat-route").value,
    effort: row.querySelector(".seat-effort").value,
  }])) : {};
  const preset = taskMeta.seat_defaults[$("f-profile").value];
  const labels = taskMeta.adapter_labels || { codex: "Codex", claude: "Claude Code", dsh: "DSH", antigravity: "Antigravity", mock: "离线" };
  const routeChecks = taskMeta.preflight?.routes || {};
  const adapterChecks = taskMeta.preflight?.adapters || {};
  box.replaceChildren();
  for (const seat of "ABCDE".slice(0, Number($("f-seat-count").value))) {
    const route = el("select", { class: "seat-route", "aria-label": `席位 ${seat} 模型` });
    const effort = el("select", { class: "seat-effort", "aria-label": `席位 ${seat} 推理档` });
    const stateBadge = el("span", { class: "seat-state" }, "—");
    const presetContainer = dynamicRoutes.length
      ? el("optgroup", { label: "预设线路（config.json）" })
      : route;
    for (const [key, value] of Object.entries(taskMeta.routes)) {
      const check = routeChecks[key];
      const mark = check && !check.available ? " [不可用]" : "";
      presetContainer.append(el("option", { value: key }, `${labels[value.adapter] || value.adapter} · ${value.model}（${key}）${mark}`));
    }
    if (dynamicRoutes.length) {
      route.append(presetContainer);
      const dynGroup = el("optgroup", { label: "本机目录新发现模型（动态）" });
      for (const item of dynamicRoutes) {
        const aCheck = adapterChecks[item.adapter];
        const mark = aCheck && !aCheck.available ? " [不可用]" : "";
        dynGroup.append(el("option", { value: item.route_name },
          `${labels[item.adapter] || item.adapter} · ${item.display_name || item.base_model}（${item.base_model}）${mark}`));
      }
      route.append(dynGroup);
    }
    const validRoutes = new Set([...Object.keys(taskMeta.routes || {}), ...Object.keys(dynamicByName)]);
    const preferredRoute = previous[seat]?.route;
    route.value = (preferredRoute && validRoutes.has(preferredRoute))
      ? preferredRoute
      : (preset.seats[seat] || preset.hub);
    const showEfforts = (selected = "") => {
      const dyn = dynamicByName[route.value];
      const configured = dyn ? dyn.default_effort : taskMeta.routes[route.value]?.reasoning;
      const choices = taskMeta.reasoning_choices[route.value] || [];
      const isCalibrated = taskMeta.reasoning_calibrated?.[route.value];
      effort.replaceChildren(el("option", { value: "" }, configured ? `默认 · ${configured}` : "线路默认"));
      for (const value of choices) effort.append(el("option", { value }, value));
      effort.value = choices.includes(selected) ? selected : "";
      effort.disabled = choices.length === 0;
      const check = dyn ? adapterChecks[dyn.adapter] : routeChecks[route.value];
      const calSuffix = isCalibrated === false ? "（未校准）" : "";
      if (!check) {
        stateBadge.className = "seat-state";
        stateBadge.textContent = "未知";
        stateBadge.title = "";
      } else if (check.available) {
        stateBadge.className = "seat-state ok";
        stateBadge.textContent = isCalibrated === false ? "就绪*" : "就绪";
        stateBadge.title = `后端：${check.backend || "ok"}${calSuffix}`;
      } else {
        stateBadge.className = "seat-state bad";
        stateBadge.textContent = "不可用";
        stateBadge.title = (check.missing || []).join("；");
      }
    };
    route.addEventListener("change", () => showEfforts());
    showEfforts(previous[seat]?.effort);
    box.append(el("div", { class: "seat-row", "data-seat": seat }, el("strong", {}, seat), route, effort, stateBadge));
  }
}

async function refreshModelCatalog() {
  const btn = $("f-refresh-catalog");
  if (!btn || btn.disabled) return;
  btn.disabled = true;
  const oldText = btn.textContent;
  btn.textContent = "刷新中…";
  try {
    taskMeta = await api("/api/meta?refresh=1");
    const profileSel = $("f-profile");
    if (profileSel && (!profileSel.options.length || !taskMeta.profiles.includes(profileSel.value))) {
      const prev = profileSel.value;
      profileSel.innerHTML = "";
      for (const profile of taskMeta.profiles) profileSel.append(el("option", { value: profile }, profile));
      if (taskMeta.profiles.includes(prev)) profileSel.value = prev;
    }
    $("f-error").classList.add("hidden");
    renderSeatControls(true);
    $("f-submit").disabled = false;
  } catch (error) {
    $("f-error").textContent = `刷新模型目录失败：${error.message}`;
    $("f-error").classList.remove("hidden");
  } finally {
    btn.textContent = oldText;
    btn.disabled = false;
  }
}

async function openNewRun() {
  state.submitIdempotencyKey = null;
  state.submitPayloadSig = null;
  $("modal").classList.remove("hidden");
  $("f-error").classList.add("hidden");
  $("f-submit").disabled = true;
  try {
    const meta = await api("/api/meta");
    taskMeta = meta;
    const select = $("f-profile");
    const previousProfile = select.value;
    select.innerHTML = "";
    for (const profile of meta.profiles) select.append(el("option", { value: profile }, profile));
    if (meta.profiles.includes(previousProfile)) select.value = previousProfile;
    renderSeatControls();
    $("f-submit").disabled = false;
    $("meta-line").textContent =
      `config: ${meta.config_path || "（默认）"} · adms: ${meta.adms.multi_py_present ? "ok" : "缺失"}`;
  } catch (error) {
    $("f-error").textContent = `读取配置失败：${error.message}`;
    $("f-error").classList.remove("hidden");
  }
}

async function submitNewRun() {
  const submitBtn = $("f-submit");
  if (state.submittingNewRun || submitBtn.disabled) return;
  state.submittingNewRun = true;
  submitBtn.disabled = true;
  $("f-error").classList.add("hidden");
  const file = $("f-file").value.trim();
  const task = $("f-task").value.trim();
  const payload = {
    project_dir: $("f-project-dir").value.trim() || undefined,
    task_file: file || undefined,
    task: task || undefined,
    goal: $("f-goal").value.trim() || undefined,
    acceptance: $("f-acceptance").value.split("\n").map((s) => s.trim()).filter(Boolean),
    profile: $("f-profile").value,
    constraints: $("f-constraints").value.split("\n").map((s) => s.trim()).filter(Boolean),
    preferences: $("f-preferences").value.split("\n").map((s) => s.trim()).filter(Boolean),
  };
  try {
    if (task && !file && !payload.project_dir) throw new Error("粘贴任务正文时请填写任务工作目录。");
    const seats = Object.create(null);
    for (const row of $("f-seats").children) {
      seats[row.dataset.seat] = {
        route: row.querySelector(".seat-route").value,
        reasoning: row.querySelector(".seat-effort").value || undefined,
      };
    }
    payload.limits = { hubs: Object.keys(seats), workflow: "branched" };
    payload.seat_routes = seats;
    const subRoute = ($("f-sub-route")?.value || "").trim();
    if (subRoute) payload.sub_route = subRoute;
    const reviewControls = $("f-review-controls");
    if (reviewControls && !reviewControls.classList.contains("hidden")) {
      payload.review_route = { route: $("f-review-route").value, reasoning: $("f-review-effort").value || undefined };
    }
    const body = JSON.stringify(payload);
    if (!state.submitIdempotencyKey || state.submitPayloadSig !== body) {
      state.submitIdempotencyKey = makeIdempotencyKey();
      state.submitPayloadSig = body;
    }
    const view = await api("/api/runs", {
      method: "POST",
      headers: { "Idempotency-Key": state.submitIdempotencyKey },
      body,
    });
    state.submitIdempotencyKey = null;
    state.submitPayloadSig = null;
    $("modal").classList.add("hidden");
    $("f-file").value = "";
    $("f-task").value = "";
    $("f-goal").value = "";
    $("f-acceptance").value = "";
    await openRun(view.run.run_id);
  } catch (error) {
    $("f-error").textContent = `提交失败：${error.message}`;
    $("f-error").classList.remove("hidden");
  } finally {
    state.submittingNewRun = false;
    submitBtn.disabled = false;
  }
}

/* -------------------------------------------------------------------- boot */

function bind() {
  const desktop = window.chrome?.webview;
  if (desktop) {
    for (const id of ["f-pick-project", "f-pick-task", "btn-run-folder"]) $(id).classList.remove("hidden");
    $("f-pick-project").addEventListener("click", () => desktop.postMessage({
      action: "pick-project", path: $("f-project-dir").value.trim(),
    }));
    $("f-pick-task").addEventListener("click", () => desktop.postMessage({
      action: "pick-task", path: $("f-project-dir").value.trim(),
    }));
    $("btn-run-folder").addEventListener("click", () => desktop.postMessage({
      action: "open-run-folder", path: state.view?.run?.run_dir || "",
    }));
    desktop.addEventListener("message", ({ data }) => {
      const input = { "pick-project": "f-project-dir", "pick-task": "f-file" }[data.action];
      if (input && typeof data.path === "string") $(input).value = data.path;
    });
  }
  $("btn-new").addEventListener("click", openNewRun);
  $("f-profile").addEventListener("change", () => taskMeta && renderSeatControls());
  $("f-seat-count").addEventListener("change", () => taskMeta && renderSeatControls(true));
  $("f-sub-route")?.addEventListener("change", () => {
    updateSubRouteBadge();
    renderReviewControls(true);
  });
  $("f-review-route")?.addEventListener("change", () => renderReviewEffort());
  $("f-refresh-catalog")?.addEventListener("click", refreshModelCatalog);
  $("f-cancel").addEventListener("click", () => {
    state.submitIdempotencyKey = null;
    state.submitPayloadSig = null;
    $("modal").classList.add("hidden");
  });
  $("f-submit").addEventListener("click", submitNewRun);
  $("btn-refresh").addEventListener("click", () => state.runId && loadRun(state.runId, { reset: true }));
  $("btn-pause").addEventListener("click", () => control("pause"));
  $("btn-resume").addEventListener("click", () => control("resume"));
  $("btn-cancel").addEventListener("click", () => {
    if (window.confirm("取消这个运行？在途派发按既有边界收尾。")) control("cancel");
  });
  $("btn-approve").addEventListener("click", approveCurrent);
  $("plan-choice").addEventListener("change", (event) => {
    state.planChoice = event.target.value;
    if (state.view) renderView(state.view);
  });
  $("filter-quiet").addEventListener("change", (event) => {
    state.quiet = event.target.checked;
    rerenderTimeline();
  });
  for (const tab of document.querySelectorAll(".tab")) {
    tab.addEventListener("click", () => {
      for (const other of document.querySelectorAll(".tab")) other.classList.remove("active");
      tab.classList.add("active");
      for (const panel of document.querySelectorAll(".tab-panel")) panel.classList.remove("active");
      $(`tab-${tab.dataset.tab}`).classList.add("active");
    });
  }
  window.addEventListener("hashchange", () => {
    const match = location.hash.match(/^#\/runs\/(.+)$/);
    if (match && match[1] !== state.runId) openRun(match[1]);
  });
}

async function pollHealth() {
  try {
    const health = await api("/api/health");
    $("health-dot").className = "dot ok";
    $("health-text").textContent = `服务就绪 · pid ${health.pid} · ${health.server_time}`;
  } catch (error) {
    $("health-dot").className = "dot bad";
    $("health-text").textContent = `服务不可达：${error.message}`;
  }
}

async function boot() {
  bind();
  await pollHealth();
  setInterval(pollHealth, 10000);
  const runs = await loadRunList();
  const match = location.hash.match(/^#\/runs\/(.+)$/);
  const newest = window.chrome?.webview &&
    (runs.find((run) => !["completed", "failed", "cancelled"].includes(run.phase)) || runs[0]);
  const runId = match?.[1] || newest?.run_id;
  if (runId) await loadRun(runId, { reset: true });
}
boot();
