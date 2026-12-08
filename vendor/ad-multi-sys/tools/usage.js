// Sum each persisted assistant message's usage once; do not count stream copies.
// A9: also report sessions that were recorded but could not be found/read, and a
// per-task table that sums every attempt of a task (submission + revisions).
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');

const [project, home] = process.argv.slice(2);
if (!project || !home) {
  console.error('usage: node usage.js PROJECT DSH_HOME');
  process.exit(2);
}

const ROLE_WORKSPACE = /^(subagent-\d+|subc-\d+-\d+|check-agent-\d+)$/;
const TOKEN_KEYS = ['inputTokens', 'outputTokens', 'cacheReadTokens', 'cacheWriteTokens', 'totalTokens'];
const USAGE_KEYS = ['messages', 'cacheTelemetryMessages', ...TOKEN_KEYS];
const roles = new Map();

function roleOf(workspace) {
  return workspace.startsWith('check-agent-') ? 'check' : 'sub';
}
function newTotals() {
  const value = {sessions: 0, messages: 0, cacheTelemetryMessages: 0};
  for (const key of TOKEN_KEYS) value[key] = 0;
  return value;
}
function addUsage(target, usage) {
  target.messages += 1;
  if (typeof usage.cacheReadTokens === 'number') target.cacheTelemetryMessages += 1;
  for (const key of TOKEN_KEYS) target[key] += usage[key] || 0;
}

function addSession(target, usage) {
  target.sessions += 1;
  for (const key of USAGE_KEYS) target[key] += usage[key] || 0;
}

function withCacheRate(row) {
  const promptTokens = row.inputTokens + row.cacheReadTokens + row.cacheWriteTokens;
  const complete = row.messages > 0 && row.cacheTelemetryMessages === row.messages;
  const inputCacheReadPercent = complete && promptTokens
    ? Math.round(1000 * row.cacheReadTokens / promptTokens) / 10
    : null;
  return {...row, promptTokens, inputCacheReadPercent};
}

// Collect every persisted result once and group by session id.
const records = new Map();
const resultErrors = [];
let projectDirs = [];
try {
  projectDirs = fs.readdirSync(project, {withFileTypes: true});
} catch (error) {
  resultErrors.push({path: project, error: String(error.message || error)});
}
for (const entry of projectDirs) {
  if (!entry.isDirectory() || !ROLE_WORKSPACE.test(entry.name)) continue;
  const runs = path.join(project, entry.name, 'runs');
  if (!fs.existsSync(runs)) continue;
  let runDirs = [];
  try {
    runDirs = fs.readdirSync(runs);
  } catch (error) {
    resultErrors.push({path: runs, error: String(error.message || error)});
    continue;
  }
  for (const dir of runDirs) {
    const file = path.join(runs, dir, 'result.json');
    if (!fs.existsSync(file)) continue;
    let result;
    try {
      result = JSON.parse(fs.readFileSync(file, 'utf8'));
    } catch (error) {
      resultErrors.push({path: file, error: 'invalid_result_json: ' + String(error.message || error)});
      continue;
    }
    const sessionId = result.session_id;
    if (!sessionId) continue;
    let record = records.get(sessionId);
    if (!record) {
      record = {
        session_id: sessionId,
        workspace: entry.name,
        role: roleOf(entry.name),
        provider: result.provider || null,
        model: result.model || null,
        task: String(result.task || '').slice(0, 240),
        task_id: result.task_id || null,
        result_files: [],
      };
      records.set(sessionId, record);
    }
    if (result.provider && record.provider !== result.provider) record.provider = record.provider ? 'mixed' : result.provider;
    if (result.model && record.model !== result.model) record.model = record.model ? 'mixed' : result.model;
    record.result_files.push(file);
  }
}

const totals = {sub: newTotals(), check: newTotals()};
const skippedSessions = [];
const skippedKeys = new Set();
function skip(sessionId, reason, extra) {
  const key = sessionId + '\u0000' + reason;
  if (skippedKeys.has(key)) return;
  skippedKeys.add(key);
  const record = records.get(sessionId) || {};
  skippedSessions.push({
    session_id: sessionId,
    workspace: record.workspace || extra.workspace || null,
    role: record.role || extra.role || null,
    reason,
    ...extra,
  });
}

const foundSessions = new Map();
const sessionsRoot = path.join(home, 'sessions');
if (records.size && !fs.existsSync(sessionsRoot)) {
  for (const sessionId of records.keys()) skip(sessionId, 'sessions_root_missing', {sessions_root: sessionsRoot});
} else if (fs.existsSync(sessionsRoot)) {
  let parents = [];
  try {
    parents = fs.readdirSync(sessionsRoot, {withFileTypes: true});
  } catch (error) {
    for (const sessionId of records.keys()) skip(sessionId, 'sessions_root_unreadable', {error: String(error.message || error)});
  }
  for (const parent of parents) {
    if (!parent.isDirectory()) continue;
    const parentPath = path.join(sessionsRoot, parent.name);
    let sessionIds = [];
    try {
      sessionIds = fs.readdirSync(parentPath);
    } catch (error) {
      continue;
    }
    for (const sessionId of sessionIds) {
      if (!records.has(sessionId) || foundSessions.has(sessionId)) continue;
      const file = path.join(parentPath, sessionId, 'session.v4.jsonl.zstd');
      if (!fs.existsSync(file)) continue;
      let lines;
      try {
        lines = zlib.zstdDecompressSync(fs.readFileSync(file)).toString('utf8').split('\n');
      } catch (error) {
        skip(sessionId, 'decompress_failed', {file, error: String(error.message || error)});
        continue;
      }
      const sum = newTotals();
      sum.sessions = 1;
      const first = newTotals();
      const later = newTotals();
      let firstAssistant = true;
      for (const line of lines) {
        let row;
        try {
          row = JSON.parse(line);
        } catch {
          continue;
        }
        if (row.type !== 'assistant/message') continue;
        const target = firstAssistant ? first : later;
        firstAssistant = false;
        const usage = row.data && row.data.usage;
        addUsage(target, usage || {});
        if (usage) addUsage(sum, usage);
      }
      foundSessions.set(sessionId, {...sum, file, first, later});
    }
  }
  const alreadySkipped = new Set(skippedSessions.map((item) => item.session_id));
  for (const sessionId of records.keys()) {
    if (!foundSessions.has(sessionId) && !alreadySkipped.has(sessionId)) {
      skip(sessionId, 'session_file_not_found', {sessions_root: sessionsRoot});
    }
  }
}

// Aggregate global totals and the per-task table from the same found sessions.
const perTask = new Map();
const byRoute = new Map();
for (const [sessionId, record] of records) {
  const taskKey = record.task_id || record.workspace;
  let row = perTask.get(taskKey);
  if (!row) {
    row = {
      workspace: record.workspace,
      role: record.role,
      task: record.task,
      task_id: record.task_id,
      ...newTotals(),
      session_ids: [],
      skipped_session_ids: [],
    };
    perTask.set(taskKey, row);
  }
  const usage = foundSessions.get(sessionId);
  if (!usage) {
    row.skipped_session_ids.push(sessionId);
    continue;
  }
  addSession(row, usage);
  row.session_ids.push(sessionId);
  addSession(totals[record.role], usage);
  const key = JSON.stringify([record.provider, record.model, record.role]);
  if (!byRoute.has(key)) {
    byRoute.set(key, {provider: record.provider, model: record.model, role: record.role,
      ...newTotals(), first: newTotals(), later: newTotals()});
  }
  const route = byRoute.get(key);
  addSession(route, usage);
  addSession(route.first, usage.first);
  addSession(route.later, usage.later);
  if (usage.first.messages) route.first.sessions += 1;
  if (usage.later.messages) route.later.sessions += 1;
}

const perTaskRows = Array.from(perTask.values()).sort((a, b) => a.workspace.localeCompare(b.workspace));
const perTaskTotalTokens = perTaskRows.reduce((sum, row) => sum + row.totalTokens, 0);
const globalTotalTokens = totals.sub.totalTokens + totals.check.totalTokens;
console.log(JSON.stringify({
  totals: {sub: withCacheRate(totals.sub), check: withCacheRate(totals.check)},
  by_route: Array.from(byRoute.values(), (row) => ({
    ...withCacheRate(row), first: withCacheRate(row.first), later: withCacheRate(row.later),
  })),
  recorded_sessions: records.size,
  found_sessions: foundSessions.size,
  skipped_sessions: skippedSessions,
  per_task: perTaskRows.map(withCacheRate),
  reconciliation: {
    per_task_totalTokens: perTaskTotalTokens,
    global_totalTokens: globalTotalTokens,
    matches: perTaskTotalTokens === globalTotalTokens,
  },
  result_errors: resultErrors,
  note: 'Persisted assistant-message usage only. Cache-read share uses reported prompt tokens (input + cache reads + cache writes); null means telemetry is incomplete or empty. Billing and main-central usage are not included.',
}, null, 2));
