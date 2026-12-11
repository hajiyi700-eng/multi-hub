"""Local DSH session dispatcher for a human-controlled central agent."""
import argparse, ast, base64, concurrent.futures, contextlib, ctypes, datetime, fnmatch, hashlib, hmac, inspect, json, os, pathlib, secrets, shutil, subprocess, sys, tempfile, time, uuid, threading
import itertools, yaml, re
from queue import Queue
import local_tools

class ConfigLoader(yaml.SafeLoader):
    pass
ConfigLoader.yaml_implicit_resolvers = {k: [(tag, rx) for tag, rx in v if tag != "tag:yaml.org,2002:bool"] for k, v in yaml.SafeLoader.yaml_implicit_resolvers.items()}
ConfigLoader.add_implicit_resolver("tag:yaml.org,2002:bool", re.compile(r"^(?:true|false|True|False|TRUE|FALSE)$"), list("tTfF"))

# A2: environment overrides keep the original desktop install as the fallback.
_DEFAULT_DSH_ROOT = pathlib.Path.home() / "Desktop" / "dsh"
DSH = pathlib.Path(os.environ.get("DSH_ROOT") or _DEFAULT_DSH_ROOT).expanduser()   # dsh 安装根
HOME = pathlib.Path(os.environ.get("DSH_HOME") or (DSH / ".dsh-home")).expanduser()   # 尊重宿主已有 DSH_HOME
NODE = pathlib.Path(os.environ.get("DSH_NODE") or (DSH / ".runtime/node/node.exe")).expanduser()
BIN = pathlib.Path(os.environ.get("DSH_BIN") or (DSH / ".runtime/app/node_modules/@deepseek-ai/dsh/lib/bin.js")).expanduser()
WEB_PATCH = HOME / "profiles/web/cordis.patch.yml"
ALLOCATION_LOCK = threading.Lock()
_HANDOFF_LOCK = threading.Lock()

# C11: unified sub-agent executor contract.  A job may declare "adapter"
# (default "dsh").  The host normalises each attempt to one JSON task message;
# the adapter speaks JSON Lines:
#   host -> adapter stdin (one line, then EOF):
#     {"type":"task","protocol":1,"task":"...","workspace":"subagent-1",
#      "role":"subagent","job":{...}}
#   adapter -> host stdout (zero or more lines):
#     {"type":"reply", ...}                                  progress/diagnostics
#     {"type":"final","status":"completed","text":"...",     terminal result
#      "session_id":"..."}
# The host streams stdout into runs/<stamp>/events.jsonl and derives
# status/exit_code/final/session_id from it; stderr stays free text.  The
# built-in "dsh" adapter keeps the existing native DSH headless invocation
# (prompt on stdin, DSH JSONL events on stdout), so legacy jobs are unchanged.
# "mock" is a deterministic Python subprocess that speaks the JSONL contract
# exactly and is used for contract/isomorphism tests.  Real pi-mono (pi.dev)
# and Codex adapters are follow-up work.
ADAPTER_PROTOCOL=1
SUB_ADAPTERS=("dsh","mock","antigravity","codex")
DEFAULT_SUB_ADAPTER="dsh"
ADMS_SUB_MODEL_ROUTES={
    ("deepseek-official","deepseek-flash"):("dsh","high"),
    ("antigravity","gemini-4-hydrogen-high"):("antigravity","high"),
    ("codex-local","gpt-6.2-sol"):("codex","high"),
}
ADMS_SUB_MODEL_ALIASES={
    ("antigravity","gemini-4-hydrogen"):("antigravity","gemini-4-hydrogen-high"),
}
_ADMS_HYDROGEN_EFFORTS=("low","medium","high","xhigh")
_ADMS_SOL_EFFORTS=("low","medium","high","xhigh","max","ultra")
_ADMS_FLASH_EFFORTS=("low","high","max")
_ADMS_HYDROGEN_SLUG_RE=re.compile(r"^gemini-4-hydrogen-(low|medium|high|xhigh)$")


def now(): return datetime.datetime.now().isoformat(timespec="seconds")
def read(p): return json.loads(p.read_text(encoding="utf-8-sig"))
def write(p, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(p.name + "." + uuid.uuid4().hex + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(p)
def root_path(p): return pathlib.Path(p).expanduser().resolve()
def state_path(root): return root / "main" / "multi-state.json"
@contextlib.contextmanager
def project_lock(root):
    # Shared across independent central processes as well as worker threads.
    with ALLOCATION_LOCK:
        lockpath=root/"main"/"allocation.lock"
        with lockpath.open("a+b") as f:
            f.seek(0,2)
            if f.tell()==0:f.write(b"0");f.flush()
            f.seek(0)
            if os.name=="nt":
                import msvcrt
                msvcrt.locking(f.fileno(),msvcrt.LK_LOCK,1)
            else:
                import fcntl
                fcntl.flock(f,fcntl.LOCK_EX)
            try:yield
            finally:
                f.seek(0)
                if os.name=="nt":msvcrt.locking(f.fileno(),msvcrt.LK_UNLCK,1)
                else:fcntl.flock(f,fcntl.LOCK_UN)
# C6: append-only logs.  All multi-writer files use one cross-thread (and
# cross-process on Windows) byte-range lock helper instead of ad-hoc opens.
_FILE_LOCKS={}
_FILE_LOCKS_GUARD=threading.Lock()
def _thread_file_lock(path):
    key=os.path.normcase(str(pathlib.Path(path).resolve(strict=False)))
    with _FILE_LOCKS_GUARD:
        lock=_FILE_LOCKS.get(key)
        if lock is None:
            lock=threading.Lock();_FILE_LOCKS[key]=lock
        return lock

@contextlib.contextmanager
def file_lock(path):
    path=pathlib.Path(path)
    lock=_thread_file_lock(path)
    with lock:
        path.parent.mkdir(parents=True,exist_ok=True)
        with path.open("a+b") as f:
            f.seek(0,2)
            if f.tell()==0:f.write(b"0");f.flush()
            f.seek(0)
            if os.name=="nt":
                import msvcrt
                msvcrt.locking(f.fileno(),msvcrt.LK_LOCK,1)
            else:
                import fcntl
                fcntl.flock(f,fcntl.LOCK_EX)
            try:yield
            finally:
                f.seek(0)
                if os.name=="nt":msvcrt.locking(f.fileno(),msvcrt.LK_UNLCK,1)
                else:fcntl.flock(f,fcntl.LOCK_UN)

# C6: handoff rotation threshold.  The active file always stays
# main/handoff.jsonl; the sealed file is main/handoff.<ts>.jsonl.
HANDOFF_ROTATE_BYTES=1024*1024
ENTRY_TYPES=("dispatch","review","revision","final","checkpoint")
ENTRIES_RELATIVE="main/entries.jsonl"

def _handoff_size(path):
    try:return path.stat().st_size
    except OSError:return 0

def rotate_handoff(root,limit=None,force=False):
    """C6: seal the active handoff log once it exceeds the size limit.

    Rotation happens before a new line is appended, so an active handoff.jsonl
    is always present after the first event and no event is lost.
    """
    path=pathlib.Path(root)/"main"/"handoff.jsonl"
    limit=HANDOFF_ROTATE_BYTES if limit is None else int(limit)
    if not path.is_file():return None
    if not force and _handoff_size(path)<limit:return None
    stamp=datetime.datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    target=path.with_name(f"handoff.{stamp}.jsonl")
    suffix=1
    while target.exists():
        target=path.with_name(f"handoff.{stamp}-{suffix}.jsonl");suffix+=1
    path.replace(target)
    # Recreate the active file so observers never see a transient missing file.
    path.touch()
    return target

def event(root, kind, **data):
    # Serialize concurrent appends: B7 can run several helpers at once, and an
    # interleaved handoff line would break every observer/test that parses it.
    line=json.dumps({"time":now(),"event":kind,**data},ensure_ascii=False)+"\n"
    main=pathlib.Path(root)/"main"
    main.mkdir(parents=True,exist_ok=True)
    with _HANDOFF_LOCK:
        with file_lock(main/"handoff.lock"):
            rotate_handoff(root)
            with (main/"handoff.jsonl").open("a",encoding="utf-8") as f:f.write(line)

# B6: unified event stream.  Every DSH JSONL event parsed while a child runs is
# appended to <project>/main/events.jsonl in one stable shape, so `status`,
# `dispatches`, `resume` and the B2 token budget all consume the same file.
UNIFIED_EVENTS_RELATIVE="main/events.jsonl"
_TOKEN_FIELDS=("inputTokens","outputTokens","cacheReadTokens","cacheWriteTokens","totalTokens")
_EVENTS_LOCK=threading.Lock()
_RUN_CONTEXT_LOCK=threading.Lock()
_RUN_CONTEXT=None

def unified_events_path(root):return pathlib.Path(root)/UNIFIED_EVENTS_RELATIVE

def append_unified_event(root, payload):
    """B6: append one structured scheduler/DSH event to main/events.jsonl."""
    if root is None:return None
    path=unified_events_path(root)
    if not path.parent.is_dir():return None
    record={"ts":now()}
    record.update(payload)
    line=json.dumps(record,ensure_ascii=False)+"\n"
    with _EVENTS_LOCK:
        path.parent.mkdir(parents=True,exist_ok=True)
        with path.open("a",encoding="utf-8") as handle:
            handle.write(line)
    return record

def read_unified_events(root,limit=None):
    path=unified_events_path(root)
    if not path.exists():return []
    rows=[]
    try:
        with path.open(encoding="utf-8",errors="replace") as handle:
            for line in handle:
                line=line.strip()
                if not line:continue
                try:item=json.loads(line)
                except ValueError:continue
                if isinstance(item,dict):rows.append(item)
    except OSError:
        return rows
    return rows[-limit:] if isinstance(limit,int) and limit>0 else rows

def _usage_total(usage):
    if not isinstance(usage,dict):return None
    value=usage.get("totalTokens")
    if value is None:value=usage.get("total_tokens")
    if value is None:
        if any(key in usage for key in _TOKEN_FIELDS if key!="totalTokens"):
            value=sum(
                v for key in _TOKEN_FIELDS if key!="totalTokens"
                for v in (usage.get(key),)
                if isinstance(v,(int,float)) and not isinstance(v,bool)
            )
        elif any(key in usage for key in ("input_tokens","output_tokens","cache_read_tokens","cache_write_tokens","prompt_tokens","completion_tokens")):
            inp=usage.get("input_tokens")
            if inp is None:inp=usage.get("prompt_tokens",0)
            out=usage.get("output_tokens")
            if out is None:out=usage.get("completion_tokens",0)
            cache_read=usage.get("cache_read_tokens",0)
            cache_write=usage.get("cache_write_tokens",0)
            def _num(x): return x if isinstance(x,(int,float)) and not isinstance(x,bool) else 0
            value=_num(inp)+_num(out)+_num(cache_read)+_num(cache_write)
        else:
            return None
    if isinstance(value,bool) or not isinstance(value,(int,float)):return None
    return int(value)

def events_token_total(root,run_id=None):
    """B2: tokens reported by the B6 stream for one run (or the whole project).

    Untagged events are counted as well: older/manual event writers do not know
    about ``run_id``, while every event produced by this scheduler carries it.
    """
    total=0
    for item in read_unified_events(root):
        if run_id is not None and item.get("run_id") not in (None,run_id):continue
        value=_usage_total(item.get("token_usage") or item.get("usage"))
        if value is None and isinstance(item.get("total_tokens"),(int,float)) and not isinstance(item.get("total_tokens"),bool):
            value=int(item["total_tokens"])
        if value is not None:total+=value
    return total

def _budget_poll_seconds():
    value=os.environ.get("ADMS_BUDGET_POLL_SECONDS")
    if value:
        try:
            parsed=float(value)
            if parsed>0:return min(parsed,60.0)
        except (TypeError,ValueError):pass
    return 0.5

def _positive_int(value,label,allow_none=False):
    if value is None:
        if allow_none:return None
        raise ValueError(f"{label} must be a positive integer")
    if isinstance(value,bool):
        raise ValueError(f"{label} must be a positive integer")
    if isinstance(value,float) and not value.is_integer():
        raise ValueError(f"{label} must be a positive integer")
    try:number=int(value)
    except (TypeError,ValueError):
        raise ValueError(f"{label} must be a positive integer")
    if number<1:raise ValueError(f"{label} must be a positive integer")
    return number

class DshConcurrency:
    """B2: bound on concurrently running DSH child processes (default 6)."""
    def __init__(self,limit):
        self.limit=int(limit)
        self._semaphore=threading.BoundedSemaphore(self.limit)
    def acquire(self):self._semaphore.acquire()
    def release(self):self._semaphore.release()

class BudgetPaused(RuntimeError):
    pass


class TokenBudget:
    """Dispatch budget enforced as soon as usage is reported by DSH.

    An already transmitted request can finish before its usage arrives.
    """
    def __init__(self,root,max_total_tokens=None,run_id=None,dispatch=None):
        self.root=pathlib.Path(root)
        self.configured_limit=max_total_tokens
        self.run_id=run_id
        self.dispatch=dispatch
        self._usage_file_version=None
        self._used=0
        self._usage_lock=threading.Lock()
    def effective_limit(self):
        if os.environ.get("MULTI_HUB_ADVISORY_RUNTIME")=="1":return None
        env=os.environ.get("ADMS_MAX_TOTAL_TOKENS")
        if env is not None and str(env).strip():
            try:return _positive_int(env,"ADMS_MAX_TOTAL_TOKENS")
            except ValueError:pass
        override=self.root/"main"/"token-budget.json"
        if override.is_file():
            try:data=read(override)
            except (OSError,ValueError):data=None
            if isinstance(data,dict):
                value=data.get("max_total_tokens",data.get("limit"))
                if value is not None:
                    try:return _positive_int(value,"main/token-budget.json max_total_tokens")
                    except ValueError:pass
        return self.configured_limit
    def used(self):
        path=unified_events_path(self.root)
        with self._usage_lock:
            try:
                stat=path.stat()
            except FileNotFoundError:
                return 0
            version=(stat.st_size,stat.st_mtime_ns)
            if version!=self._usage_file_version:
                self._used=events_token_total(self.root,self.run_id)
                self._usage_file_version=version
            return self._used
    def has_capacity(self):
        limit=self.effective_limit()
        return limit is None or limit<=0 or self.used()<limit
    def _payload(self,job,workspace,role,event,status):
        job=job or {}
        return {"event":event,"status":status,"run_id":self.run_id,"dispatch":self.dispatch,
                "workspace":workspace,"role":role,"stage":job.get("stage"),
                "attempt":job.get("_attempt",1),"task_index":job.get("_task_index"),
                "used_tokens":self.used(),"max_total_tokens":self.effective_limit()}
    def wait_for_capacity(self,job=None,workspace=None,role="subagent"):
        if self.effective_limit() is None:return
        queued=False
        deadline=time.monotonic()+max(0,float(os.environ.get('ADMS_BUDGET_WAIT_SECONDS','30')))
        while not self.has_capacity():
            if not queued:
                append_unified_event(self.root,self._payload(job,workspace,role,"budget_queued","budget_queued"))
                queued=True
            remaining=deadline-time.monotonic()
            if remaining<=0:
                append_unified_event(self.root,self._payload(job,workspace,role,"budget_paused","budget_paused"))
                raise BudgetPaused("Token budget reached. Increase main/token-budget.json, then resume the dispatch.")
            time.sleep(min(remaining,_budget_poll_seconds()))
        if queued:
            append_unified_event(self.root,self._payload(job,workspace,role,"budget_released","budget_released"))

class RunContext:
    """B2: shared per-run concurrency + budget state read by worker threads."""
    def __init__(self,root,run_id,dispatch,concurrency,budget):
        self.root=root;self.run_id=run_id;self.dispatch=dispatch
        self.concurrency=concurrency;self.budget=budget

def _current_run_context():return _RUN_CONTEXT

@contextlib.contextmanager
def _run_context_scope(context):
    global _RUN_CONTEXT
    with _RUN_CONTEXT_LOCK:
        previous=_RUN_CONTEXT;_RUN_CONTEXT=context
    try:yield context
    finally:
        with _RUN_CONTEXT_LOCK:_RUN_CONTEXT=previous

def _acquire_execution_slot(context,job,name,role):
    """B2: wait for budget, then a concurrency slot; re-check after acquiring."""
    if context is None:return None
    while True:
        context.budget.wait_for_capacity(job=job,workspace=name,role=role)
        context.concurrency.acquire()
        if context.budget.has_capacity():return context.concurrency
        context.concurrency.release()

def resolve_max_concurrency(document,jobs):
    env=os.environ.get("ADMS_MAX_CONCURRENCY")
    if env is not None and str(env).strip():
        return _positive_int(env,"ADMS_MAX_CONCURRENCY")
    values=[]
    if isinstance(document,dict) and document.get("max_concurrency") is not None:
        values.append(_positive_int(document["max_concurrency"],"max_concurrency"))
    values.extend(_positive_int(job.get("max_concurrency"),"max_concurrency") for job in jobs if job.get("max_concurrency") is not None)
    return min(values) if values else 6

def resolve_max_total_tokens(document,jobs):
    env=os.environ.get("ADMS_MAX_TOTAL_TOKENS")
    if env is not None and str(env).strip():
        return _positive_int(env,"ADMS_MAX_TOTAL_TOKENS")
    values=[]
    if isinstance(document,dict) and document.get("max_total_tokens") is not None:
        values.append(_positive_int(document["max_total_tokens"],"max_total_tokens"))
    values.extend(_positive_int(job.get("max_total_tokens"),"max_total_tokens") for job in jobs if job.get("max_total_tokens") is not None)
    return min(values) if values else None

def init(root, owner):
    root.mkdir(parents=True, exist_ok=True)
    (root / "main").mkdir(exist_ok=True)
    (root / "check-agent-1").mkdir(exist_ok=True)
    p=state_path(root)
    if p.exists():
        print(json.dumps(read(p),ensure_ascii=False,indent=2));return
    state={"version":1,"project":str(root),"original_central":owner,"active_central":"main","co_agents":[],"next_subagent":1,"next_coagent":1,"created":now()}
    write(p,state);event(root,"initialized",owner=owner)
    print(json.dumps(state,ensure_ascii=False,indent=2))

def takeover(root, agent, emit=True):
    with project_lock(root):
        return _takeover(root,agent,emit)

def _takeover(root, agent, emit=True):
    p=state_path(root);s=read(p)
    if agent==s["original_central"]:
        old=s["active_central"];s["active_central"]="main"
        for x in s["co_agents"]: x["role"]="assistant"
        event(root,"original_returned",previous=old)
    else:
        matches=[x for x in s["co_agents"] if x["agent"]==agent]
        if matches: entry=matches[0]
        else:
            name="co-agent-"+str(s["next_coagent"]);s["next_coagent"]+=1
            (root/name).mkdir(exist_ok=True)
            entry={"agent":agent,"workspace":name,"role":"assistant"};s["co_agents"].append(entry)
        for x in s["co_agents"]: x["role"]="assistant"
        entry["role"]="acting-central";s["active_central"]=entry["workspace"]
        event(root,"takeover",agent=agent,workspace=entry["workspace"])
    write(p,s)
    if emit: print(json.dumps(s,ensure_ascii=False,indent=2))

# C6: append-only entry log (main/entries.jsonl).  Every entry carries a
# stable id, timestamp, type, label, summary and artifact pointers; the
# previous leaf id links the chain.  main/checkpoint.json only stores the
# current leaf pointer plus that entry's summary.
def read_entries(root,limit=None,entry_type=None):
    path=pathlib.Path(root)/ENTRIES_RELATIVE
    rows=[]
    if not path.is_file():return rows
    try:
        with path.open(encoding="utf-8",errors="replace") as handle:
            for line in handle:
                line=line.strip()
                if not line:continue
                try:item=json.loads(line)
                except ValueError:continue
                if not isinstance(item,dict):continue
                if entry_type is not None and item.get("type")!=entry_type:continue
                rows.append(item)
    except OSError:
        return rows
    return rows[-limit:] if isinstance(limit,int) and limit>0 else rows

def last_entry(root,entry_type=None):
    rows=read_entries(root,entry_type=entry_type)
    return rows[-1] if rows else None

def _checkpoint_leaf(root):
    path=pathlib.Path(root)/"main"/"checkpoint.json"
    if not path.is_file():return None
    try:data=read(path)
    except (OSError,ValueError):return None
    leaf=data.get("leaf") if isinstance(data,dict) else None
    return leaf if isinstance(leaf,str) and leaf.strip() else None

def append_entry(root,entry_type,label=None,summary=None,artifacts=None,task_id=None,data=None):
    """C6: append one entry and move the checkpoint leaf pointer to it."""
    if entry_type not in ENTRY_TYPES:
        raise ValueError(f"entry type must be one of {ENTRY_TYPES}, got {entry_type!r}")
    root=pathlib.Path(root)
    path=root/ENTRIES_RELATIVE
    path.parent.mkdir(parents=True,exist_ok=True)
    stamp=datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    entry_id=f"e-{stamp}-{uuid.uuid4().hex[:8]}"
    payload={"id":entry_id,"ts":now(),"type":entry_type,"label":label,
             "summary":summary if summary is not None else {},
             "artifacts":artifacts if isinstance(artifacts,list) else []}
    if task_id is not None:payload["task_id"]=task_id
    if data is not None:payload["data"]=data
    with file_lock(root/"main"/"entries.lock"):
        prev=_checkpoint_leaf(root)
        if prev is None:
            existing=read_entries(root)
            prev=existing[-1].get("id") if existing else None
        payload["prev"]=prev
        with path.open("a",encoding="utf-8") as handle:
            handle.write(json.dumps(payload,ensure_ascii=False)+"\n")
        leaf={"version":1,"leaf":entry_id,"summary":{
                  "type":entry_type,"label":label,"task_id":task_id,
                  "summary":payload["summary"],"ts":payload["ts"],
                  "artifacts":len(payload["artifacts"])},
              "updated":payload["ts"]}
        write(root/"main"/"checkpoint.json",leaf)
    return payload

def checkpoint_view(root):
    """C6: resolve the checkpoint leaf to its full entry (which holds the data)."""
    leaf=_checkpoint_leaf(root)
    entry=None
    if leaf:
        entry=next((row for row in reversed(read_entries(root)) if row.get("id")==leaf),None)
    if entry is None:entry=last_entry(root,"checkpoint")
    latest_checkpoint=last_entry(root,"checkpoint")
    checkpoint_data=(latest_checkpoint or {}).get("data") if isinstance(latest_checkpoint,dict) else None
    return {"leaf":leaf,"entry":entry,
            "summary":(entry or {}).get("summary") if entry else None,
            "last_checkpoint":latest_checkpoint,
            "checkpoint_summary":(latest_checkpoint or {}).get("summary") if latest_checkpoint else None,
            "data":checkpoint_data,
            "goal":(checkpoint_data or {}).get("goal") if isinstance(checkpoint_data,dict) else None,
            "status_note":"checkpoint.json stores only the leaf pointer and summary; consult entries.jsonl for full history."}

CHECKPOINT_LIST_FIELDS=("acceptance","decisions","completed","pending","running_or_uncertain","artifacts","next_actions")


def archive_decision_sources(root, decisions):
    ids = [item.get("id") for item in decisions if isinstance(item, dict)]
    for decision in decisions:
        if not isinstance(decision, dict) or "sources" not in decision:
            continue
        decision_id = decision.get("id")
        if not _valid_task_id(decision_id) or ids.count(decision_id) != 1:
            raise ValueError("Archive decision IDs must be valid and unique within a checkpoint")
        sources = decision.get("sources", [])
        if not isinstance(sources, list):
            raise ValueError(f"Decision {decision_id} sources must be an array")
        for source in sources:
            if not isinstance(source, dict):
                raise ValueError(f"Decision {decision_id} has an invalid source")
            if "session_id" in source:
                validate_archive_session(source["session_id"], source.get("seq"))
                continue
            report = archive_project_path(root, source.get("path"))
            artifact = source.get("artifact_sha256")
            if artifact is not None and (not isinstance(artifact, str) or not re.fullmatch(r"[0-9a-f]{64}", artifact)):
                raise ValueError(f"Decision {decision_id} has an invalid artifact SHA-256")
            digest = source.get("sha256")
            if digest is not None:
                archive_report_path(root, source)
            else:
                pointer = store_artifact_file(root, report)
                if not pointer.get("content_addressed"):
                    raise ValueError(f"Cannot archive report {report}: {pointer['error']}")
                source["sha256"] = pointer["sha256"]


def archive_project_path(root, path):
    if not isinstance(path, str) or not path:
        raise ValueError("Archive source requires a project file path")
    resolved = (root / path).resolve()
    if not resolved.is_relative_to(root):
        raise ValueError("Archive source must belong to this project")
    return resolved


def archive_report_path(root, source):
    path = archive_project_path(root, source.get("path"))
    digest = source.get("sha256")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("Archived report requires a SHA-256 digest")
    stored = _artifact_dir(root, digest) / path.name
    if not stored.is_file() or _file_sha256(stored) != digest:
        raise ValueError(f"Archived report missing or hash mismatch: {path.name} ({digest})")
    return stored


def validate_archive_session(session_id, seq):
    if not _valid_task_id(session_id) or session_id != session_id.strip():
        raise ValueError("Archive source requires an exact DSH session ID")
    if type(seq) is not int or not 0 <= seq < 2**53:
        raise ValueError("Archive source requires a nonnegative DSH event sequence")


def read_archive_session(root, session_id, *, seq=None, find=None):
    validate_archive_session(session_id, seq if find is None else 0)
    action, value = ("seq", str(seq)) if find is None else ("find", find.strip())
    if not value:
        raise ValueError("Search requires a nonempty keyword")
    reader = pathlib.Path(__file__).with_name("session-read.mjs")
    reply = subprocess.run([str(NODE), str(reader), str(BIN), str(HOME), str(root),
                            session_id, action, value],
                           capture_output=True, encoding="utf-8", timeout=30)
    if reply.returncode:
        raise ValueError(reply.stderr.strip() or "Cannot read the DSH session event")
    return json.loads(reply.stdout)


def read_archive(root, decision_id=None, source_number=None):
    entry = last_entry(root, "checkpoint")
    if entry is None:
        raise ValueError("Project has no saved checkpoint")
    data = entry["data"]
    view = {"checkpoint": entry["id"], "updated": entry["ts"]}
    if decision_id is None:
        if source_number is not None:
            raise ValueError("--source requires --decision")
        fields = ("goal", "constraints", "acceptance", "decisions", "pending", "next_actions")
        return {**view, **{field: data[field] for field in fields if field in data}}
    decision = next((item for item in data["decisions"] if isinstance(item, dict)
                     and item.get("id") == decision_id), None)
    if decision is None:
        raise ValueError(f"Decision {decision_id} is absent from the current checkpoint")
    if source_number is None:
        return {**view, "decision": decision}
    sources = decision.get("sources", [])
    if not 1 <= source_number <= len(sources):
        raise ValueError(f"Source number must be between 1 and {len(sources)}")
    source = sources[source_number - 1]
    result = {**view, "decision_id": decision_id, "source": source}
    if "session_id" not in source:
        return {**result, "verified_report_path": str(archive_report_path(root, source))}
    return {**result, "event": read_archive_session(root, source["session_id"], seq=source["seq"])}


def checkpoint(root, source, label=None):
    data=read(source)
    if not isinstance(data,dict):
        raise ValueError("checkpoint must be a JSON object")
    if not isinstance(data.get("goal"),str) or not data["goal"].strip():
        raise ValueError("checkpoint goal must be a nonempty string")
    missing=[field for field in CHECKPOINT_LIST_FIELDS if field not in data]
    invalid=[field for field in CHECKPOINT_LIST_FIELDS if field in data and not isinstance(data[field],list)]
    if missing or invalid:
        details=[]
        if missing:details.append("missing fields: "+", ".join(missing))
        if invalid:details.append("expected arrays: "+", ".join(invalid))
        raise ValueError("checkpoint: "+"; ".join(details))
    if "constraints" in data and (not isinstance(data["constraints"], list)
            or any(not isinstance(item, str) or not item.strip() for item in data["constraints"])):
        raise ValueError("checkpoint constraints must be an array of nonempty strings")
    for index,decision in enumerate(data["decisions"]):
        if not isinstance(decision,dict):
            continue
        for plan in ("incumbent","alternative"):
            status_key=f"{plan}_status"
            if status_key not in decision:
                continue
            status=decision[status_key]
            if status not in ("unverified","rejected","verified"):
                raise ValueError(f"decisions[{index}].{status_key} must be unverified, rejected or verified")
            evidence_key=f"{plan}_evidence"
            evidence=decision.get(evidence_key)
            if status=="verified" and (not isinstance(evidence,list) or not evidence or
                    any(not isinstance(item,str) or not item.strip() for item in evidence)):
                raise ValueError(f"decisions[{index}].{evidence_key} must list evidence for {status_key}=verified")
    archive_decision_sources(root, data["decisions"])
    data["updated"]=now()
    data["active_central"]=read(state_path(root))["active_central"]
    data["status_note"]="Narrative claims are not verified task status; consult recorded_dispatch_summaries."
    data["recorded_dispatch_summaries"]=recorded_summaries(root)
    artifacts=data.get("artifacts") if isinstance(data.get("artifacts"),list) else []
    pointers=[item if isinstance(item,dict) else {"path":str(item)} for item in artifacts]
    summary={"goal":data.get("goal"),"updated":data["updated"],
             "active_central":data["active_central"],
             "completed":len(data.get("completed") or []),"pending":len(data.get("pending") or []),
             "artifacts":len(pointers),
             "recorded_dispatch_summaries":len(data["recorded_dispatch_summaries"]),
             "label":label}
    entry=append_entry(root,"checkpoint",label=label or data.get("label"),summary=summary,
                       artifacts=pointers,data=data)
    view=checkpoint_view(root)
    event(root,"checkpoint",file="main/checkpoint.json",updated=data["updated"],
          entry=entry["id"],labels=label)
    print(json.dumps({"leaf":view.get("leaf"),"summary":summary,"entry":entry,"checkpoint":data},
                     ensure_ascii=False,indent=2))

# C12: memory is separate from the handoff checkpoint.  main/memory/<key>.md
# keeps cross-task stable facts (project conventions, acceptance conventions,
# recurring pitfalls); main/checkpoint.json continues to hold only this
# handoff's leaf pointer/summary.  Every write is scanned for "never write"
# categories first, so a credential can never be persisted through this path.
# The scan reports only the matched pattern ids, never the matched value.
MEMORY_DIRNAME="main/memory"
MEMORY_KEY_PATTERN=re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
MEMORY_RESERVED_NAMES={"con","prn","aux","nul","clock$"} | {
    f"{prefix}{number}" for prefix in ("com","lpt") for number in range(1,10)}
MEMORY_NEVER_WRITE=(
    ("api_key",re.compile(r"api[\s_-]?key",re.I)),
    ("access_key",re.compile(r"(?:access|secret)[\s_-]?key",re.I)),
    # C12: '_' is a word character, so \btoken\b misses access_token / DB_PASSWORD
    # / client_secret; camelCase (accessToken, passwordHash) has no boundary at
    # all.  Use conservative case-insensitive substrings for these categories so
    # every identifier form is rejected.  Over-matching is intentional here.
    ("token",re.compile(r"tokens?",re.I)),
    ("secret",re.compile(r"secrets?",re.I)),
    ("password",re.compile(r"pass(?:word|wd)s?",re.I)),
    ("private_key",re.compile(r"private[\s_-]?key",re.I)),
    ("private_key_block",re.compile(r"BEGIN (?:[A-Z0-9]+ )?PRIVATE KEY",re.I)),
    ("bearer",re.compile(r"\bbearer\s+[A-Za-z0-9._\-]{8,}",re.I)),
    ("aws_access_key_id",re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("github_token",re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}\b")),
    ("openai_key",re.compile(r"\bsk-[A-Za-z0-9]{16,}\b")),
    ("slack_token",re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b")),
)

class NeverWriteError(ValueError):
    """C12: a memory write was rejected by the static never-write scan."""
    def __init__(self,patterns):
        self.patterns=list(patterns)
        super().__init__("memory text rejected by the never-write scan (matched: "+
                         ", ".join(self.patterns)+"); store secrets in environment variables or an OS key store")

def memory_dir(root):
    return pathlib.Path(root)/MEMORY_DIRNAME

def validate_memory_key(key):
    if not isinstance(key,str) or not MEMORY_KEY_PATTERN.match(key) or key in (".",".."):
        raise ValueError("memory key must be 1-128 characters from A-Z, a-z, 0-9, '.', '_' or '-', "
                         "start with a letter or digit, and must not be a path")
    if key.split(".",1)[0].lower() in MEMORY_RESERVED_NAMES:
        raise ValueError(f"memory key {key!r} is a reserved Windows filename")
    return key

def scan_never_write(text):
    """C12: return the ids of every never-write pattern found in text."""
    if not isinstance(text,str):return []
    return [name for name,pattern in MEMORY_NEVER_WRITE if pattern.search(text)]

def memory_path(root,key):
    return memory_dir(root)/f"{validate_memory_key(key)}.md"

def _write_text_atomic(path,text):
    path=pathlib.Path(path)
    path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_name(path.name+"."+uuid.uuid4().hex+".tmp")
    tmp.write_text(text,encoding="utf-8")
    tmp.replace(path)

def _memory_updated(path):
    try:stamp=datetime.datetime.fromtimestamp(path.stat().st_mtime)
    except OSError:stamp=datetime.datetime.now()
    return stamp.isoformat(timespec="seconds")

def memory_add(root,key,text):
    """C12: create/overwrite one stable fact after the never-write scan."""
    key=validate_memory_key(key)
    if not isinstance(text,str) or not text.strip():
        raise ValueError("memory text must be a nonempty string")
    hits=scan_never_write(text)
    if hits:raise NeverWriteError(hits)
    path=memory_path(root,key)
    replaced=path.is_file()
    _write_text_atomic(path,text.rstrip("\n")+"\n")
    return {"key":key,"path":str(path),"bytes":path.stat().st_size,"replaced":replaced,
            "updated":_memory_updated(path),"scan":"clean"}

def memory_get(root,key):
    """C12: read one stable fact without consulting the checkpoint."""
    key=validate_memory_key(key)
    path=memory_path(root,key)
    if not path.is_file():
        return {"key":key,"path":str(path),"found":False}
    return {"key":key,"path":str(path),"found":True,"text":path.read_text(encoding="utf-8"),
            "bytes":path.stat().st_size,"updated":_memory_updated(path)}

def memory_list(root):
    """C12: list every stored memory key (checkpoint is not included)."""
    folder=memory_dir(root)
    items=[]
    if folder.is_dir():
        for path in sorted(folder.glob("*.md")):
            if not path.is_file():continue
            try:text=path.read_text(encoding="utf-8")
            except OSError:continue
            preview=next((line.strip() for line in text.splitlines() if line.strip()),"")
            items.append({"key":path.stem,"path":str(path),"bytes":path.stat().st_size,
                          "updated":_memory_updated(path),"preview":_clip_text(preview,120)})
    return {"memory_dir":str(folder),"count":len(items),"items":items}

def create_check(root, region, agent=None):
    with project_lock(root):
        used={int(m.group(1)) for p in root.iterdir() if p.is_dir() and (m:=re.fullmatch(r"check-agent-(\d+)",p.name))}
        check_id=max(used,default=0)+1
        state=read(state_path(root))
        if agent and agent!=state["original_central"]:
            creator=next((x["workspace"] for x in state["co_agents"] if x["agent"]==agent),None)
            if creator is None:raise ValueError("co-agent must register through resume before creating a checker")
        else:creator="main" if agent else state["active_central"]
        path=root/f"check-agent-{check_id}";path.mkdir()
        data={"check_id":check_id,"region":region,"created":now(),"created_by":creator}
        write(path/"region.json",data);event(root,"checker_created",**data)
    print(json.dumps(data,ensure_ascii=False,indent=2))

def _review_summary(path):
    try:data=read(path)
    except (OSError,ValueError):return None
    verdict=data.get("verdict") if isinstance(data.get("verdict"),dict) else {}
    return {"record":str(path),"valid":data.get("valid"),"approved":verdict.get("approved"),
            "reason":verdict.get("reason"),"issues":verdict.get("issues"),
            "revision":data.get("revision")}

def _result_check_reviews(result):
    """B6: actionable summaries of every check review for one task result."""
    refs=[]
    review=result.get("review")
    if isinstance(review,dict) and review.get("execution"):refs.append(pathlib.Path(review["execution"])/"review.json")
    for attempt in result.get("attempts") or []:
        if isinstance(attempt,dict) and attempt.get("review"):refs.append(pathlib.Path(attempt["review"])/"review.json")
    summaries=[];seen=set()
    for ref in refs:
        key=str(ref)
        if key in seen:continue
        seen.add(key)
        summary=_review_summary(ref)
        if summary:summaries.append(summary)
    return summaries

def resume(root, agent):
    takeover(root,agent,emit=False)
    checkpoint_path=root/"main"/"checkpoint.json"
    records=[]
    for workspace in sorted([*root.glob("subagent-*"),*root.glob("subc-*-*")]):
        for path in sorted((workspace/"runs").glob("*/result.json")):
            result=read(path)
            records.append({"workspace":workspace.name,"result":str(path),
                "status":result.get("status","unknown"),"started":result.get("started"),
                "finished":result.get("finished"),"pid":result.get("pid"),"session_id":result.get("session_id"),
                "review_approved":((result.get("review") or {}).get("verdict") or {}).get("approved"),
                "check_reviews":_result_check_reviews(result)})
    handoff={"state":read(state_path(root)),
        "checkpoint":checkpoint_view(root) if checkpoint_path.exists() else None,
        "checkpoint_entries":read_entries(root,limit=20),
        "subagent_runs":records,
        "check_review_summaries":[{"workspace":record["workspace"],**item} for record in records for item in record["check_reviews"]],
        "recorded_dispatch_summaries":recorded_summaries(root),
        "note":"A recorded running state may be stale. Check the process and artifacts before retrying; do not assume it is alive or completed."}
    event(root,"resume_read",agent=agent,checkpoint_found=checkpoint_path.exists())
    print(json.dumps(handoff,ensure_ascii=False,indent=2))

def start_dispatch(root, jobs_path, max_revisions, task_ids=None, run_now_ids=None):
    # B1: validate the dependency graph before creating a dispatch directory, so
    # a cycle is rejected synchronously and no worker is ever launched.
    document,jobs=load_jobs_document(jobs_path)
    if experiment_profile():
        radeon_definition()
        if any(job.get("session_id") for job in jobs):
            raise ValueError("Radeon experiments cannot import an existing job session_id; start a fresh session")
    # C5: task ids become directory names under main/tasks/, so they must be
    # path-safe and unique before any dispatch directory is created.
    seen_ids=set()
    for index,job in enumerate(jobs):
        declared=(task_ids or {}).get(index) or _job_declared_task_id(job)
        if declared is None:continue
        if not _valid_task_id(declared):
            raise ValueError(f"invalid task id {declared!r} in jobs[{index}]: use 1-128 characters from "
                             "A-Z, a-z, 0-9, '.', '_' or '-' and start with a letter or digit")
        key=os.path.normcase(declared)
        if key in seen_ids:raise ValueError(f"duplicate task id {declared!r} in one jobs document")
        seen_ids.add(key)
    assert_task_claims(root,seen_ids)
    # B5: dispatch.before runs before dependency validation/allocation.  Exit 2
    # raises here, so no dispatch directory or subagent number is created.
    dispatch_hooks=dispatch_before_guard(root,document,jobs)
    # B9: turn a bad dependency graph into a fix-bearing error before B1 raises;
    # no dispatch directory is created either way.
    dependency_issues=_dependency_lint(root,jobs)
    if dependency_issues:
        raise ValueError("dispatch dependency lint failed: "+
                         " | ".join(_lint_text(entry) for entry in dependency_issues))
    try:dependency_batches(root,jobs)
    except ValueError as exc:
        # Defensive fallback: every graph error should already be in
        # _dependency_lint above, but never leak a bare cycle/stage ValueError.
        raise ValueError("dispatch dependency lint failed: [dependency_graph] "+str(exc)+
                         "; fix: remove or reverse the offending depends_on/stage edge so the graph is a DAG") from exc
    resolve_max_concurrency(document,jobs)
    resolve_max_total_tokens(document,jobs)
    with file_lock(root/"main"/"dispatch-claims.lock"):
        assert_task_claims(root,seen_ids)
        return _start_validated_dispatch(root,document,jobs,max_revisions,task_ids,run_now_ids,dispatch_hooks)


def _existing_task_dispatch(root, task_id):
    task=load_task(root,task_id) or {}
    return task.get("dispatch")


def _dispatch_has_live_process(root, dispatch_id):
    for parent in ("dispatches", "foreground-runs"):
        folder=root/"main"/parent/dispatch_id
        meta=folder/"dispatch.json"
        if meta.is_file():
            info=read(meta)
            if info.get("status") in ("starting","running"):
                pid=info.get("pid") or info.get("starter_pid")
                if pid and process_alive(pid,info.get("created_time") if info.get("pid") else
                                         info.get("starter_created_time"),
                                         info.get("cmdline_hash") if info.get("pid") else None) is not False:
                    return True
            for lease in (folder/"workers").glob("*.json"):
                worker=read(lease)
                if process_alive(worker["pid"],worker["created_time"],worker["cmdline_hash"]) is not False:
                    return True
    return False


def assert_task_claims(root, task_ids, dispatch_id=None):
    for task_id in task_ids:
        owner=_existing_task_dispatch(root,task_id)
        if owner and owner!=dispatch_id and (dispatch_id or _dispatch_has_live_process(root,owner)):
            raise ValueError(f"task {task_id!r} belongs to dispatch {owner}; use that dispatch for retries")


def _start_validated_dispatch(root,document,jobs,max_revisions,task_ids,run_now_ids,dispatch_hooks):
    folder=root/"main"/"dispatches"/(datetime.datetime.now().strftime("%Y%m%d-%H%M%S")+"-"+uuid.uuid4().hex[:8])
    folder.mkdir(parents=True)
    snapshot=folder/"jobs.json";write(snapshot,document)
    # C5: persist the task snapshot(s) before the child starts, then pass the
    # id map to the child through a sibling file (jobs.json stays schema-clean).
    task_rows=snapshot_started_tasks(root,document,jobs,folder.name,
                                     task_ids=task_ids,run_now_ids=run_now_ids)
    write(folder/"task-map.json",{"version":1,"dispatch":folder.name,"tasks":task_rows})
    append_entry(root,"dispatch",label=f"dispatch:{folder.name}",
                 summary={"phase":"started","dispatch":str(folder),"jobs":str(snapshot),
                          "task_count":len(task_rows),"tasks":[row["task_id"] for row in task_rows],
                          "run_now":[row["task_id"] for row in task_rows if row.get("run_now")]},
                 artifacts=[{"path":item,"declared":True} for job in jobs
                            for item in (job.get("outputs") or []) if isinstance(item,str)])
    return launch_dispatch(root,folder,task_rows,max_revisions,dispatch_hooks=dispatch_hooks)


def launch_background_process(root,folder,cmdline,env=None):
    with (folder/"stdout.log").open("ab") as out,(folder/"stderr.log").open("ab") as err:
        return subprocess.Popen(cmdline,cwd=root,env=env,stdin=subprocess.DEVNULL,stdout=out,stderr=err,
            creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0)|getattr(subprocess,"CREATE_NEW_PROCESS_GROUP",0),
            start_new_session=os.name!="nt")


def launch_dispatch(root,folder,task_rows,max_revisions,dispatch_hooks=None,resuming=False,profile=None,retry_task=None):
    snapshot=folder/"jobs.json"
    meta=folder/"dispatch.json"
    profile=profile or (EXPERIMENT_PROFILE if experiment_profile() else None)
    if profile==EXPERIMENT_PROFILE:radeon_definition()
    generation=uuid.uuid4().hex
    cmdline=[sys.executable,str(pathlib.Path(__file__).resolve()),"dispatch-child",str(root),str(snapshot),str(meta),
             "--max-revisions",str(max_revisions),"--generation",generation]
    cmdline_hash=command_hash(cmdline)  # A12: audit the exact child command line.
    meta_payload={"status":"starting","started":now(),"jobs":str(snapshot),"max_revisions":max_revisions,
                  "starter_pid":os.getpid(),"starter_created_time":process_creation_time(os.getpid()),
                  "created_time":None,"cmdline_hash":cmdline_hash,"generation":generation}
    if profile:meta_payload["experiment_profile"]=profile
    if resuming:
        meta_payload["resumed"]=True
    if retry_task is not None:
        prior_info=read(meta)
        meta_payload["retry_task"]=retry_task
        meta_payload["retry_continuation"]=prior_info.get("status")=="paused" and prior_info.get("retry_task")==retry_task
        if not meta_payload["retry_continuation"]:
            index=next(row["index"] for row in task_rows if row["task_id"]==retry_task)
            (folder/"task-results"/f"{index}.awaiting-review.json").unlink(missing_ok=True)
    summary=folder/"summary.json"
    if summary.is_file():
        previous=folder/"previous-summaries"
        previous.mkdir(exist_ok=True)
        prior=read(meta).get("generation") or uuid.uuid4().hex
        summary.replace(previous/f"{prior}.json")
    if dispatch_hooks and dispatch_hooks.get("results"):
        meta_payload["dispatch_before_hooks"]=dispatch_hooks["results"]
    write(meta,meta_payload)
    child_env=os.environ.copy()
    # The dispatch child must not execute dispatch.before a second time.
    child_env["ADMS_DISPATCH_HOOK_DONE"]="1"
    if profile:child_env["ADMS_EXPERIMENT_PROFILE"]=profile
    try:
        proc=launch_background_process(root,folder,cmdline,child_env)
    except OSError as exc:
        write(meta,{**meta_payload,"status":"failed","finished":now(),"error":str(exc)})
        raise
    # The recorded start time lets process_alive reject a recycled PID later (A12).
    created_time=process_creation_time(proc.pid)
    if created_time is None:created_time=time.time()
    with project_lock(root):
        info=read(meta)
        if info.get("generation")==generation:
            info.update(pid=proc.pid,created_time=created_time,cmdline_hash=cmdline_hash)
            if info["status"]=="starting":info["status"]="running"
            write(meta,info)
    event(root,"dispatch_started",pid=proc.pid,dispatch=str(folder))
    result={"dispatch":str(folder),"tasks":task_rows,**info}
    print(json.dumps(result,ensure_ascii=False,indent=2))
    return result

def resume_dispatch(root,dispatch_id,*,retry_task=None,max_revisions=None):
    if not _valid_task_id(dispatch_id):
        raise ValueError("invalid dispatch id")
    folder=root/"main"/"dispatches"/dispatch_id
    meta=folder/"dispatch.json"
    with file_lock(folder/"resume.lock") if meta.is_file() else contextlib.nullcontext():
        if not meta.is_file():
            raise ValueError(f"unknown dispatch {dispatch_id}")
        info=read(meta)
        if _dispatch_has_live_process(root,dispatch_id):
            raise ValueError(f"dispatch {dispatch_id} or one of its workers may still be running")
        if not (folder/"task-map.json").is_file() or not (folder/"jobs.json").is_file():
            raise ValueError("this dispatch has no resumable scheduler state")
        rows=read(folder/"task-map.json")["tasks"]
        profile=info.get("experiment_profile")
        if experiment_profile() and profile!=EXPERIMENT_PROFILE:
            raise ValueError("This dispatch is not a Radeon experiment; create a fresh experimental dispatch")
        with file_lock(root/"main"/"dispatch-claims.lock"):
            assert_task_claims(root,[row["task_id"] for row in rows],dispatch_id)
            if retry_task is not None and not any(row["task_id"]==retry_task for row in rows):
                raise ValueError(f"unknown task {retry_task!r} in dispatch {dispatch_id}")
            return launch_dispatch(root,folder,rows,info["max_revisions"] if max_revisions is None else max_revisions,
                                   resuming=True,profile=profile,retry_task=retry_task)


def dispatch_child(root, jobs, meta, max_revisions, generation=None):
    if generation is not None:
        with file_lock(meta.parent/"resume.lock"):
            info=read(meta)
            if info.get("generation")!=generation:
                return 1
            with project_lock(root):
                info=read(meta)
                info.update(pid=os.getpid(),created_time=process_creation_time(os.getpid()),status="running")
                write(meta,info)
    exit_code=1;error=None
    try:exit_code=run(root,jobs,max_revisions,summary_path=meta.parent/"summary.json",
                      generation=generation,retry_task=read(meta).get("retry_task"))
    except Exception as exc:
        error=str(exc);print(error,file=sys.stderr,flush=True)
    summary=meta.parent/"summary.json"
    paused=summary.is_file() and read(summary).get("counts",{}).get("budget_paused",0)>0
    with project_lock(root):
        info=read(meta)
        info.update(status="paused" if paused else "completed" if exit_code==0 else "failed",
                    finished=now(),exit_code=exit_code)
        if error:info["error"]=error
        write(meta,info)
    event(root,"dispatch_process_finished",dispatch=str(meta.parent),status=info["status"])
    return exit_code

def recorded_summaries(root):
    records=[]
    for path in sorted((root/"main"/"dispatches").glob("*/summary.json"),reverse=True):
        meta=path.parent/"dispatch.json"
        try:
            info=read(meta) if meta.is_file() else {}
            summary=read(path)
        except FileNotFoundError:
            continue
        if info.get("status") in ("starting","running") or (
            info.get("generation") and summary.get("generation") not in (None,info["generation"])
        ):
            continue
        for task in summary.get("tasks",[]):
            saved=task.get("approved_artifacts",[])
            if task.get("status")=="approved":
                task["artifacts_unchanged"]=artifact_snapshot(root,[x["path"] for x in saved])==saved if saved else None
        records.append({"path":str(path),**summary})
    return records

def command_hash(argv):
    """Stable SHA-256 of a child command line (A12 dispatch provenance)."""
    encoded=json.dumps([str(x) for x in argv],ensure_ascii=False,separators=(",",":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()

def _filetime_to_epoch(filetime):
    ticks=(int(filetime.dwHighDateTime)<<32)|int(filetime.dwLowDateTime)
    return ticks/10_000_000.0-11644473600.0

def _win_process_creation_time(kernel, handle):
    import ctypes
    from ctypes import wintypes
    created=wintypes.FILETIME();exited=wintypes.FILETIME()
    kernel_time=wintypes.FILETIME();user_time=wintypes.FILETIME()
    kernel.GetProcessTimes.argtypes=[wintypes.HANDLE,ctypes.POINTER(wintypes.FILETIME),
        ctypes.POINTER(wintypes.FILETIME),ctypes.POINTER(wintypes.FILETIME),ctypes.POINTER(wintypes.FILETIME)]
    kernel.GetProcessTimes.restype=wintypes.BOOL
    ok=kernel.GetProcessTimes(handle,ctypes.byref(created),ctypes.byref(exited),
                              ctypes.byref(kernel_time),ctypes.byref(user_time))
    return _filetime_to_epoch(created) if ok else None

def process_creation_time(pid):
    """Epoch seconds when a process was created, or None when unavailable (A12)."""
    if not pid or os.name!="nt":return None
    import ctypes
    from ctypes import wintypes
    kernel=ctypes.WinDLL("kernel32",use_last_error=True)
    kernel.OpenProcess.argtypes=[wintypes.DWORD,wintypes.BOOL,wintypes.DWORD]
    kernel.OpenProcess.restype=wintypes.HANDLE
    handle=kernel.OpenProcess(0x1000,False,int(pid))
    if not handle:return None
    try:return _win_process_creation_time(kernel,handle)
    finally:
        kernel.CloseHandle.argtypes=[wintypes.HANDLE]
        kernel.CloseHandle(handle)

def process_alive(pid, created_time=None, cmdline_hash=None):
    if not pid:return None
    if os.name=="nt":
        import ctypes
        from ctypes import wintypes
        kernel=ctypes.WinDLL("kernel32",use_last_error=True)
        kernel.OpenProcess.argtypes=[wintypes.DWORD,wintypes.BOOL,wintypes.DWORD]
        kernel.OpenProcess.restype=wintypes.HANDLE
        handle=kernel.OpenProcess(0x1000,False,pid)
        if not handle:
            return False if ctypes.get_last_error()==87 else None
        try:
            # A12 secondary check: a recycled PID will have a different creation time.
            expected=None
            try:
                if created_time is not None:expected=float(created_time)
            except (TypeError,ValueError):expected=None
            if expected is not None:
                actual=_win_process_creation_time(kernel,handle)
                if actual is not None and abs(actual-expected)>2.0:return False
            code=wintypes.DWORD();kernel.GetExitCodeProcess.argtypes=[wintypes.HANDLE,ctypes.POINTER(wintypes.DWORD)]
            return code.value==259 if kernel.GetExitCodeProcess(handle,ctypes.byref(code)) else None
        finally:kernel.CloseHandle.argtypes=[wintypes.HANDLE];kernel.CloseHandle(handle)
    try:os.kill(pid,0);return True
    except ProcessLookupError:return False
    except PermissionError:return None

def _compact_event(item):
    keys=("ts","event","type","phase","stage","attempt","workspace","role","status","tool","total_tokens","session_id")
    compact={key:item[key] for key in keys if key in item}
    if "usage" in item:compact["usage"]=item["usage"]
    if "token_usage" in item:compact["token_usage"]=item["token_usage"]
    return compact

def _dispatch_liveness(info):
    result=dict(info)
    result.setdefault("pid_alive",False)
    if result.get("status") in ("starting","running"):
        result["pid_alive"]=process_alive(result.get("pid"),result.get("created_time"),result.get("cmdline_hash"))
        if result["pid_alive"] is False:result["observed_status"]="interrupted"
    return result

def _dispatch_events(events,name):
    return [item for item in events if item.get("dispatch")==name]

def inspect_dispatch(root):
    events=read_unified_events(root)
    dispatches=[]
    for f in sorted((root/"main"/"dispatches").glob("*/dispatch.json"),reverse=True):
        info=_dispatch_liveness(read(f));info["dispatch"]=str(f.parent)
        matched=_dispatch_events(events,f.parent.name)
        info["event_count"]=len(matched)
        info["recent_events"]=[_compact_event(item) for item in matched[-20:]]
        log=f.parent/"stderr.log"
        if log.exists():
            lines=log.read_text(encoding="utf-8",errors="replace").splitlines()
            info["recent_progress"]=[]
            for line in lines[-30:]:
                try:
                    row=json.loads(line)
                    if "multi_progress" in row:info["recent_progress"].append(row["multi_progress"])
                except ValueError:pass
        dispatches.append(info)
    print(json.dumps(dispatches,ensure_ascii=False,indent=2))

def dispatch_status(root):
    """B6: compact dispatch liveness plus the latest unified events."""
    events=read_unified_events(root)
    dispatches=[]
    for f in sorted((root/"main"/"dispatches").glob("*/dispatch.json"),reverse=True):
        info=_dispatch_liveness(read(f))
        matched=_dispatch_events(events,f.parent.name)
        dispatches.append({"dispatch":str(f.parent),"dispatch_id":f.parent.name,
            "status":info.get("status"),"pid":info.get("pid"),"pid_alive":info.get("pid_alive"),
            "observed_status":info.get("observed_status"),"started":info.get("started"),
            "finished":info.get("finished"),"generation":info.get("generation"),
            "retry_task":info.get("retry_task"),"event_count":len(matched),
            "recent_events":[_compact_event(item) for item in matched[-5:]]})
    return dispatches,events

RADEON_ROUTE=("radeon-cloud","DeepSeek-V4.1-Flash")
EXPERIMENT_PROFILE="radeon-cloud"
PLANNING_PEERS={
    "kimi":("bailian-kimi","kimi-k3.1-pro","max"),
    "qwen":("bailian","qwen3.8-max","xhigh"),
}


def experiment_profile():
    return os.environ.get("ADMS_EXPERIMENT_PROFILE")==EXPERIMENT_PROFILE


def radeon_definition():
    profile=yaml.load(WEB_PATCH.read_text(encoding="utf-8-sig"),Loader=ConfigLoader)
    providers=next((entry.get("config",{}).get("providers",{})
                    for entry in profile if entry.get("id")=="llm-pi-ai"),{})
    definition=providers.get(RADEON_ROUTE[0],{})
    if (definition.get("baseURL","").rstrip("/")!="https://developer.amd.com.cn/radeon/api/v1"
        or definition.get("apiKeyEnv")!="RADEON_CLOUD_API_KEY"
        or not any(item.get("id")==RADEON_ROUTE[1] for item in definition.get("models",[]))):
        raise ValueError("Radeon experiment requires the existing Radeon Cloud DSH provider and Flash model")
    if not os.environ.get("RADEON_CLOUD_API_KEY"):
        raise ValueError("RADEON_CLOUD_API_KEY is unavailable to this process; no model request was started")
    return definition


def effective_model_route(provider,model):
    return RADEON_ROUTE if experiment_profile() else (provider,model)


def model_patch(provider, model, target, effort):
    patches=[]
    if (provider,model)==RADEON_ROUTE:
        definition=radeon_definition()
        provider_fields=("displayName","apiKeyEnv","api","baseURL","models")
        patches.append({"id":"llm-pi-ai","config":{"providers":{
            provider:{key:definition[key] for key in provider_fields if key in definition}}}})
    if provider in ("bailian", "bailian-kimi"):
        web=yaml.load(WEB_PATCH.read_text(encoding="utf-8"), Loader=ConfigLoader)
        pi=next(x for x in web if x.get("id")=="llm-pi-ai")
        definition=pi["config"]["providers"][provider]
        allowed=[m["id"] for m in definition.get("models",[])]
        if model not in allowed: raise ValueError(f"Unknown model {provider}/{model}; available: {allowed}")
        patches.append({"id":"llm-pi-ai","config":{"providers":{provider:definition}}})
    selected={"provider":provider,"model":model}
    if effort is not None:selected["reasoningEffort"]=effort
    patches.append({"id":"agent-default-model","config":selected})
    target.write_text(yaml.safe_dump(patches,allow_unicode=True,sort_keys=False),encoding="utf-8")

def load_model_policy(root):
    """A13: optional project-root candidate table for subagents only."""
    if root is None:return None
    path=pathlib.Path(root)/"models.policy.json"
    if not path.is_file():return None
    try:data=read(path)
    except ValueError as exc:raise ValueError(f"invalid models.policy.json: {exc}")
    if isinstance(data,list):raw=data
    elif isinstance(data,dict):
        raw=next((data[key] for key in ("subagents","models","candidates","sub") if isinstance(data.get(key),list)),None)
    else:raw=None
    candidates=[]
    for item in raw or []:
        if not isinstance(item,dict):continue
        provider=item.get("provider");model=item.get("model")
        if not isinstance(provider,str) or not provider.strip() or not isinstance(model,str) or not model.strip():continue
        efforts=item.get("reasoning_efforts")
        if isinstance(efforts,dict):effort_names={str(key) for key in efforts}
        elif isinstance(efforts,(list,tuple)):effort_names={str(x) for x in efforts}
        elif efforts is None:effort_names={"high"}
        else:effort_names=set()
        candidates.append({"provider":provider,"model":model,"reasoning_efforts":effort_names})
    return candidates

def canonical_sub_route(provider, model):
    return ADMS_SUB_MODEL_ALIASES.get((provider,model),(provider,model))

def infer_sub_adapter(provider, model, adapter=None):
    if adapter is not None:
        return normalize_sub_adapter(adapter)
    pair=canonical_sub_route(provider,model)
    if pair in ADMS_SUB_MODEL_ROUTES:
        return ADMS_SUB_MODEL_ROUTES[pair][0]
    if pair[0]=="antigravity" and isinstance(pair[1],str) and _ADMS_HYDROGEN_SLUG_RE.fullmatch(pair[1]):
        return "antigravity"
    return DEFAULT_SUB_ADAPTER

def validate_route(provider, model, role, root=None, adapter=None, requested_effort=None):
    if role=="planning-peer":
        if adapter not in (None,"dsh"):
            raise ValueError(f"planning-peer requires dsh adapter, got {adapter!r}")
        if experiment_profile():
            raise ValueError("Bailian planning peers are unavailable in a Radeon-pinned experiment")
        for peer_provider,peer_model,effort in PLANNING_PEERS.values():
            if (provider,model)==(peer_provider,peer_model):return effort
        raise ValueError("DSH planning peer must be the configured Kimi or Qwen Max route")
    if experiment_profile():
        if role=="subagent" and adapter in ("antigravity","codex"):
            raise ValueError(f"subagent adapter {adapter!r} is unavailable in a Radeon-pinned experiment")
        definition=radeon_definition()
        entry=next(item for item in definition["models"] if item["id"]==RADEON_ROUTE[1])
        effort="max" if role in ("checker","planner") else "high"
        return effort if effort in (entry.get("reasoningEfforts") or {}) else None
    # Check/planner routing is deliberately immutable and ignores models.policy.json.
    if role in ("checker", "planner"):
        if adapter not in (None,"dsh"):
            raise ValueError(f"{role} requires dsh adapter, got {adapter!r}")
        if (provider,model)!=("deepseek-official","deepseek-flash"):
            raise ValueError("check-agent requires DeepSeek V4.1 Flash on deepseek-official")
        return "max"
    req_effort=(str(requested_effort).strip().lower()
                if isinstance(requested_effort,str) and requested_effort.strip() else None)
    if requested_effort is not None and req_effort is None:
        raise ValueError(f"reasoning_effort must be a nonempty string, got {requested_effort!r}")
    provider,model=canonical_sub_route(provider,model)
    eff_adapter=normalize_sub_adapter(adapter) if adapter is not None else None
    h2_match=(_ADMS_HYDROGEN_SLUG_RE.fullmatch(model)
              if provider=="antigravity" and isinstance(model,str) else None)
    if eff_adapter=="antigravity":
        if not h2_match:
            raise ValueError(f"antigravity subagent adapter requires antigravity/gemini-4-hydrogen-*, got {provider}/{model}")
        chosen=req_effort or h2_match.group(1)
        if chosen not in _ADMS_HYDROGEN_EFFORTS:
            raise ValueError(f"antigravity subagent route {provider}/{model} does not support reasoning_effort={chosen!r}; allowed: {list(_ADMS_HYDROGEN_EFFORTS)}")
        return chosen
    if eff_adapter=="codex":
        if (provider,model)!=("codex-local","gpt-6.2-sol"):
            raise ValueError(f"codex subagent adapter requires codex-local/gpt-6.2-sol, got {provider}/{model}")
        chosen=req_effort or "high"
        if chosen not in _ADMS_SOL_EFFORTS:
            raise ValueError(f"codex subagent route {provider}/{model} does not support reasoning_effort={chosen!r}; allowed: {list(_ADMS_SOL_EFFORTS)}")
        return chosen
    if h2_match or (provider,model)==("codex-local","gpt-6.2-sol"):
        expected="antigravity" if h2_match else "codex"
        if eff_adapter=="dsh":
            raise ValueError(f"subagent route {provider}/{model} requires adapter {expected!r}, got 'dsh'")
        allowed=_ADMS_HYDROGEN_EFFORTS if h2_match else _ADMS_SOL_EFFORTS
        chosen=req_effort or (h2_match.group(1) if h2_match else "high")
        if chosen not in allowed:
            raise ValueError(f"subagent route {provider}/{model} does not support reasoning_effort={chosen!r}; allowed: {list(allowed)}")
        return chosen
    policy=load_model_policy(root)
    for entry in policy or []:
        if (provider,model)==(entry["provider"],entry["model"]):
            chosen=req_effort or "high"
            if chosen not in entry["reasoning_efforts"]:
                raise ValueError(f"subagent model {provider}/{model} lacks {chosen} reasoning in models.policy.json")
            return chosen
    if (provider,model)==("deepseek-official","deepseek-flash"):
        chosen=req_effort or "high"
        if chosen not in _ADMS_FLASH_EFFORTS:
            raise ValueError(f"subagent route {provider}/{model} does not support reasoning_effort={chosen!r}; allowed: {list(_ADMS_FLASH_EFFORTS)}")
        return chosen
    if provider in ("bailian","bailian-kimi") and "flash" in model.lower():
        web=yaml.load(WEB_PATCH.read_text(encoding="utf-8"),Loader=ConfigLoader)
        pi=next(x for x in web if x.get("id")=="llm-pi-ai")
        models=pi["config"]["providers"].get(provider,{}).get("models",[])
        entry=next((x for x in models if x.get("id")==model),{})
        chosen=req_effort or "high"
        if chosen in (entry.get("reasoningEfforts") or {}):return chosen
    if policy:
        available=[f"{entry['provider']}/{entry['model']}" for entry in policy]
        raise ValueError(f"subagent model {provider}/{model} is not listed in models.policy.json; available: {available}")
    raise ValueError(f"subagent requires a configured Flash/Hydrogen/Sol model with high reasoning: {provider}/{model}")

def progress(root, workspace, phase, **details):
    info={"workspace":workspace,"phase":phase,**details}
    event(root,"progress",**info)
    print(json.dumps({"multi_progress":info},ensure_ascii=False),file=sys.stderr,flush=True)

def taskkill_path():
    """A1: use the absolute System32 taskkill path instead of relying on PATH."""
    system_root=os.environ.get("SystemRoot") or os.environ.get("WINDIR") or r"C:\Windows"
    return pathlib.Path(system_root)/"System32"/"taskkill.exe"

def terminate_tree(proc, result=None):
    info={"ok":False,"method":"none","pid":getattr(proc,"pid",None)}
    if proc.poll() is not None:
        info.update(ok=True,method="already_exited");return info
    if os.name=="nt":
        taskkill=str(taskkill_path())
        info.update(method="taskkill",taskkill=taskkill)
        try:
            completed=subprocess.run([taskkill,"/PID",str(proc.pid),"/T","/F"],stdout=subprocess.DEVNULL,
                                     stderr=subprocess.DEVNULL,creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
            info["taskkill_exit_code"]=getattr(completed,"returncode",None)
        except OSError as exc:
            # Missing/blocked taskkill must not leave the child running.
            info["taskkill_error"]=str(exc);info["method"]="proc.kill"
            try:proc.kill()
            except OSError as kill_exc:info["kill_error"]=str(kill_exc)
    else:
        info["method"]="terminate"
        try:proc.terminate()
        except OSError as exc:
            info["terminate_error"]=str(exc);info["method"]="proc.kill"
            try:proc.kill()
            except OSError as kill_exc:info["kill_error"]=str(kill_exc)
    try:
        proc.wait(timeout=10);info["ok"]=True
    except subprocess.TimeoutExpired:
        try:proc.kill()
        except OSError as exc:info["kill_error"]=str(exc)
        try:
            proc.wait(timeout=5);info["ok"]=True
        except subprocess.TimeoutExpired as exc:info["wait_error"]=str(exc)
    except OSError as exc:info["wait_error"]=str(exc)
    if info.get("taskkill_error") and result is not None:
        result.setdefault("termination_warnings",[]).append({**info,"time":now()})
    if not info["ok"]:
        info.setdefault("error",info.get("taskkill_error") or info.get("kill_error") or info.get("terminate_error") or "process did not exit")
        if result is not None:
            result.setdefault("termination_errors",[]).append({**info,"time":now()})
            result["termination_error"]=info["error"]
    return info

def recent_activity(events_path):
    if not events_path.exists():return {"last_event":"none"}
    with events_path.open("rb") as f:
        f.seek(0,2);f.seek(max(0,f.tell()-65536));lines=f.read().decode("utf-8",errors="replace").splitlines()
    for line in reversed(lines):
        try:
            item=json.loads(line)
            if not isinstance(item,dict):continue
            kind=item.get("type")
            if kind in ("tool_call","tool_result","status","thinking","text","final"):
                return {"last_event":kind,"phase":item.get("phase"),"tool":item.get("tool"),"status":item.get("status")}
            if kind in ("thread.started","turn.started","item.started","item.updated","item.completed","turn.completed","turn.failed"):
                inner=item.get("item") if isinstance(item.get("item"),dict) else {}
                return {"last_event":kind,"phase":inner.get("type"),"tool":inner.get("tool") or inner.get("type"),"status":inner.get("status")}
            agy_event=item.get("event")
            if agy_event in ("init","step_update","result"):
                su=item.get("step_update") if isinstance(item.get("step_update"),dict) else {}
                res=item.get("result") if isinstance(item.get("result"),dict) else {}
                tool_info=su.get("tool_info") if isinstance(su.get("tool_info"),dict) else {}
                return {"last_event":agy_event,"phase":su.get("step_type"),
                        "tool":su.get("tool_name") or tool_info.get("name"),
                        "status":su.get("state") or res.get("status")}
        except ValueError:pass
    return {"last_event":"unknown"}

# A9: the environment inventory is cached for a short TTL instead of forever, so a
# newly installed tool is visible to the next dispatch without restarting the scheduler.
ENVIRONMENT_CACHE_TTL=300
_ENVIRONMENT_CACHE={"value":None,"expires":0.0,"created":None}
_ENVIRONMENT_CACHE_LOCK=threading.Lock()

def _build_environment_context():
    info=local_tools.inventory()
    available=[k for k,v in info['modules'].items() if v]
    unavailable=[k for k,v in info['modules'].items() if not v]
    commands=[k for k,v in info['executables'].items() if v]
    helper=pathlib.Path(__file__).with_name('local_tools.py')
    return (f"Local environment (per this dispatch): Python {info['python']} ({info['python_version']}); "
            f"available Python modules: {', '.join(available)}; unavailable: {', '.join(unavailable)}. "
            f"Commands on PATH: {', '.join(commands)}. "
            f"Common helper in PowerShell: & '{info['python']}' '{helper}' text-utf8 'source.txt' 'utf8.txt'. "
            "Other subcommands: pdf-info FILE; pdf-text FILE OUTPUT --pages 1-2; "
            "pdf-render FILE OUTPUT_DIR --pages 1-2; docx-info FILE. "
            "Use --help if needed; PDF and DOCX operations require their dependencies. "
            "Paths and arguments with spaces must be individually quoted. PowerShell is not Bash: "
            "use PowerShell here-strings or a UTF-8 script file instead of << heredocs. "
            "Check the command's exit code even if the tool call itself completed. "
            "Auto-conversion of non-UTF-8 text tries GB18030 and must be checked; extracted PDF text is not OCR.\n\n")

def environment_context(ttl_seconds=None):
    """A9: return the cached environment text, recomputing it after the TTL."""
    try:ttl=float(ENVIRONMENT_CACHE_TTL if ttl_seconds is None else ttl_seconds)
    except (TypeError,ValueError):ttl=float(ENVIRONMENT_CACHE_TTL)
    if ttl<0:ttl=0.0
    checked=time.monotonic()
    cached=_ENVIRONMENT_CACHE
    if cached["value"] is not None and checked<cached["expires"]:
        return cached["value"]
    with _ENVIRONMENT_CACHE_LOCK:
        checked=time.monotonic()
        if cached["value"] is not None and checked<cached["expires"]:
            return cached["value"]
        value=_build_environment_context()
        cached.update(value=value,created=now(),expires=checked+ttl)
        return value

def _clear_environment_cache():
    with _ENVIRONMENT_CACHE_LOCK:
        _ENVIRONMENT_CACHE.update(value=None,expires=0.0,created=None)

environment_context.cache_clear=_clear_environment_cache

# B4: static project-instruction injection.  The project-root AGENTS.md map and
# the nearest workspace AGENTS.md are concatenated root -> workspace with
# explicit boundaries.  Hot reload, SYSTEM.md overrides and automatic knowledge
# retrieval are explicitly out of scope for this batch.
AGENTS_MD_FILENAME="AGENTS.md"
AGENTS_MD_MAX_LINES=100
KNOWLEDGE_DIRNAME="knowledge"

def _instruction_text(path):
    """Read one AGENTS.md, cap it at the recommended map size (100 lines)."""
    try:raw=path.read_bytes()
    except OSError:return None,0,False
    lines=raw.decode("utf-8",errors="replace").splitlines()
    total=len(lines)
    truncated=total>AGENTS_MD_MAX_LINES
    if truncated:lines=lines[:AGENTS_MD_MAX_LINES]
    text="\n".join(lines)
    if truncated:text+=f"\n... [AGENTS.md truncated at {AGENTS_MD_MAX_LINES} of {total} lines]"
    return text,total,truncated

def _agents_md_paths(root, workspace):
    """B4: AGENTS.md files from the project root to the nearest workspace, in order."""
    root=pathlib.Path(root).resolve()
    try:workspace=pathlib.Path(workspace).resolve()
    except OSError:workspace=root/pathlib.Path(workspace).name
    chain=[];current=workspace
    while current!=root:
        try:current.relative_to(root)
        except ValueError:
            # A workspace outside the project never receives the root map.
            return []
        chain.append(current)
        parent=current.parent
        if parent==current:break
        current=parent
    paths=[]
    root_agents=root/AGENTS_MD_FILENAME
    if root_agents.is_file():paths.append(root_agents)
    for folder in reversed(chain):
        candidate=folder/AGENTS_MD_FILENAME
        if candidate.is_file() and candidate!=root_agents:paths.append(candidate)
    return paths

def project_instructions(root, workspace):
    """B4: build the bounded AGENTS.md block + knowledge hint for one attempt.

    Returns ``(prompt_block, sources)``; ``sources`` is ``None`` when neither a
    project instruction file nor a knowledge directory is present, so ordinary
    projects keep their previous result.json shape.
    """
    root=pathlib.Path(root).resolve()
    blocks=[];sources=[]
    for path in _agents_md_paths(root,workspace):
        text,total,truncated=_instruction_text(path)
        if text is None:continue
        try:relative=path.relative_to(root).as_posix()
        except ValueError:relative=str(path)
        blocks.append("----- BEGIN AGENTS.md: "+relative+" -----\n"+text+
                      "\n----- END AGENTS.md: "+relative+" -----")
        sources.append({"path":str(path),"relative_path":relative,"lines":total,
                        "injected_lines":min(total,AGENTS_MD_MAX_LINES),"truncated":truncated})
    knowledge=root/KNOWLEDGE_DIRNAME
    knowledge_dir=str(knowledge) if knowledge.is_dir() else None
    if knowledge_dir:
        blocks.append("Project knowledge base: "+knowledge_dir+" (available on demand). "
                      "Use the read tool to open only the specific files you need; the directory is not injected wholesale.")
    if not blocks:return "",None
    block="\n\n".join(blocks)+"\n\n"
    meta={"agents_md":sources,"knowledge_dir":knowledge_dir}
    return block,meta

# B5: deterministic three-node hooks.  A hook is always an argv array (never a
# shell string), runs with the project root as cwd, and its full result is
# appended to main/events.jsonl.  Exit 0 passes; exit 2 asks to block; every
# other outcome (including timeout/launch failure) is a warning.  Only
# dispatch.before can actually block the batch; review.after/task.after exit 2
# is recorded but never overturns a verdict.
HOOK_NODES=("dispatch.before","review.after","task.after")
HOOK_OUTPUT_LIMIT=8000
HOOK_DEFAULT_TIMEOUT=600
PROJECT_CONFIG_RELATIVES=("main/project-config.json","main/config.json","project-config.json")

def _decode_hook_bytes(value):
    if value is None:return ""
    if isinstance(value,str):return value
    for encoding in ("utf-8",os.device_encoding(1) or "utf-8","mbcs"):
        try:return value.decode(encoding)
        except (UnicodeDecodeError,LookupError):continue
    return value.decode("utf-8",errors="replace")

def _clip_hook_text(value):
    text=_decode_hook_bytes(value)
    if len(text)<=HOOK_OUTPUT_LIMIT:return text,False
    return text[:HOOK_OUTPUT_LIMIT]+f"\n...[hook output truncated {len(text)-HOOK_OUTPUT_LIMIT} chars]",True

def _normalize_hook_specs(value):
    """B5: accept one argv array, an array of argv arrays, or spec objects."""
    specs=[]
    if value is None:return specs
    if isinstance(value,dict):
        argv=value.get("argv")
        if isinstance(argv,list) and argv and all(isinstance(arg,str) and arg.strip() for arg in argv):
            spec={"argv":list(argv)}
            timeout=value.get("timeout_seconds")
            if timeout is not None:
                if isinstance(timeout,bool) or not isinstance(timeout,(int,float)) or not (0<timeout<=86400):
                    spec["config_warning"]=f"timeout_seconds must be a number in range 1..86400; using {HOOK_DEFAULT_TIMEOUT}"
                else:spec["timeout_seconds"]=timeout
            specs.append(spec)
        return specs
    if isinstance(value,list):
        if value and all(isinstance(arg,str) and arg.strip() for arg in value):
            specs.append({"argv":list(value)})
        else:
            for item in value:specs.extend(_normalize_hook_specs(item))
        return specs
    return specs

def _coerce_hook_specs(value,source="job"):
    """Accept already-normalized spec dicts or raw hook config values."""
    if isinstance(value,list) and all(isinstance(item,dict) and "argv" in item for item in value):
        specs=[dict(item) for item in value]
    else:
        specs=_normalize_hook_specs(value)
    for item in specs:item.setdefault("source",source)
    return specs

def _project_hook_config(root):
    data=None
    for relative in PROJECT_CONFIG_RELATIVES:
        path=pathlib.Path(root)/relative
        if not path.is_file():continue
        try:candidate=read(path)
        except (OSError,ValueError):continue
        if isinstance(candidate,dict):data=candidate;break
    if not isinstance(data,dict):return {}
    hooks=data.get("hooks")
    if isinstance(hooks,dict):return hooks
    # Also accept the three node names directly at the top level.
    return {node:data[node] for node in HOOK_NODES if node in data}

def _direct_hooks(value):
    if not isinstance(value,dict):return None
    direct={node:value[node] for node in HOOK_NODES if node in value}
    return direct or None

def hook_specs(root,node,document=None,job=None,jobs=None):
    """B5/B8: collect hooks project -> jobs document -> job, in that order.

    ``jobs`` lets dispatch.before see job-level hooks as well; per-task nodes
    always pass the single ``job`` so one task never executes another's hook.
    Both ``{"hooks": {"<node>": argv}}`` and direct ``"<node>": argv`` keys are
    accepted at project/document/job level.
    """
    specs=[]
    sources=[]
    project_hooks=_project_hook_config(root)
    if project_hooks:sources.append(("project",project_hooks))
    if isinstance(document,dict):
        if isinstance(document.get("hooks"),dict):sources.append(("jobs_document",document["hooks"]))
        direct=_direct_hooks(document)
        if direct:sources.append(("jobs_document",direct))
    if isinstance(job,dict):
        if isinstance(job.get("hooks"),dict):sources.append(("job",job["hooks"]))
        direct=_direct_hooks(job)
        if direct:sources.append(("job",direct))
    elif isinstance(jobs,list):
        for item in jobs:
            if not isinstance(item,dict):continue
            if isinstance(item.get("hooks"),dict):sources.append(("job",item["hooks"]))
            direct=_direct_hooks(item)
            if direct:sources.append(("job",direct))
    for source,hooks in sources:
        for spec in _normalize_hook_specs(hooks.get(node)):
            entry=dict(spec);entry["source"]=source;specs.append(entry)
    return specs

def _run_hook_process(root,node,spec,context=None,allow_block=True):
    argv=[str(arg) for arg in spec.get("argv") or []]
    timeout=spec.get("timeout_seconds",HOOK_DEFAULT_TIMEOUT)
    try:timeout=float(timeout)
    except (TypeError,ValueError):timeout=float(HOOK_DEFAULT_TIMEOUT)
    environment=os.environ.copy()
    environment["ADMS_PROJECT"]=str(root)
    environment["ADMS_HOOK"]=str(node)
    environment["ADMS_HOOK_SOURCE"]=str(spec.get("source") or "")
    for key,env_name in (("run_id","ADMS_RUN_ID"),("dispatch","ADMS_DISPATCH"),
                         ("task_index","ADMS_TASK_INDEX"),("task_number","ADMS_TASK_NUMBER"),
                         ("workspace","ADMS_WORKSPACE"),("role","ADMS_ROLE"),
                         ("task_id","ADMS_TASK_ID"),("task_status","ADMS_TASK_STATUS"),
                         ("phase","ADMS_PHASE")):
        value=(context or {}).get(key)
        if value is not None:environment[env_name]=str(value)
    started=time.monotonic();exit_code=None;stdout="";stderr="";error=None;timed_out=False
    stdout_truncated=False;stderr_truncated=False
    try:
        completed=subprocess.run(argv,cwd=root,env=environment,stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=timeout,
            creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
        exit_code=completed.returncode
        stdout,stdout_truncated=_clip_hook_text(completed.stdout)
        stderr,stderr_truncated=_clip_hook_text(completed.stderr)
    except subprocess.TimeoutExpired as exc:
        timed_out=True;exit_code=None;error=f"timeout after {timeout:g}s"
        stdout,stdout_truncated=_clip_hook_text(exc.stdout);stderr,stderr_truncated=_clip_hook_text(exc.stderr)
    except OSError as exc:
        exit_code=None;error=str(exc)
    duration=round(time.monotonic()-started,3)
    blocking_requested=exit_code==2
    if blocking_requested and allow_block:status="blocked"
    elif exit_code==0:status="passed"
    else:status="warning"
    record={"event":"hook","hook":node,"status":status,"exit_code":exit_code,"argv":argv,
            "source":spec.get("source"),"duration_seconds":duration,"allow_block":allow_block,
            "blocking_requested":blocking_requested,"stdout":stdout,"stderr":stderr,
            "stdout_truncated":stdout_truncated,"stderr_truncated":stderr_truncated}
    if error:record["error"]=error
    if timed_out:record["timed_out"]=True
    if "config_warning" in spec:record["config_warning"]=spec["config_warning"]
    if isinstance(context,dict):
        for key in ("run_id","dispatch","task_index","task_number","workspace","role","stage","loop_status","check_id",
                    "task_id","task_status","phase"):
            if context.get(key) is not None:record[key]=context[key]
    append_unified_event(root,record)
    return {"node":node,"status":status,"exit_code":exit_code,"blocked":status=="blocked",
            "blocking_requested":blocking_requested,"timed_out":timed_out,"error":error,
            "argv":argv,"source":spec.get("source"),"stdout":stdout,"stderr":stderr,
            "duration_seconds":duration}

def run_hooks(root,node,specs,context=None,allow_block=True,stop_on_block=False):
    """B5: run normalized hook specs in order and record every result."""
    results=[]
    for spec in specs or []:
        try:results.append(_run_hook_process(root,node,spec,context,allow_block=allow_block))
        except Exception as exc:  # a broken hook config must never crash a batch
            record={"event":"hook","hook":node,"status":"warning","error":str(exc),
                    "argv":list(spec.get("argv") or []) if isinstance(spec,dict) else None}
            append_unified_event(root,record)
            results.append({"node":node,"status":"warning","exit_code":None,"blocked":False,
                            "blocking_requested":False,"timed_out":False,"error":str(exc),
                            "argv":record["argv"],"source":(spec or {}).get("source") if isinstance(spec,dict) else None,
                            "stdout":"","stderr":"","duration_seconds":0})
        if stop_on_block and results[-1].get("blocked"):break
    return {"node":node,"results":results,"blocked":bool(allow_block and any(item.get("blocked") for item in results)),
            "warnings":[item for item in results if item.get("status")=="warning"]}

def dispatch_before_guard(root,document,jobs,run_id=None,dispatch=None):
    """B5: run dispatch.before before any dispatch directory/allocation exists."""
    specs=hook_specs(root,"dispatch.before",document=document,jobs=jobs)
    if not specs:return {"node":"dispatch.before","results":[],"blocked":False,"warnings":[]}
    report=run_hooks(root,"dispatch.before",specs,
        {"run_id":run_id,"dispatch":dispatch,"workspace":"main","role":"scheduler"},
        allow_block=True,stop_on_block=True)
    if report["blocked"]:
        details=[]
        for item in report["results"]:
            if item.get("blocked"):
                detail=(item.get("stderr") or item.get("stdout") or item.get("error") or "").strip()
                details.append(f"{item.get('source')}:{' '.join(item.get('argv') or [])}"+(f" -> {detail}" if detail else ""))
        raise ValueError("dispatch.before hook blocked the entire batch (exit 2): "+" | ".join(details))
    return report

def task_after_hook(root,document,job,index,result):
    """B5: run task.after once a task has reached a terminal loop_status."""
    if not isinstance(result,dict):return None
    specs=hook_specs(root,"task.after",document=document,job=job)
    if not specs:return None
    workspace=result.get("workspace")
    context={"task_index":index,"task_number":index+1,
             "workspace":pathlib.Path(workspace).name if isinstance(workspace,str) and workspace else None,
             "role":"subagent","loop_status":result.get("loop_status")}
    run_context=_current_run_context()
    if run_context is not None:context.update(run_id=run_context.run_id,dispatch=run_context.dispatch)
    try:return run_hooks(root,"task.after",specs,context,allow_block=False)
    except Exception as exc:
        append_unified_event(root,{"event":"hook","hook":"task.after","status":"warning",
                                   "task_index":index,"error":str(exc)})
        return None

# B8: skills/<name>/SKILL.md packages.  Only name + description are injected;
# the body is deliberately never read into the prompt.  A skill is available
# only when the job explicitly lists it in ``skills`` (task approval gate).
SKILLS_DIRNAME="skills"
SKILL_FILENAME="SKILL.md"

def _skill_frontmatter(text):
    lines=text.splitlines()
    if not lines or lines[0].strip()!="---":return {},text
    for index in range(1,len(lines)):
        if lines[index].strip() in ("---","..."):
            front="\n".join(lines[1:index])
            body="\n".join(lines[index+1:])
            try:metadata=yaml.safe_load(front) or {}
            except yaml.YAMLError:metadata={}
            return (metadata if isinstance(metadata,dict) else {}),body
    return {},text

def skill_summary(root,name):
    """Return {name,description,path} for one declared skill, or None if absent."""
    if not isinstance(name,str) or not name.strip():return None
    name=name.strip()
    if pathlib.Path(name).is_absolute() or ".." in pathlib.Path(name).parts:return None
    base=(pathlib.Path(root)/SKILLS_DIRNAME).resolve()
    folder=(base/name).resolve()
    try:folder.relative_to(base)
    except ValueError:return None
    skill_file=folder/SKILL_FILENAME
    if not skill_file.is_file():return None
    try:text=skill_file.read_text(encoding="utf-8-sig",errors="replace")
    except OSError:return None
    metadata,_body=_skill_frontmatter(text)
    declared_name=metadata.get("name")
    description=metadata.get("description")
    summary_name=declared_name.strip() if isinstance(declared_name,str) and declared_name.strip() else name
    if not isinstance(description,str) or not description.strip():
        description="(no description in SKILL.md frontmatter)"
    return {"name":summary_name,"directory":name,"description":description.strip(),
            "path":str(skill_file),"skill_dir":str(folder)}

def skill_prompt_block(root,job):
    """B8: prompt block with only declared skill name+description (no body)."""
    declared=job.get("skills") if isinstance(job,dict) else None
    if not isinstance(declared,list):return "",[],None
    summaries=[];missing=[];seen=set()
    for raw in declared:
        summary=skill_summary(root,raw)
        if summary is None:
            if isinstance(raw,str) and raw.strip() and raw.strip() not in missing:missing.append(raw.strip())
            continue
        if summary["directory"] in seen:continue
        seen.add(summary["directory"]);summaries.append(summary)
    if not summaries:
        return "",[],missing or None
    lines=["Available skills (progressive disclosure): only each skill's name and description are injected below. "
           "The body is not loaded; read the SKILL.md path with the read tool only when the skill applies to your task."]
    for summary in summaries:
        lines.append(f"- {summary['name']}: {summary['description']} (SKILL.md: {summary['path']})")
    return "\n".join(lines)+"\n\n",summaries,missing or None

# B3: review evidence is a bounded summary, never the full job/result JSON.
EVIDENCE_CHECK_TEXT_LIMIT=1200
EVIDENCE_TOTAL_LIMIT=7000

def _text_sha256(value):
    return hashlib.sha256(str(value).encode("utf-8")).hexdigest()

def _clip_text(value,limit):
    if value is None:return None
    if not isinstance(value,str):value=json.dumps(value,ensure_ascii=False)
    if len(value)<=limit:return value
    return value[:limit]+f"\n...[truncated {len(value)-limit} chars]"

def _check_summary(local):
    """B3: compact deterministic-check evidence (exit codes + clipped output)."""
    if not isinstance(local,dict):return None
    verdict=local.get("verdict") if isinstance(local.get("verdict"),dict) else {}
    evidence=verdict.get("evidence") if isinstance(verdict.get("evidence"),dict) else {}
    checks=[]
    for record in (evidence.get("checks") or [])[:12]:
        if not isinstance(record,dict):continue
        item={"argv":record.get("argv"),"cwd":record.get("cwd"),
              "exit_code":record.get("exit_code"),"readonly":record.get("readonly")}
        if record.get("error"):item["error"]=_clip_text(record.get("error"),400)
        if record.get("stdout"):item["stdout"]=_clip_text(record.get("stdout"),EVIDENCE_CHECK_TEXT_LIMIT)
        if record.get("stderr"):item["stderr"]=_clip_text(record.get("stderr"),EVIDENCE_CHECK_TEXT_LIMIT)
        checks.append(item)
    issues=[]
    for issue in (verdict.get("issues") or [])[:10]:
        issues.append(_clip_text(issue,400))
    return {"approved":verdict.get("approved"),"reason":verdict.get("reason"),
            "issues":issues,"checks":checks}

def review_evidence(root, job, result, local=None, *, artifacts=None):
    """B3: artifact paths + SHA-256 + clipped check output + original acceptance."""
    job=job if isinstance(job,dict) else {}
    result=result if isinstance(result,dict) else {}
    outputs=job.get("outputs") if isinstance(job.get("outputs"),list) else []
    if artifacts is None:
        artifacts=artifact_snapshot(root,[item for item in outputs if isinstance(item,str) and item.strip()])
    acceptance=job.get("acceptance") if isinstance(job.get("acceptance"),list) else []
    evidence={"artifacts":artifacts,
              "acceptance":acceptance,
              "result":{"status":result.get("status"),"execution":result.get("execution"),
                        "session_id":result.get("session_id")},
              "checks":_check_summary(local)}
    serialized=json.dumps(evidence,ensure_ascii=False)
    if len(serialized)>EVIDENCE_TOTAL_LIMIT:
        # Keep the most decision-relevant fields and clip the rest; the prompt
        # must stay a summary even for a verbose check command.
        evidence["artifacts"]=artifacts[:20]
        evidence["checks"]={"truncated":True,"approved":(evidence.get("checks") or {}).get("approved"),
                            "preview":_clip_text(serialized,EVIDENCE_TOTAL_LIMIT)}
    return evidence

def workspace_evidence_paths(workspace,limit=40):
    """B3: bounded file inventory for a helper, whose workspace is its deliverable."""
    base=pathlib.Path(workspace)
    paths=[]
    try:entries=sorted(base.rglob("*"))
    except OSError:return paths
    for path in entries:
        if len(paths)>=limit:break
        try:
            if not path.is_file():continue
            relative=path.relative_to(base)
        except (OSError,ValueError):continue
        if relative.parts and relative.parts[0]=="runs":continue
        paths.append(str(path))
    return paths

# B3: one checker session per checker x task.  The registry lives next to the
# checker's runs; a missing checker directory is never created just to persist
# a session (that would make an unregistered region look registered).
_CHECKER_SESSION_LOCK=threading.Lock()

def _checker_session_path(root,check_id):
    return pathlib.Path(root)/f"check-agent-{int(check_id)}"/"checker-sessions.json"

def checker_session_id(root,check_id,key):
    path=_checker_session_path(root,check_id)
    if not path.is_file():return None
    try:data=read(path)
    except (OSError,ValueError):return None
    sessions=data.get("sessions") if isinstance(data,dict) else None
    entry=sessions.get(key) if isinstance(sessions,dict) else None
    value=entry.get("session_id") if isinstance(entry,dict) else None
    return value if isinstance(value,str) and value.strip() else None

def record_checker_session(root,check_id,key,session_id,meta=None):
    if not isinstance(session_id,str) or not session_id.strip():return None
    path=_checker_session_path(root,check_id)
    if not path.parent.is_dir():return None
    with _CHECKER_SESSION_LOCK:
        data={}
        if path.is_file():
            try:data=read(path)
            except (OSError,ValueError):data={}
        sessions=data.get("sessions") if isinstance(data,dict) and isinstance(data.get("sessions"),dict) else {}
        entry=dict(sessions.get(key) or {})
        entry.update({"session_id":session_id,"updated":now()})
        if isinstance(meta,dict):entry.update(meta)
        entry.setdefault("created",now())
        sessions[key]=entry
        write(path,{"version":1,"check_id":int(check_id),"sessions":sessions})
    return session_id

def discard_checker_session(root,check_id,key,expected):
    if not expected:
        return
    path=_checker_session_path(root,check_id)
    with _CHECKER_SESSION_LOCK:
        if not path.is_file():
            return
        data=read(path)
        sessions=data.get("sessions",{})
        if (sessions.get(key) or {}).get("session_id")==expected:
            del sessions[key]
            write(path,data)


def _job_session_key(job):
    """B3: stable per-task key (task index + job hash), reused across revisions."""
    job=job if isinstance(job,dict) else {}
    index=job.get("_task_index")
    payload={key:value for key,value in job.items()
             if not str(key).startswith("_") and key not in ("session_id","delivery")}
    try:canonical=json.dumps(payload,sort_keys=True,ensure_ascii=False,separators=(",",":"))
    except (TypeError,ValueError):canonical=repr(payload)
    digest=hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
    return f"task-{index if index is not None else 'x'}-{digest}"

# B3: prompt-snapshot.json metadata.  The stable prefix (system prompt, tools,
# skills, model/effort, review-rule hash) is hashed so revision runs can prove
# they reused the same prefix, while the evidence part changes per review.
ROLE_TOOL_PROFILE={"subagent":["read","write","edit","glob","grep","pwsh"],
                   "checker":["read","glob","grep","pwsh"],
                   "planner":["read","glob","grep"]}

def _project_skill_names(root):
    base=pathlib.Path(root)/"skills"
    if not base.is_dir():return []
    names=[]
    try:entries=sorted(base.iterdir())
    except OSError:return []
    for entry in entries:
        if entry.is_dir() and (entry/"SKILL.md").is_file():names.append(entry.name)
    return names

def _role_prompt_summary(role):
    if role=="checker":
        return ("Independent checker: inspect the actual artifacts/evidence, do not implement, "
                "separate minor issues from blockers, return one JSON verdict with approved/reason/evidence/issues/guidance.")
    if role=="planner":
        return ("Independent planner: decompose the unresolved problem into 2-3 bounded helper tasks, "
                "do not implement, return exactly JSON {\"tasks\":[...]}.")
    return "Project subagent: complete only the assigned task in its workspace and report evidence."

# C4: permission tiers.  The job field is optional and defaults to full so every
# existing jobs.json keeps today's behavior.  The scheduler maps the tier onto
# DSH's DSH_PERMISSION_MODE environment variable, which the shipped dsh-base
# bundle reads for its dsh-sandbox-policy mode (and the matching approval
# policy); the headless child runs with cwd=<workspace>, so workspace-write's
# workspaceRoot (process.cwd()) is that worker's own subagent-N/ directory.
PERMISSION_LEVELS=("readonly","workspace","full")
PERMISSION_MODE_MAP={"readonly":"read-only","workspace":"workspace-write","full":"danger-full-access"}
DEFAULT_PERMISSION="full"
CHECKER_PERMISSION_MODE="read-only"
# Defense in depth for checkers: an enforced read-only tool allow-list plus the
# phase-C deny list.  Any tool outside the allow-list is denied by the scanner;
# shell tools stay available for read-only inspection/tests, but only their
# command text is scanned (grep/glob/read/todo/skill payloads are not commands).
CHECKER_TOOL_WHITELIST=("read","read_image","glob","grep","pwsh","bash","skill","todo_write",
                        "job_output","job_list","working_directory")
CHECKER_TOOL_DENYLIST=("write","edit","job_kill","apply_patch")
CHECKER_SHELL_TOOLS=("pwsh","bash")
_WINDOWS_COMMAND_POSITION=(
    r"(?:^|[;&|\r\n({])\s*(?:&\s*)?"
    r"(?:(?:cmd(?:\.exe)?\s+/(?:c|k)|Start-Process(?:\s+-FilePath)?)\s+)?"
)
_WINDOWS_PROGRAM_PATH=r"(?:[^\s;&|(){}]*[\\/])?"
_WINDOWS_PROGRAM_END=r"(?:\.exe)?(?=$|[\s;&|(){}])"
CHECKER_DENY_PATTERNS=(
    ("windows_remove_item_recurse_force",
     re.compile(r"(?i)\bRemove-Item\b(?=[^\n;&|]*-Recurse)(?=[^\n;&|]*-Force)")),
    ("windows_runas", re.compile("(?i)"+_WINDOWS_COMMAND_POSITION+_WINDOWS_PROGRAM_PATH+"runas"+_WINDOWS_PROGRAM_END)),
    ("windows_icacls", re.compile("(?i)"+_WINDOWS_COMMAND_POSITION+_WINDOWS_PROGRAM_PATH+"icacls"+_WINDOWS_PROGRAM_END)),
    ("windows_git_push_force", re.compile(r"(?i)\bgit\s+push\b[^\n;&|]*\s(?:--force|-f)\b")),
    ("windows_format", re.compile(r"(?i)(?:^|[;&|]\s*|\b)format(?:\.com)?(?=\s+[A-Za-z]:|\s+/[A-Za-z])")),
    # Unix patterns use word boundaries, never raw substrings.  A leading quote
    # guard keeps a deny-shaped literal that a checker passes as a quoted Python
    # token (e.g. scan_checker_tool_call({...'rm -rf /'...})) from being mistaken
    # for an actual shell command; unquoted mentions and real commands still
    # match.  rm is destructive when the same command segment carries -r, -f,
    # -rf/-fr (or a combined short-flag cluster) or --recursive/--force; sudo is
    # checked first so "sudo rm -f x" reports unix_sudo.
    ("unix_sudo", re.compile(r"(?i)(?<!['\"])\bsudo\s")),
    ("unix_rm_rf", re.compile(r"(?i)(?<!['\"])\brm\b"
                              r"(?=[^\n;&|]*\s(?:-[a-z]*[rf][a-z]*|--recursive|--force)\b)")),
    ("unix_chmod_777", re.compile(r"(?i)(?<!['\"])\bchmod\s+777\b")),
    ("unix_mkfs", re.compile(r"(?i)(?<!['\"])\bmkfs(?:\.[a-z0-9]+)?\b")),
)
CHECKER_DENY_TEXT=("Remove-Item -Recurse -Force","runas","icacls","git push --force","format",
                   "rm -rf / rm -r -f / rm --recursive --force","sudo","chmod 777","mkfs")
# Outputs must be a file under a subagent-<digits>/ tree; matching is
# case-insensitive on both sides so preflight and the runtime exact check agree
# (on Windows this mirrors the filesystem; on Unix the OS remains the boundary).
WORKSPACE_OUTPUT_PATTERN=re.compile(r"^subagent-\d+/",re.I)

def permission_level(value):
    """C4: normalise a job's optional permissions field (legacy default: full)."""
    if value is None:return DEFAULT_PERMISSION
    if isinstance(value,str) and value.strip().lower() in PERMISSION_LEVELS:
        return value.strip().lower()
    return DEFAULT_PERMISSION

def effective_permission_mode(job, role="subagent"):
    """C4: map a job's tier to the DSH sandbox mode; checkers are always read-only."""
    if role=="checker":return CHECKER_PERMISSION_MODE
    return PERMISSION_MODE_MAP[permission_level((job or {}).get("permissions"))]

def _workspace_relative_output(root,item):
    path=pathlib.Path(item)
    if not path.is_absolute():path=pathlib.Path(root)/path
    try:return path.resolve(strict=False).relative_to(pathlib.Path(root).resolve()).as_posix()
    except (OSError,ValueError):return None

def permission_workspace_violations(root,job):
    """C4: a workspace-tier job may only declare outputs under a subagent-N/ tree.

    Preflight cannot know which subagent-N the allocator will hand out, so this
    checks the required shape; _run_one_attempt re-checks the exact assigned
    workspace before launching DSH.
    """
    if not isinstance(job,dict):return []
    if permission_level(job.get("permissions"))!="workspace":return []
    outputs=job.get("outputs") if isinstance(job,dict) else None
    if not isinstance(outputs,list) or not outputs:
        return ["workspace permissions requires a nonempty outputs array inside the task's own subagent-N/ workspace"]
    violations=[]
    for item in outputs:
        if not isinstance(item,str) or not item.strip():continue
        relative=_workspace_relative_output(root,item)
        if relative is None or not WORKSPACE_OUTPUT_PATTERN.match(relative):
            violations.append(f"workspace permissions output '{item}' is outside the task's own workspace; "
                              "declare it under subagent-N/ (or use permissions=full for reports/ outputs)")
    return violations

def _workspace_output_in_workspace(relative,workspace_name):
    """C4: shared case-insensitive exact check for the assigned workspace."""
    if not isinstance(relative,str) or not isinstance(workspace_name,str):return False
    return relative.casefold().startswith(workspace_name.casefold()+"/")

def _checker_shell_command_text(item):
    """C4: collect only shell command-ish text (command/cmd/script/argv)."""
    payload=item.get("input") if isinstance(item,dict) else None
    texts=[]
    if isinstance(payload,str):texts.append(payload)
    elif isinstance(payload,dict):
        for key in ("command","cmd","script","argv"):
            value=payload.get(key)
            if isinstance(value,str):texts.append(value)
            elif isinstance(value,list):texts.extend(str(part) for part in value if isinstance(part,str))
    return "\n".join(texts)

# C4: PowerShell here-strings are data, not commands.  Mask their bodies before
# the deny scan so a checker can pass a probe script containing deny-shaped
# literals (e.g. "$code = @'...Remove-Item...'@; $code | python -") without the
# outer pwsh call being rejected.
_PS_HERE_STRING_PATTERN=re.compile(r"(?ms)@(['\"]).*?^\1@")
# C4: nested shell "-c", PowerShell "-Command"/"-c" and python "-c" payloads are
# still executed as code; extract them even when the outer argument is quoted.
# Shell extraction accepts path-qualified names (/bin/bash) and env wrappers.
_SHELL_C_PAYLOAD_PATTERN=re.compile(
    r"(?is)(?:^|[;&|\n]\s*)"
    r"(?:env\s+(?:-\S+\s+)*)?"
    r"(?:[A-Za-z_][A-Za-z0-9_]*=\S+\s+)*"
    r"(?:[^\s;&|]*/)?(?:bash|sh|zsh|dash|ksh)\b"
    r"[^\n;&|]*?\s-[a-z]*c\s+(?P<quote>['\"])(?P<body>.*?)(?P=quote)")
_POWERSHELL_PAYLOAD_PATTERN=re.compile(
    r"(?is)(?:^|[;&|\n]\s*)(?:pwsh|powershell)(?:\.exe)?\b"
    r"[^\n;&|]*?\s-(?:command|c)\s+(?P<quote>['\"])(?P<body>.*?)(?P=quote)")
_PYTHON_C_PAYLOAD_PATTERN=re.compile(
    r"(?is)(?:^|[;&|\n]\s*)(?:[^\s;&|]*/)?"
    r"(?:python(?:\d+(?:\.\d+)*)?|py)(?:\.exe)?\b"
    r"[^\n;&|]*?\s-c\s+(?P<quote>['\"])(?P<body>.*?)(?P=quote)")
# C4: a quoted executable name at command position is still the executable
# ("'rm' -rf /"); unquote just that word before masking quoted data.
_QUOTED_COMMAND_WORD_PATTERN=re.compile(
    r"(?i)(^|[;&|\n]\s*)(?:xargs\s+)?(['\"])"
    r"(rm|sudo|chmod|mkfs(?:\.[a-z0-9]+)?|Remove-Item|runas|icacls|format|git)\2")
_WINDOWS_QUOTED_PROGRAM=re.compile(
    r"(?i)(?P<prefix>"+_WINDOWS_COMMAND_POSITION+r")(?P<quote>['\"])"
    r"(?:[^'\"]*[\\/])?(?P<program>runas|icacls)(?:\.exe)?(?P=quote)(?=$|[\s;&|(){}])")
_MAX_SCAN_DEPTH=4
_PYTHON_DANGEROUS_CALLS={
    "os.system","os.popen","eval","exec","builtins.eval","builtins.exec",
    "subprocess.run","subprocess.call","subprocess.check_call",
    "subprocess.check_output","subprocess.Popen",
}

def _strip_powershell_here_strings(text):
    """C4: replace here-string bodies with spaces, preserving line structure."""
    def _mask(match):
        return "".join("\n" if ch=="\n" else " " for ch in match.group(0))
    return _PS_HERE_STRING_PATTERN.sub(_mask,text)

def _strip_quoted_literals(text):
    """C4: mask single/double quoted data before command-pattern matching."""
    out=[]
    quote=None
    escaped=False
    for ch in text:
        if quote is not None:
            if escaped:
                escaped=False
            elif ch=="\\" and quote=='"':
                escaped=True
            elif ch==quote:
                quote=None
            out.append("\n" if ch=="\n" else " ")
            continue
        if ch in ("'",'"'):
            quote=ch
            out.append(" ")
            continue
        out.append(ch)
    return "".join(out)

def _unquote_command_words(text):
    """C4: turn a quoted executable at command position into a bare word."""
    text=_WINDOWS_QUOTED_PROGRAM.sub(r"\g<prefix>\g<program>",text)
    return _QUOTED_COMMAND_WORD_PATTERN.sub(r"\1\3",text)

def _shell_c_payloads(text):
    """C4: command strings passed to bash/sh/zsh/dash/ksh -c for nested scan."""
    return [match.group("body") for match in _SHELL_C_PAYLOAD_PATTERN.finditer(text)]

def _powershell_payloads(text):
    """C4: code strings passed to pwsh/powershell -Command/-c for nested scan."""
    return [match.group("body") for match in _POWERSHELL_PAYLOAD_PATTERN.finditer(text)]

def _python_c_payloads(text):
    """C4: code strings passed to python -c for a targeted AST check."""
    return [match.group("body") for match in _PYTHON_C_PAYLOAD_PATTERN.finditer(text)]

def _python_call_name(node):
    """C4: dotted name for an ast.Call target (os.system, subprocess.run, ...)."""
    parts=[]
    while isinstance(node,ast.Attribute):
        parts.append(node.attr)
        node=node.value
    if isinstance(node,ast.Name):
        parts.append(node.id)
        return ".".join(reversed(parts))
    return ""

def _python_c_denial(code):
    """C4: deny a python -c process/eval call carrying a deny-shaped string.

    Benign verification code (pathlib/print/scan_checker_tool_call) is allowed;
    only actual process/eval call arguments are inspected, so passing
    'rm -rf /' to print() or to the scanner remains data.
    """
    try: tree=ast.parse(code)
    except (SyntaxError,ValueError): return None
    for node in ast.walk(tree):
        if not isinstance(node,ast.Call): continue
        name=_python_call_name(node.func)
        if name not in _PYTHON_DANGEROUS_CALLS and not name.startswith(("os.exec","os.spawn")):
            continue
        strings=[]
        for arg in list(node.args)+[keyword.value for keyword in node.keywords]:
            for sub in ast.walk(arg):
                if isinstance(sub,ast.Constant) and isinstance(sub.value,str):
                    strings.append(sub.value)
        if not strings: continue
        joined=" ".join(strings)
        for label,pattern in CHECKER_DENY_PATTERNS:
            match=pattern.search(joined)
            if match:
                return label,match.group(0)
    return None

_PY_EXEC_TOKEN_PATTERN=re.compile(
    r"(?i)\b(?:eval|exec|os\.system|os\.popen|subprocess\.[A-Za-z_][A-Za-z0-9_]*)\s*\(")
_PYTHON_C_IN_TEXT_PATTERN=re.compile(
    r"(?is)(?:^|[;&|\n]\s*)(?:[^\s;&|]*/)?"
    r"(?:python(?:\d+(?:\.\d+)*)?|py)(?:\.exe)?\b[^\n;&|]*?\s-c\s+")

def _python_fallback_denial(text):
    """C4: catch python -c code whose nested quotes defeat payload extraction.

    Only runs when the text actually invokes python -c and contains a process/
    eval construct; quotes are neutralised before reusing the deny patterns so
    the command string inside eval()/subprocess.run() is visible.  Benign
    print()/scanner data has no dangerous construct and is not affected.
    """
    if not _PYTHON_C_IN_TEXT_PATTERN.search(text): return None
    if not _PY_EXEC_TOKEN_PATTERN.search(text): return None
    dequoted=text.replace("'"," ").replace('"'," ")
    for label,pattern in CHECKER_DENY_PATTERNS:
        match=pattern.search(dequoted)
        if match:
            return label,match.group(0)
    return None

def _command_units(text,depth=0,units=None,python_payloads=None):
    """C4: flatten command text into scannable units and python -c payloads.

    Here-string bodies are masked first; shell/PowerShell payloads are expanded
    recursively because "-c"/"-Command" arguments are executed code.  python -c
    code is kept separately for the targeted AST check, so print()/scanner data
    stays data.
    """
    if units is None: units=[]
    if python_payloads is None: python_payloads=[]
    scan_text=_strip_powershell_here_strings(text)
    units.append(scan_text)
    if depth<_MAX_SCAN_DEPTH:
        for payload in _shell_c_payloads(scan_text)+_powershell_payloads(scan_text):
            if payload:
                _command_units(payload,depth+1,units,python_payloads)
    python_payloads.extend(_python_c_payloads(scan_text))
    return units,python_payloads

def _scan_checker_command_text(text):
    """C4: scan every command unit; return (label, match) in pattern priority."""
    units,python_payloads=_command_units(text)
    for label,pattern in CHECKER_DENY_PATTERNS:
        for unit in units:
            command_view=_strip_quoted_literals(_unquote_command_words(unit))
            match=pattern.search(command_view)
            if match:
                return label,match.group(0)
    for code in python_payloads:
        found=_python_c_denial(code)
        if found:
            return found
    fallback=_python_fallback_denial(_strip_powershell_here_strings(text))
    if fallback:
        return fallback
    return None

def _checker_has_command_field(item):
    payload=item.get("input") if isinstance(item,dict) else None
    return (isinstance(payload,dict) and isinstance(payload.get("command"),str)
            and bool(payload["command"].strip()))

def scan_checker_tool_call(item):
    """C4: return a denial record for a streamed checker tool_call, else None.

    Enforcement is fail-closed on the read-only allow-list: any tool not named
    in CHECKER_TOOL_WHITELIST is denied (write/edit/job_kill/apply_patch
    included).  Deny regexes are applied only to shell command text: pwsh/bash
    calls, or a tool call that carries an explicit input.command field.  This
    avoids rejecting read-only payloads such as grep(pattern=...),
    glob(...), read(path), todo_write(content) or skill(name).
    """
    if not isinstance(item,dict) or item.get("type")!="tool_call":return None
    tool=item.get("tool")
    normalized=tool.strip().lower() if isinstance(tool,str) else ""
    if normalized not in CHECKER_TOOL_WHITELIST:
        detail=(f"checker may not use write-capable tool {tool!r}"
                if normalized in CHECKER_TOOL_DENYLIST
                else f"checker tool {tool!r} is not in the read-only allow-list")
        return {"reason":"tool_not_whitelisted","tool":tool,"pattern":None,"detail":detail}
    if normalized in CHECKER_SHELL_TOOLS or _checker_has_command_field(item):
        text=_checker_shell_command_text(item)
        found=_scan_checker_command_text(text)
        if found:
            label,matched=found
            return {"reason":"deny_pattern","tool":tool,"pattern":label,"match":matched,
                    "command":_clip_text(text,400)}
    return None

def checker_permission_prompt():
    """C4: the checker prompt block for the read-only tier, allow-list and deny list."""
    allowed=", ".join(CHECKER_TOOL_WHITELIST)
    denied=", ".join(CHECKER_TOOL_DENYLIST)
    deny="; ".join(CHECKER_DENY_TEXT)
    return ("Permission policy (C4, enforced by the scheduler; not negotiable): sandbox mode is read-only. "
            f"Allowed tools (any tool not listed is denied): {allowed}. "
            f"Write/control tools explicitly denied: {denied}. "
            f"Never run these shell commands: {deny}. "
            "Use only the listed tools. For local source or references use read/grep. "
            "External searches are outside this checker role. "
            "The scheduler scans pwsh/bash command text as each tool call is streamed (best-effort, "
            "before the call completes); a match terminates the run, records a checker_tool_denied event, "
            "and rejects the check. The read-only sandbox remains the primary boundary.")

def write_prompt_snapshot(root,execution,role,job,prompt,system_prompt,provider,model,effort):
    """B3: write <check-agent-N>/runs/<stamp>/prompt-snapshot.json for one check run."""
    execution=pathlib.Path(execution)
    meta=job.get("_prompt_meta") if isinstance(job.get("_prompt_meta"),dict) else {}
    tools=meta.get("tools") if isinstance(meta.get("tools"),list) else ROLE_TOOL_PROFILE.get(role,[])
    skills=meta.get("skills") if isinstance(meta.get("skills"),list) else _project_skill_names(root)
    task_text=job.get("task","") if isinstance(job.get("task"),str) else ""
    task_sha=meta.get("task_sha256") if isinstance(meta.get("task_sha256"),str) else _text_sha256(task_text)
    prefix_payload={"role":role,
                    "system_prompt_sha256":_text_sha256(system_prompt),
                    "instructions_sha256":meta.get("instructions_sha256"),
                    "tools":tools,"skills":skills,
                    "model":{"provider":provider,"model":model,"reasoning_effort":effort},
                    "rules_sha256":meta.get("rules_sha256")}
    prefix_sha=hashlib.sha256(json.dumps(prefix_payload,sort_keys=True,ensure_ascii=False,
                                         separators=(",",":")).encode("utf-8")).hexdigest()
    previous=None
    try:snapshots=sorted(execution.parent.glob("*/prompt-snapshot.json"),reverse=True)
    except OSError:snapshots=[]
    for path in snapshots:
        if path.parent==execution:continue
        try:item=read(path)
        except (OSError,ValueError):continue
        if isinstance(item,dict) and item.get("prefix_sha256")==prefix_sha:
            previous=path;break
    snapshot={"created":now(),"role":role,"workspace":str(execution.parent.parent),
              "system_prompt":{"summary":meta.get("system_prompt_summary") or _role_prompt_summary(role),
                               "sha256":_text_sha256(system_prompt),"chars":len(system_prompt)},
              "tools":tools,"skills":skills,
              "model":{"provider":provider,"model":model,"reasoning_effort":effort},
              "task":{"sha256":task_sha,"chars":meta.get("task_chars",len(task_text))},
              "evidence":meta.get("evidence"),
              "prefix_sha256":prefix_sha,"prefix_reused":previous is not None,
              "prompt_sha256":_text_sha256(prompt),"prompt_chars":len(prompt)}
    if previous is not None:snapshot["prefix_reused_from"]=str(previous)
    write(execution/"prompt-snapshot.json",snapshot)
    return snapshot

def _drain_dsh_events(events_path, offset, partial, sink):
    """B6: read only the newly appended DSH JSONL lines and feed each event."""
    if not events_path.exists():return offset,partial
    try:size=events_path.stat().st_size
    except OSError:return offset,partial
    if size<offset:
        offset=0;partial=b""
    if size==offset:return offset,partial
    try:
        with events_path.open("rb") as handle:
            handle.seek(offset);data=handle.read()
    except OSError:return offset,partial
    offset+=len(data)
    data=partial+data
    lines=data.split(b"\n")
    partial=lines.pop() if lines else b""
    for line in lines:
        line=line.strip()
        if not line:continue
        try:item=json.loads(line.decode("utf-8",errors="replace"))
        except ValueError:continue
        if isinstance(item,dict):sink(item)
    return offset,partial

def monitor_process(proc, events_path, timeout, stall_timeout, on_progress, stall_action="warn",
                    result=None, root=None, workspace=None, role="subagent", on_stall=None,
                    stage=None, attempt=None, dispatch=None, run_id=None, tool_guard=None, max_tool_calls=None,
                    cancel_path=None):
    started=time.monotonic();last_activity=started;last_update=started;last_size=-1;quiet_reported=False
    # A8: configurable stall intervention (warn/ask/kill), defaulting to warn.
    action=(stall_action or "warn").lower()
    if action not in ("warn","ask","kill"):action="warn"
    context=_current_run_context()
    if run_id is None and context is not None:run_id=context.run_id
    if dispatch is None and context is not None:dispatch=context.dispatch
    event_offset=0;event_partial=b""
    guard_denial=None
    tool_calls=0
    seen_agy_tool_steps=set()
    seen_agy_step_usage=False
    def emit(item):
        nonlocal guard_denial,tool_calls,seen_agy_step_usage
        kind=item.get("type")
        agy_event=str(item.get("event") or "").lower()
        codex_inner=item.get("item") if isinstance(item.get("item"),dict) else {}
        agy_su=item.get("step_update") if isinstance(item.get("step_update"),dict) else {}
        agy_res=item.get("result") if isinstance(item.get("result"),dict) else {}
        if kind=="tool_call":
            tool_calls+=1
        elif kind=="item.started" and codex_inner.get("type") in ("command_execution","mcp_tool_call","collab_tool_call"):
            tool_calls+=1
        elif agy_event=="step_update" and agy_su.get("step_type")=="tool":
            step_idx=agy_su.get("step_index")
            if isinstance(step_idx,int):
                if step_idx not in seen_agy_tool_steps:
                    seen_agy_tool_steps.add(step_idx)
                    tool_calls+=1
            elif str(agy_su.get("state") or "").upper() in ("DONE","ERROR"):
                tool_calls+=1
        # C4: denial scan runs on each streamed tool_call before the child keeps
        # going; a hit is recorded once and terminates the run.
        if tool_guard is not None and guard_denial is None:
            denial=tool_guard(item)
            if denial:
                guard_denial=denial
                if result is not None:
                    result["tool_denial"]=denial
                    result["tool_guard_denied"]=True
                record={"event":"checker_tool_denied","type":"checker_tool_denied","status":"denied",
                        "stage":stage,"attempt":attempt,"workspace":workspace,"role":role,
                        "tool":denial.get("tool"),"pattern":denial.get("pattern"),
                        "reason":denial.get("reason"),"match":denial.get("match"),
                        "command":denial.get("command"),"run_id":run_id,"dispatch":dispatch,
                        "source":str(events_path)}
                if root is not None:
                    event(root,"checker_tool_denied",workspace=workspace,role=role,tool=record["tool"],
                          pattern=record["pattern"],reason=record["reason"],match=record["match"],
                          command=record["command"],run_id=run_id,dispatch=dispatch,source=record["source"])
                append_unified_event(root,record)
        usage=item.get("usage") if isinstance(item.get("usage"),dict) else None
        if usage is None and agy_event=="step_update" and isinstance(agy_su.get("usage"),dict):
            usage=agy_su.get("usage")
            seen_agy_step_usage=True
        elif usage is None and agy_event=="result" and isinstance(agy_res.get("usage"),dict) and not seen_agy_step_usage:
            usage=agy_res.get("usage")
        event_kind=kind or agy_event or None
        phase=item.get("phase") or codex_inner.get("type") or agy_su.get("step_type")
        agy_tool_info=agy_su.get("tool_info") if isinstance(agy_su.get("tool_info"),dict) else {}
        tool_name=item.get("tool") or codex_inner.get("tool") or agy_su.get("tool_name") or agy_tool_info.get("name")
        status_val=item.get("status") or codex_inner.get("status") or agy_su.get("state") or agy_res.get("status") or item.get("phase") or event_kind
        payload={"event":event_kind,"type":event_kind,
                 "stage":stage,"attempt":attempt,"workspace":workspace,"role":role,
                 "phase":phase,"tool":tool_name,
                 "status":status_val,
                 "run_id":run_id,"dispatch":dispatch,"source":str(events_path)}
        if usage:
            payload["usage"]=usage
            payload["token_usage"]=usage
            total=_usage_total(usage)
            if total is not None:payload["total_tokens"]=total
        agy_init=item.get("init") if isinstance(item.get("init"),dict) else {}
        sid=(item.get("sessionId") or item.get("session_id") or item.get("thread_id")
             or item.get("conversation_id") or agy_su.get("conversation_id")
             or agy_res.get("conversation_id") or agy_init.get("conversation_id"))
        if sid:
            payload["session_id"]=sid
        append_unified_event(root,payload)
    def drain(final=False):
        nonlocal event_offset,event_partial
        event_offset,event_partial=_drain_dsh_events(events_path,event_offset,event_partial,emit)
        if final and event_partial.strip():
            try:item=json.loads(event_partial.decode("utf-8",errors="replace"))
            except ValueError:item=None
            if isinstance(item,dict):emit(item)
            event_partial=b""

    def over_tool_limit():
        return max_tool_calls is not None and tool_calls>max_tool_calls

    def finish(outcome):
        drain(final=True)
        # A denied call can be the last event even when the child has already
        # exited; keep the terminal status consistent with the recorded denial.
        if guard_denial is not None and outcome!="tool_denied":outcome="tool_denied"
        if over_tool_limit():
            if result is not None:
                result.update(tool_calls=tool_calls,max_tool_calls=max_tool_calls)
            if outcome in ("completed","failed"):outcome="tool_limit"
        append_unified_event(root,{"event":"monitor_finished","type":"monitor_finished",
            "stage":stage,"attempt":attempt,"workspace":workspace,"role":role,
            "status":outcome,"run_id":run_id,"dispatch":dispatch,"source":str(events_path)})
        return outcome
    while proc.poll() is None:
        now_time=time.monotonic()
        size=events_path.stat().st_size if events_path.exists() else 0
        if size!=last_size:
            last_size=size;last_activity=now_time;quiet_reported=False
        drain()
        if guard_denial is not None:
            # C4: stop the checker as soon as a denied tool call is announced.
            terminate_tree(proc,result)
            return finish("tool_denied")
        if cancel_path is not None and cancel_path.is_file():
            terminate_tree(proc,result)
            return finish("cancelled")
        if context is not None and root==context.root and not context.budget.has_capacity():
            append_unified_event(root,context.budget._payload(
                {"stage":stage,"_attempt":attempt},workspace,role,"budget_paused","budget_paused"))
            terminate_tree(proc,result)
            return finish("budget_paused")
        if over_tool_limit():
            terminate_tree(proc,result)
            return finish("tool_limit")
        if timeout is not None and now_time-started>=timeout:
            terminate_tree(proc,result);return finish("timeout")
        if now_time-last_activity>=stall_timeout and not quiet_reported:
            idle=round(now_time-last_activity)
            if action=="kill":
                on_progress(round(now_time-started),idle,size)
                terminate_tree(proc,result)
                if root is not None:event(root,"worker_stall_killed",workspace=workspace,role=role,idle_seconds=idle,event_bytes=size)
                return finish("stalled")
            if action=="ask":
                pending={"stalled_at":now(),"idle_seconds":idle,"event_bytes":size}
                if on_stall:on_stall(pending)
                if root is not None:event(root,"worker_stalled_pending",workspace=workspace,role=role,**pending)
            on_progress(round(now_time-started),idle,size)
            quiet_reported=True
        if now_time-last_update>=30:
            on_progress(round(now_time-started),round(now_time-last_activity),size)
            last_update=now_time
        time.sleep(.5)
    return finish("completed" if proc.returncode==0 else "failed")

def normalize_sub_adapter(value):
    """C11: validate the optional jobs.adapter field; absent means the native dsh adapter."""
    if value is None:return DEFAULT_SUB_ADAPTER
    if not isinstance(value,str) or value.strip().lower() not in SUB_ADAPTERS:
        raise ValueError("adapter must be one of "+"/".join(SUB_ADAPTERS)+f", got {value!r}")
    return value.strip().lower()

def _adapter_task_message(job,name,role):
    """C11: the single task message written as one JSONL line to adapter stdin."""
    fields=("provider","model","kind","outputs","acceptance","timeout_seconds","stall_seconds")
    return {"type":"task","protocol":ADAPTER_PROTOCOL,"task":job.get("task",""),
            "workspace":name,"role":role,
            "job":{field:job[field] for field in fields if job.get(field) is not None}}

# C11: deterministic mock adapter.  It is a real subprocess that reads one
# JSONL task message from stdin and answers with JSONL reply/final messages,
# so tests exercise the same stdin/stdout contract as a future external adapter.
MOCK_ADAPTER_SOURCE=r'''
import hashlib, json, sys

def emit(payload):
    sys.stdout.write(json.dumps(payload, ensure_ascii=False) + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    try:
        message = json.loads(raw)
    except ValueError:
        emit({"type": "reply", "status": "error", "error": "mock adapter: invalid JSON line"})
        continue
    if not isinstance(message, dict):
        emit({"type": "reply", "status": "error", "error": "mock adapter: message must be an object"})
        continue
    kind = message.get("type")
    if kind == "task":
        text = str(message.get("task", ""))
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]
        session = "mock-" + digest
        emit({"type": "reply", "status": "accepted", "session_id": session,
              "task_sha256": digest, "protocol": message.get("protocol")})
        emit({"type": "final", "status": "completed", "text": "MOCK_ECHO: " + text,
              "session_id": session, "echo": text, "deterministic": True})
    else:
        emit({"type": "reply", "status": "ignored", "message_type": kind})
'''

def _mock_adapter_command():
    return [sys.executable,"-c",MOCK_ADAPTER_SOURCE]

def _apply_windows_proxy(env):
    if os.name!="nt":return
    import urllib.request
    for scheme,proxy in urllib.request.getproxies_registry().items():
        if scheme in ("http","https"):
            env.setdefault(f"{scheme.upper()}_PROXY",proxy)
    existing=env.get("NO_PROXY") or env.get("no_proxy") or ""
    env["NO_PROXY"]=",".join(filter(None,(existing,"localhost","127.0.0.1","::1")))

def _resolve_agy_bin():
    configured=os.environ.get("ADMS_AGY_BIN")
    if configured and pathlib.Path(configured).is_file():
        return str(pathlib.Path(configured))
    found=shutil.which("agy")
    if found:return found
    candidates=[]
    if os.name=="nt":
        local_app=os.environ.get("LOCALAPPDATA")
        if local_app:
            candidates.append(pathlib.Path(local_app)/"agy"/"bin"/"agy.exe")
        candidates.append(pathlib.Path.home()/"AppData"/"Local"/"agy"/"bin"/"agy.exe")
    else:
        candidates.append(pathlib.Path.home()/".local"/"bin"/"agy")
    for candidate in candidates:
        if candidate.is_file():return str(candidate)
    raise FileNotFoundError("agy CLI executable not found; install agy or set ADMS_AGY_BIN")

def _resolve_codex_bin():
    configured=os.environ.get("ADMS_CODEX_BIN")
    if configured and pathlib.Path(configured).is_file():
        return str(pathlib.Path(configured))
    found=shutil.which("codex")
    if found:return found
    if os.name=="nt":
        windows_apps=pathlib.Path(os.environ.get("ProgramFiles",r"C:\Program Files"))/"WindowsApps"
        if windows_apps.is_dir():
            for candidate in sorted(windows_apps.glob("OpenAI.Codex_*/app/resources/codex.exe"),reverse=True):
                if candidate.is_file():return str(candidate)
    raise FileNotFoundError("codex CLI executable not found; install codex or set ADMS_CODEX_BIN")

def _agy_workspace_settings(env_path, permission_mode):
    if permission_mode=="read-only":
        policy={
            "allowNonWorkspaceAccess":False,
            "enableTerminalSandbox":False,
            "toolPermission":"request-review",
            "permissions":{"deny":["write_file(*)","command(*)"]},
        }
    else:
        commands=("python","node","rg","git","iverilog","vvp","verilator",
                  "vivado","xvlog","xelab","xsim","yosys","pdftotext")
        safe_tail=r"(?:\s+[^;&|<>`$\r\n]*)?$"
        rules=[]
        for cmd_name in commands:
            loc=shutil.which(cmd_name,path=env_path)
            if loc:
                loc_path=pathlib.Path(loc)
                for inv in dict.fromkeys((cmd_name,loc_path.stem.lower(),loc_path.name.lower(),loc_path.stem,loc_path.name)):
                    rule=f"command(regex:^{re.escape(inv)}{safe_tail})"
                    if rule not in rules:rules.append(rule)
        for builtin in ("python3","py","Get-ChildItem","Get-Content","Test-Path","Select-String"):
            rule=f"command(regex:^{re.escape(builtin)}{safe_tail})"
            if rule not in rules:rules.append(rule)
        policy={
            "allowNonWorkspaceAccess":False,
            "enableTerminalSandbox":False,
            "toolPermission":"request-review",
            "permissions":{
                "allow":rules,
                "deny":["read_url(*)","execute_url(*)","download_url(*)"],
            },
        }
    return json.dumps(policy,ensure_ascii=False,separators=(",",":"))

def _parse_attempt_events(events_path, adapter):
    session_id=None
    final_text=""
    chunks=[]
    cli_error=None
    codex_error=None
    if not events_path.exists():
        return session_id,final_text,cli_error
    for line in events_path.read_text(encoding="utf-8",errors="replace").splitlines():
        line=line.strip()
        if not line:continue
        try:item=json.loads(line)
        except ValueError:continue
        if not isinstance(item,dict):continue
        if adapter=="antigravity":
            agy_event=str(item.get("event") or "").lower()
            if agy_event:
                session_id=item.get("conversation_id") or session_id
                if agy_event=="init":
                    body=item.get("init") if isinstance(item.get("init"),dict) else {}
                    session_id=body.get("conversation_id") or session_id
                elif agy_event=="step_update":
                    su=item.get("step_update") if isinstance(item.get("step_update"),dict) else {}
                    session_id=su.get("conversation_id") or session_id
                    step_type=str(su.get("step_type") or "").lower()
                    delta=su.get("text_delta")
                    if isinstance(delta,str) and delta and step_type not in {"thought","thinking","reasoning"}:
                        chunks.append(delta)
                elif agy_event=="result":
                    res=item.get("result") if isinstance(item.get("result"),dict) else item
                    session_id=res.get("conversation_id") or session_id
                    resp=res.get("response")
                    if isinstance(resp,str) and resp:final_text=resp
                    status=str(res.get("status") or "").upper()
                    if res.get("error"):cli_error=str(res.get("error"))
                    elif status and status!="SUCCESS":cli_error=f"antigravity ended with status {status}"
                elif agy_event=="error":
                    err_val=item.get("error") or item.get("message")
                    cli_error=str(err_val or "antigravity error")
                continue
            if item.get("status") is not None or item.get("error") is not None:
                session_id=item.get("conversation_id") or session_id
                resp=item.get("response")
                if isinstance(resp,str) and resp:final_text=resp
                status=str(item.get("status") or "").upper()
                if item.get("error"):cli_error=str(item.get("error"))
                elif status and status!="SUCCESS":cli_error=f"antigravity ended with status {status}"
                continue
        if adapter=="codex":
            kind=item.get("type")
            if kind=="thread.started" and item.get("thread_id"):
                session_id=item.get("thread_id")
            elif kind=="item.completed":
                inner=item.get("item") if isinstance(item.get("item"),dict) else {}
                if inner.get("type")=="agent_message" and isinstance(inner.get("text"),str):
                    final_text=inner["text"]
            elif kind=="turn.failed":
                err_obj=item.get("error") if isinstance(item.get("error"),dict) else {}
                cli_error=str(err_obj.get("message") or "codex turn failed")
            elif kind=="error":
                codex_error=str(item.get("message") or item.get("error") or "codex error")
            continue
        # C11: the JSONL contract uses session_id; native DSH events use
        # sessionId on an initial session message.  Accept both.
        sid=item.get("session_id") or item.get("sessionId")
        if sid and not session_id:session_id=sid
        kind=item.get("type")
        if kind=="session" and item.get("sessionId"):session_id=item.get("sessionId")
        if kind=="final":final_text=item.get("text","")
        if kind=="error":
            cli_error=str(item.get("message") or item.get("error") or "dsh error")
        elif kind=="status" and item.get("phase")=="turn_end":
            reason=item.get("reason")
            if isinstance(reason,dict) and str(reason.get("kind") or "").lower()=="error":
                cli_error=str(reason.get("message") or reason.get("detail") or "dsh turn_end error")
    if not final_text and chunks:
        final_text="".join(chunks).strip()
    if not cli_error and codex_error and not final_text:
        cli_error=codex_error
    return session_id,final_text,cli_error

def _adapter_contract(adapter):
    """C11: adapter-specific wire description recorded in runs/<stamp>/adapter.json."""
    if adapter=="mock":
        return {"stdin":"jsonl","stdout":"jsonl",
                "contract":"stdin JSONL task message; stdout JSONL reply/final messages"}
    if adapter=="antigravity":
        return {"stdin":"agy-stream-json","stdout":"agy-stream-json",
                "contract":"native antigravity CLI (agy --input-format stream-json --output-format stream-json)"}
    if adapter=="codex":
        return {"stdin":"prompt","stdout":"codex-jsonl",
                "contract":"native codex exec --json: prompt on stdin; Codex JSONL events on stdout"}
    return {"stdin":"prompt","stdout":"dsh-jsonl",
            "contract":"native dsh headless: prompt on stdin; DSH JSONL events on stdout"}

def _run_one_attempt(root, job, name, role="subagent"):
    workspace=root/name;workspace.mkdir(exist_ok=True)
    execution=workspace/"runs"/(datetime.datetime.now().strftime("%Y%m%d-%H%M%S")+"-"+uuid.uuid4().hex[:8]);execution.mkdir(parents=True)
    provider,model=effective_model_route(job.get("provider","deepseek-official"),job.get("model","deepseek-flash"))
    provider,model=canonical_sub_route(provider,model)
    adapter=infer_sub_adapter(provider,model,job.get("adapter"))
    effort=validate_route(provider,model,role,root,adapter=adapter,requested_effort=job.get("reasoning_effort"))
    if adapter=="antigravity" and effort and isinstance(model,str) and _ADMS_HYDROGEN_SLUG_RE.fullmatch(model):
        model=f"gemini-4-hydrogen-{effort}"
    patch=execution/"model.patch.yml"
    if adapter in ("dsh","mock"):
        model_patch(provider,model,patch,effort)
    task=job["task"]
    # C4: declared tier -> DSH sandbox mode.  Checkers are pinned regardless.
    permission_declared=permission_level(job.get("permissions"))
    permission_mode=effective_permission_mode(job,role)
    # B3: keep the system prefix stable across revision/recheck rounds; only the
    # request/evidence block after it changes.
    system_prompt=(f"You are a project subagent. Project root: {root}. Your workspace: {workspace}. "
            "Your scope is limited to the assigned task. Modify shared files only when required by the task. "
            "Use tools as needed. Report actual results, modified files, verification, and outstanding issues.")
    outputs=job.get("outputs") or []
    declared_paths=[str((root/path).resolve()) for path in outputs]
    outputs_note=("\nDeclared output paths (write these exact project paths):\n"+
                  "\n".join(declared_paths)) if declared_paths else ""
    request_block="\n\nTask:\n"+task+outputs_note
    if role == "checker":
        system_prompt=(f"You are the independent project checker. Project root: {root}. "
                "Inspect task assignments or actual completed work and evidence using tools as needed. "
                "Do not perform the delegated implementation. Be objective and identify missing evidence. "
                "Prioritize substantive correctness, use provided deterministic check evidence, "
                "Use the listed local tools only. Stay within the supplied artifacts and "
                "separate minor issues from blockers. "
                "Cite findings as file:line plus the stable REVIEW.md rule id when one applies; list every location of the same "
                "issue class. Prefix findings that already existed upstream before this task with [pre-existing]: they are not "
                "counted as the worker's failure. "
                "Your final answer must be exactly one JSON object with keys approved (boolean), "
                "reason (string), evidence (array of strings), issues (array of strings), "
                "guidance (string, actionable corrective steps and how to verify them; required when rejecting).")
        system_prompt=system_prompt+"\n\n"+checker_permission_prompt()
        request_block="\n\nReview request:\n"+task
    elif role == "planner":
        system_prompt=(f"You are the independent project checker for {name}. Project root: {root}. "
                "Decompose the unresolved problems into 2 or 3 bounded sub-tasks for helper agents. "
                "Each helper works in its own workspace and should avoid overlapping writes; specify the relevant existing artifacts and acceptance criteria. "
                "Do not implement the fixes yourself. Return exactly JSON: {\"tasks\":[{\"task\":\"...\"}, ...]}.")
        request_block="\n\n"+task
    elif role == "planning-peer":
        system_prompt=("You are the central agent's technical interlocutor during analysis and planning. "
                       "Use only the supplied decision brief. Do not call tools or perform implementation. "
                       "Directly challenge one assumption that could change the choice, with a calculation, "
                       "concrete counterexample, or falsifiable check. State which supplied facts you rely on, "
                       "what remains uncertain, and what would reverse your recommendation. An alternative "
                       "must satisfy the original constraints separately. If the incumbent holds, say so. "
                       "Respond in the brief's language. Your response is a planning recommendation.")
    # C5: built-in kind templates route executor and checker emphasis.  They are
    # additive so existing prompts keep every earlier instruction.
    task_kind=normalize_kind(job.get("kind"))
    if role=="subagent":
        system_prompt=system_prompt+"\n\n"+kind_executor_template(task_kind)
    elif role=="checker":
        system_prompt=system_prompt+"\n\n"+kind_checker_template(task_kind)
    # B4: root -> workspace AGENTS.md, then an on-demand knowledge hint.
    instruction_block,instruction_sources=("",None) if role=="planning-peer" else project_instructions(root,workspace)
    # B8: skills are opt-in per job.  Only name+description enter the prompt;
    # the SKILL.md body stays on disk for the subagent to read only if needed.
    skills_declared=isinstance(job.get("skills"),list)
    skill_block,skill_summaries,missing_skills=("",[],None)
    if role=="subagent" and skills_declared:
        skill_block,skill_summaries,missing_skills=skill_prompt_block(root,job)
    if instruction_sources is not None or skills_declared:
        meta=job.get("_prompt_meta") if isinstance(job.get("_prompt_meta"),dict) else {}
        if instruction_sources is not None:
            meta["instructions_sha256"]=_text_sha256(instruction_block)
        if skills_declared:
            meta["skills"]=[item["directory"] for item in skill_summaries]
            meta["skill_summaries"]=[{"name":item["name"],"directory":item["directory"],
                                      "description":item["description"],"path":item["path"]}
                                     for item in skill_summaries]
            meta["skills_missing"]=missing_skills or []
        job["_prompt_meta"]=meta
    if missing_skills:
        append_unified_event(root,{"event":"skill_missing","status":"warning","workspace":name,"role":role,
            "skills":missing_skills,"project_root":str(root)})
    system_prompt+=(" For background progress query status once and return. "
                    "Do not spend a tool call sleeping or polling another session; the scheduler monitors it.")
    if role=="planning-peer":
        prompt=system_prompt+request_block
    else:
        prompt=environment_context()+instruction_block+skill_block+system_prompt+request_block
    env=os.environ.copy();env["DSH_HOME"]=str(HOME);env["DSH_PERMISSION_MODE"]=permission_mode
    # A new terminal may not yet inherit persistent Windows user environment variables.
    if os.name == "nt":
        import winreg
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as key:
            i=0
            while True:
                try: var,value,_=winreg.EnumValue(key,i);i+=1
                except OSError: break
                if isinstance(value,str) and var not in env: env[var]=os.path.expandvars(value)
    # The Web profile stores Bailian's key in DSH's managed credentials.
    # Some headless launches cannot resolve that store, so pass its existing
    # value only to the child process, without putting it in patches or logs.
    if provider in ("bailian", "bailian-kimi") and not env.get("DASHSCOPE_API_KEY"):
        credentials = HOME / ".credentials.yaml"
        if credentials.exists():
            stored = yaml.load(credentials.read_text(encoding="utf-8"), Loader=ConfigLoader)
            key = stored.get("refs", {}).get("DASHSCOPE_API_KEY")
            if key: env["DASHSCOPE_API_KEY"] = key
    context=_current_run_context()
    stage=job.get("stage");attempt=job.get("_attempt",1)
    run_id=context.run_id if context is not None else None
    dispatch=context.dispatch if context is not None else None
    # C3: every result carries a verification stamp plus real executed commands.
    result={"workspace":str(workspace),"execution":str(execution),"provider":provider,"model":model,"reasoning_effort":effort,"started":now(),"status":"running","task":task,
            "verified_by":"none","executed":[]}
    # C5: task identity and kind travel with every attempt so settle/final
    # records and the C13 artifact chain can find their owning task object.
    if _valid_task_id(job.get("_task_id")):result["task_id"]=job["_task_id"]
    result["kind"]=task_kind
    # C4: the effective tier/mode is auditable in result.json; a checker is
    # always read-only even when the originating job declared another tier.
    result["permissions"]=permission_declared
    result["permission_mode"]=permission_mode
    # C11: the adapter and wire protocol are auditable on every attempt, and the
    # same field set is emitted for dsh and mock (result isomorphism contract).
    result["adapter"]=adapter
    result["adapter_protocol"]=ADAPTER_PROTOCOL
    if role=="checker":
        result["permission_override"]="checker_read_only"
        result["tool_whitelist"]=list(CHECKER_TOOL_WHITELIST)
        result["tool_denylist"]=list(CHECKER_TOOL_DENYLIST)
        result["deny_patterns"]=[label for label,_ in CHECKER_DENY_PATTERNS]
    if skills_declared:
        result["skills"]=[item["directory"] for item in skill_summaries]
        result["skill_summaries"]=[{"name":item["name"],"directory":item["directory"],
                                    "description":item["description"],"path":item["path"]}
                                   for item in skill_summaries]
        if missing_skills:result["skill_warnings"]=missing_skills
    if instruction_sources is not None:result["instruction_sources"]=instruction_sources
    # C4: preflight can only validate the subagent-N/ shape (the allocator has
    # not run yet), so the exact assigned workspace is re-checked before launch.
    if role!="checker" and permission_declared=="workspace":
        declared_outputs=job.get("outputs") if isinstance(job.get("outputs"),list) else []
        outside=[item for item in declared_outputs if isinstance(item,str) and item.strip()
                 and not _workspace_output_in_workspace(_workspace_relative_output(root,item),workspace.name)]
        if not declared_outputs or outside:
            result.update(status="permission_denied",loop_status="permission_workspace_mismatch",
                          permission_denied={"workspace":workspace.name,"outside":outside},
                          error=("C4 workspace permissions require every output inside the assigned "
                                 f"workspace {workspace.name}/; outside: {outside or 'outputs is empty'}"))
            write(execution/"result.json",result)
            progress(root,name,"permission_denied",role=role,status=result["status"],
                     assigned_workspace=workspace.name,outside=outside)
            return result
    if role in ("checker","planner"):
        try:
            write_prompt_snapshot(root,execution,role,job,prompt,system_prompt,provider,model,effort)
            result["prompt_snapshot"]=str(execution/"prompt-snapshot.json")
        except (OSError,TypeError,ValueError):
            # Snapshot metadata must never abort the actual check run.
            pass
    # C11: adapter dispatch.  All adapters share the normalised result skeleton;
    # only argv/stdin/env differ across dsh, antigravity, codex and mock.
    contract=_adapter_contract(adapter)
    write(execution/"adapter.json",{"adapter":adapter,"protocol":ADAPTER_PROTOCOL,
        **contract,"task_sha256":_text_sha256(task)})
    args=None
    stdin_text=prompt
    launch_error=None
    if adapter=="mock":
        env.setdefault("PYTHONIOENCODING","utf-8")
        args=_mock_adapter_command()
        task_message=_adapter_task_message(job,name,role)
        stdin_text=json.dumps(task_message,ensure_ascii=False)+"\n"
        _write_text_atomic(execution/"adapter-input.jsonl",stdin_text)
    elif adapter=="antigravity":
        for parent_var in ("ANTIGRAVITY_CONVERSATION_ID","ANTIGRAVITY_LS_ADDRESS",
                           "ANTIGRAVITY_CSRF_TOKEN","ANTIGRAVITY_PROJECT_ID"):
            env.pop(parent_var,None)
        _apply_windows_proxy(env)
        env.setdefault("PYTHONIOENCODING","utf-8")
        env.setdefault("PYTHONUTF8","1")
        try:
            agy_bin=_resolve_agy_bin()
            args=[agy_bin,"--input-format","stream-json","--output-format","stream-json",
                  "--disable-slash-commands","--model",model]
            if permission_mode=="read-only":
                args+=["--mode","plan","--settings",_agy_workspace_settings(env.get("PATH"),"read-only")]
            elif permission_mode=="workspace-write":
                args+=["--mode","accept-edits","--settings",_agy_workspace_settings(env.get("PATH"),"workspace-write")]
            else:
                args+=["--dangerously-skip-permissions"]
            if job.get("session_id"):
                args+=["--conversation",str(job["session_id"])]
            stdin_text=json.dumps({"event":"user","message":{"content":prompt}},ensure_ascii=False)+"\n"
        except FileNotFoundError as exc:
            launch_error=str(exc)
    elif adapter=="codex":
        _apply_windows_proxy(env)
        env.setdefault("PYTHONIOENCODING","utf-8")
        env.setdefault("PYTHONUTF8","1")
        if env.get("ADMS_CODEX_STANDALONE")=="1" and env.get("ADMS_CODEX_BIN"):
            for codex_var in ("CODEX_WINDOWS_REGISTERED_CORE","CODEX_WINDOWS_SANDBOX_PACKAGE_FAMILY",
                              "CODEX_APP_RUNTIME_CLI_PATH","CODEX_APP_TOOLS_PIPE_PATH",
                              "CODEX_TASK_WORKSPACE_VERIFYING_IDENTITY","CODEX_INTERNAL_ORIGINATOR_OVERRIDE"):
                env.pop(codex_var,None)
        try:
            codex_bin=_resolve_codex_bin()
            sid=job.get("session_id")
            args=[codex_bin,"exec"]
            if sid:
                args.append("resume")
            else:
                args+=["--color","never"]
            args+=["--json","--skip-git-repo-check",
                   "-c",f"sandbox_mode={json.dumps(permission_mode)}",
                   "-c",'approval_policy="never"',
                   "--model",model,
                   "-c",f"model_reasoning_effort={json.dumps(effort or 'high')}"]
            if sid:
                args.append(str(sid))
            args.append("-")
            stdin_text=prompt
        except FileNotFoundError as exc:
            launch_error=str(exc)
    else:
        args=[str(NODE),str(BIN),"headless","--patch",str(patch),"--json"]
        if job.get("session_id"):args += ["--session-id",job["session_id"]]
        args += ["-"]
        stdin_text=prompt
    write(execution/"result.json",result)
    if launch_error is not None:
        result.update(status="failed",error=launch_error,finished=now(),session_id=None,final="")
        write(execution/"result.json",result)
        progress(root,name,"finished",role=role,status=result["status"],exit_code=None,execution=str(execution))
        return result
    progress(root,name,"started",role=role,pid=None,execution=str(execution))
    slot=None
    try:
        # B2: token budget first (never holds a concurrency slot while queued),
        # then a global subprocess slot.
        slot=_acquire_execution_slot(context,job,name,role)
        with (execution/"events.jsonl").open("wb") as out,(execution/"stderr.log").open("wb") as err:
            proc=None
            try:
                proc=subprocess.Popen(args,cwd=workspace,env=env,stdin=subprocess.PIPE,stdout=out,stderr=err,creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
                result["pid"]=proc.pid
                if context and context.dispatch:
                    kind="foreground-runs" if context.dispatch.startswith("run-") else "dispatches"
                    lease=root/"main"/kind/context.dispatch/"workers"/f"{execution.name}.json"
                    write(lease,{"pid":proc.pid,"created_time":process_creation_time(proc.pid),
                                 "cmdline_hash":command_hash(args),"execution":str(execution)})
                write(execution/"result.json",result)
                try:
                    proc.stdin.write(stdin_text.encode("utf-8"))
                except (BrokenPipeError, OSError):
                    pass
                finally:
                    try:
                        proc.stdin.close()
                    except OSError:
                        pass
                advisory_runtime=os.environ.get("MULTI_HUB_ADVISORY_RUNTIME")=="1"
                result["status"]=monitor_process(proc,execution/"events.jsonl",
                    None if advisory_runtime else job.get("timeout_seconds",1800),job.get("stall_seconds",300),
                    lambda elapsed,idle,size:progress(root,name,"running",role=role,pid=proc.pid,elapsed_seconds=elapsed,idle_seconds=idle,event_bytes=size,
                                                     last_activity=recent_activity(execution/"events.jsonl")),
                    stall_action="warn" if advisory_runtime else job.get("stall_action","warn"),
                    result=result,root=root,workspace=name,role=role,
                    stage=stage,attempt=attempt,dispatch=dispatch,run_id=run_id,
                    tool_guard=scan_checker_tool_call if role=="checker" else None,
                    max_tool_calls=None if advisory_runtime else job.get("max_tool_calls",12 if role=="checker" else 24),
                    cancel_path=workspace/"cancel.requested" if role=="planning-peer" else None)
                result["exit_code"]=proc.returncode
                if result.get("status")=="tool_denied":result["tool_guard_denied"]=True
            except KeyboardInterrupt:
                if proc is not None and proc.poll() is None:terminate_tree(proc,result)
                if role!="planning-peer":raise
                result.update(status="cancelled")
            except Exception as exc:
                if proc is not None and proc.poll() is None:terminate_tree(proc,result)
                result.update(status="failed",error=str(exc))
    finally:
        if slot is not None:slot.release()
    result["finished"]=now()
    parsed_sid,parsed_final,cli_error=_parse_attempt_events(execution/"events.jsonl",adapter)
    if parsed_sid:result["session_id"]=parsed_sid
    elif job.get("session_id") and result.get("status")=="completed" and not cli_error:
        result["session_id"]=job["session_id"]
    if parsed_final:result["final"]=parsed_final
    if cli_error:
        if result.get("status")=="completed":
            result["status"]="failed"
        if not result.get("error"):
            result["error"]=cli_error
    # C11: keep the result shape identical across adapters even when an adapter
    # emits no session/final line (for example an immediate adapter failure).
    result.setdefault("session_id",None)
    result.setdefault("final","")
    write(execution/"result.json",result)
    progress(root,name,"finished",role=role,status=result["status"],exit_code=result.get("exit_code"),execution=str(execution))
    if result["status"]=="budget_paused":
        error=BudgetPaused("Running session stopped after reaching the reported dispatch budget.")
        error.execution=str(execution)
        raise error
    return result

def plan_challenge(root, brief_path, peer, *, wait=False, timeout_seconds=None):
    """Start one advisory counterpart turn without creating a task or approval."""
    if not state_path(root).is_file():
        raise ValueError("initialize the project before recording a planning exchange")
    provider,model,effort=PLANNING_PEERS[peer]
    validate_route(provider,model,"planning-peer",root)
    if timeout_seconds is not None and not 0<timeout_seconds<float("inf"):
        raise ValueError("planning timeout must be a positive finite number of seconds")
    brief=read(brief_path)
    if not isinstance(brief,dict) or any(
        not isinstance(brief.get(field),str) or not brief[field].strip()
        for field in ("decision","incumbent")
    ):
        raise ValueError("planning brief requires nonempty decision and incumbent strings")
    fields=("constraints","evidence","alternatives")
    for field in fields:
        value=brief.get(field,[] if field=="alternatives" else None)
        if not isinstance(value,list) or any(not isinstance(item,str) or not item.strip() for item in value):
            raise ValueError(f"planning brief {field} must be an array of nonempty strings")
    brief={field:brief[field] for field in ("decision","incumbent",*fields) if field in brief}
    workspace=pathlib.Path("main")/"planning"/(now().replace(":","")+"-"+uuid.uuid4().hex[:8])
    folder=root/workspace
    folder.mkdir(parents=True)
    write(folder/"brief.json",brief)
    path=folder/"challenge.json"
    record={"planning_id":folder.name,"status":"starting","started":now(),"peer":peer,
            "provider":provider,"model":model,"reasoning_effort":effort,
            "timeout_seconds":timeout_seconds,"incumbent_status":"unverified","alternative_status":"unverified"}
    with file_lock(folder/"planning.lock"):
        write(path,record)
        cmdline=[sys.executable,"-B",str(pathlib.Path(__file__).resolve()),"plan-child",str(root),folder.name]
        try:
            pid=os.getpid() if wait else launch_background_process(root,folder,cmdline).pid
        except OSError as exc:
            write(path,{**record,"status":"failed","finished":now(),"error":str(exc)})
            raise
        record.update(pid=pid,created_time=process_creation_time(pid))
        write(path,record)
    exit_code=planning_child(root,folder.name) if wait else 0
    print(json.dumps(planning_status(root,folder.name),ensure_ascii=False,indent=2))
    return exit_code


def _planning_record(root, planning_id):
    if not _valid_task_id(planning_id):
        raise ValueError("invalid planning id")
    path=root/"main"/"planning"/planning_id/"challenge.json"
    if not path.is_file():
        raise ValueError(f"unknown planning exchange {planning_id}")
    return path


def planning_status(root, planning_id, *, cancel=False):
    path=_planning_record(root,planning_id)
    cancel_path=path.with_name("cancel.requested")
    with file_lock(path.with_name("planning.lock")):
        status=_dispatch_liveness(read(path))
        if cancel and status["status"] in ("starting","running") and status.get("observed_status")!="interrupted":
            cancel_path.touch()
        return {**status,"record":str(path),"cancel_requested":cancel_path.is_file()}


def planning_child(root, planning_id):
    path=_planning_record(root,planning_id)
    folder=path.parent
    cancel_path=folder/"cancel.requested"
    with file_lock(folder/"planning.lock"):
        record=read(path)
        if record["status"]!="starting" or record["pid"]!=os.getpid():
            raise ValueError("planning worker does not own this exchange")
        write(path,{**record,"status":"running"})
    result={"status":"cancelled"}
    if not cancel_path.is_file():
        try:
            brief=read(folder/"brief.json")
            result=run_one(root,{"task":json.dumps(brief,ensure_ascii=False,indent=2),
                "provider":record["provider"],"model":record["model"],"permissions":"readonly",
                "timeout_seconds":record["timeout_seconds"],"max_tool_calls":0,"retry_attempts":0},
                str(folder.relative_to(root)),role="planning-peer")
        except KeyboardInterrupt:
            result={"status":"cancelled"}
        except Exception as exc:
            result={"status":"failed","error":str(exc)}
    with file_lock(folder/"planning.lock"):
        status=result["status"]
        if status=="completed" and cancel_path.is_file():
            status="cancelled"
        answer=result.get("final","")
        if status=="completed" and (not isinstance(answer,str) or not answer.strip()):
            result["error"]="planning peer returned an empty answer"
            status="failed"
        record.update(status=status,finished=now(),execution=result.get("execution"),
                      challenge=answer if status=="completed" else "")
        if result.get("error"):record["error"]=result["error"]
        write(path,record)
    return 0 if status=="completed" else 1

RETRYABLE_ERROR_KEYWORDS=("connectionerror","connection error","connection reset","connection refused",
    "econnreset","econnrefused","etimedout","timeout","timed out","rate limit","ratelimit",
    "too many requests","429","502","503","504","service unavailable","temporarily unavailable","network error")

def _attempt_diagnostics(result):
    execution=pathlib.Path(result["execution"])
    stderr=execution/"stderr.log"
    message=stderr.read_text(encoding="utf-8",errors="replace") if stderr.exists() else ""
    tool_started=bool((result.get("tool_calls") or 0) > 0)
    events_path=execution/"events.jsonl"
    if events_path.exists():
        for line in events_path.read_text(encoding="utf-8",errors="replace").splitlines():
            try:
                parsed=json.loads(line)
                if not isinstance(parsed,dict):continue
                kind=parsed.get("type")
                if kind in ("tool_call","tool_result","tool_use"):tool_started=True
                elif kind in ("item.started","item.updated","item.completed") and (parsed.get("item") or {}).get("type") in ("command_execution","mcp_tool_call","collab_tool_call","file_change","web_search"):
                    tool_started=True
                elif str(parsed.get("event") or "").lower()=="step_update" and (
                    str((parsed.get("step_update") or {}).get("step_type") or "").lower()=="tool"
                    or bool((parsed.get("step_update") or {}).get("tool_name"))
                ):
                    tool_started=True
                elif kind=="assistant" and isinstance(parsed.get("message"),dict):
                    if any(isinstance(p,dict) and p.get("type")=="tool_use" for p in (parsed["message"].get("content") or [])):
                        tool_started=True
            except ValueError:pass
    return message,tool_started

_ADMS_NON_SESSION_RE=re.compile(
    r"\b429\b|rate[\s_-]?limit|too many requests|quota|resource_exhausted|"
    r"unauthorized|\b401\b|\b403\b|forbidden|api[\s_-]?key|authentication|"
    r"timed?\s*out|econnrefused|econnreset|enotfound|etimedout|network error|"
    r"service unavailable|\b502\b|\b503\b|\b504\b|限流",re.I)
_ADMS_SESSION_NOUN_RE=re.compile(r"\b(session|thread|conversation|rollout)\b",re.I)
_ADMS_SESSION_BROKEN_RE=re.compile(
    r"(not found|does not exist|doesn't exist|no such|unknown|missing|invalid|corrupt|expired|"
    r"deleted|gone|cannot resume|failed to resume|unable to resume|could not load|"
    r"already owned|active write handle|locked|unusable|no conversation found)",re.I)

def is_session_unusable_error(result, message):
    """Strictly detect broken/missing CLI sessions without firing on 429/timeout/auth."""
    if result.get("status")!="failed":return False
    blob=" ".join((str(message or ""),str(result.get("error","")),str(result.get("final",""))))
    if not blob.strip() or _ADMS_NON_SESSION_RE.search(blob):return False
    return bool(_ADMS_SESSION_NOUN_RE.search(blob) and _ADMS_SESSION_BROKEN_RE.search(blob))

def is_retryable_error(result, message):
    """A11: classify transient network-style failures from stderr/result text."""
    if result.get("status")!="failed":return False
    text=" ".join((message,str(result.get("error","")),str(result.get("final","")))).lower()
    return any(keyword in text for keyword in RETRYABLE_ERROR_KEYWORDS)

def queue_revision(root, job, name, result):
    """A7 queue delivery: persist the revision request instead of failing the worker."""
    inbox=root/"main"/"inbox.jsonl";inbox.parent.mkdir(parents=True,exist_ok=True)
    entry={"time":now(),"workspace":name,"session_id":job.get("session_id"),"execution":result.get("execution"),
           "delivery":"queue","status":"queued","task":job.get("task","")}
    with inbox.open("a",encoding="utf-8") as f:f.write(json.dumps(entry,ensure_ascii=False)+"\n")
    event(root,"revision_queued",workspace=name,session_id=entry["session_id"],execution=entry["execution"],inbox=str(inbox))
    return entry

def run_one(root, job, name, role="subagent"):
    attempts=[]
    try:max_network_retries=int(job.get("retry_attempts",2))
    except (TypeError,ValueError):max_network_retries=2
    max_network_retries=max(0,min(5,max_network_retries))
    network_retries=0
    lock_retries=0
    session_recovered=False
    while True:
        attempt_job=dict(job);attempt_job["_attempt"]=len(attempts)+1
        result=_run_one_attempt(root,attempt_job,name,role)
        attempts.append(result["execution"])
        message,tool_started=_attempt_diagnostics(result)
        locked=(job.get("session_id") and result.get("status")=="failed" and
                not tool_started and "already owned by an active write handle" in message)
        if locked:
            if str(job.get("delivery","steer")).lower()=="queue":
                entry=queue_revision(root,job,name,result)
                result.update(status="queued",delivery="queue",inbox=str(root/"main"/"inbox.jsonl"),queued=entry)
                write(pathlib.Path(result["execution"])/"result.json",result)
                break
            if lock_retries>=3:
                # A7 lock exhausted: fork a fresh session and continue the revision there.
                parent=job.get("session_id") or result.get("session_id")
                forked_at=now()
                followup=dict(job);followup.pop("session_id",None)
                followup.update(parent_session_id=parent,forked_at=forked_at,delivery="steer",session_forked=True)
                progress(root,name,"session_forked",parent_session_id=parent,forked_at=forked_at,previous=result["execution"])
                result=_run_one_attempt(root,followup,name,role)
                attempts.append(result["execution"])
                result.update(parent_session_id=parent,forked_at=forked_at,session_forked=True)
                write(pathlib.Path(result["execution"])/"result.json",result)
                break
            lock_retries+=1
            progress(root,name,"session_busy_retry",attempt=lock_retries,previous=result["execution"])
            time.sleep(2**(lock_retries-1))
            continue
        if (job.get("session_id") and result.get("status")=="failed" and not tool_started
                and not session_recovered and is_session_unusable_error(result,message)):
            session_recovered=True
            parent=job.get("session_id") or result.get("session_id")
            forked_at=now()
            followup=dict(job);followup.pop("session_id",None)
            followup.update(parent_session_id=parent,forked_at=forked_at,session_forked=True,_attempt=len(attempts)+1)
            progress(root,name,"session_recovered",parent_session_id=parent,forked_at=forked_at,previous=result["execution"])
            result=_run_one_attempt(root,followup,name,role)
            attempts.append(result["execution"])
            result.update(parent_session_id=parent,forked_at=forked_at,session_forked=True,session_recovered=True)
            write(pathlib.Path(result["execution"])/"result.json",result)
            job=dict(followup)
            message,tool_started=_attempt_diagnostics(result)
            if is_retryable_error(result,message):
                if tool_started:
                    result["skipped_retry_after_tool_activity"]=True
                    note="工具调用已启动，按严格保守策略禁止自动重跑，请人工检查工作区产物后决定是否重试。"
                    result["error"]=(str(result.get("error") or "").rstrip()+("\n" if result.get("error") else "")+note)
                    write(pathlib.Path(result["execution"])/"result.json",result)
                    progress(root,name,"retry_blocked_after_tool_activity",previous=result["execution"])
                    break
                if network_retries<max_network_retries:
                    network_retries+=1
                    result.update(retryable_error=True,retry_attempts_used=network_retries)
                    write(pathlib.Path(result["execution"])/"result.json",result)
                    progress(root,name,"retryable_error_retry",attempt=network_retries,max_retries=max_network_retries,
                             previous=result["execution"])
                    time.sleep(2**(network_retries-1))
                    continue
            break
        if is_retryable_error(result,message):
            if tool_started:
                result["skipped_retry_after_tool_activity"]=True
                note="工具调用已启动，按严格保守策略禁止自动重跑，请人工检查工作区产物后决定是否重试。"
                result["error"]=(str(result.get("error") or "").rstrip()+("\n" if result.get("error") else "")+note)
                write(pathlib.Path(result["execution"])/"result.json",result)
                progress(root,name,"retry_blocked_after_tool_activity",previous=result["execution"])
                break
            if network_retries<max_network_retries:
                network_retries+=1
                result.update(retryable_error=True,retry_attempts_used=network_retries)
                write(pathlib.Path(result["execution"])/"result.json",result)
                progress(root,name,"retryable_error_retry",attempt=network_retries,max_retries=max_network_retries,
                         previous=result["execution"])
                time.sleep(2**(network_retries-1))
                continue
        break
    if network_retries:
        result["retry_attempts_used"]=network_retries
        result["retried_after_retryable_error"]=True
    if len(attempts)>1:
        result["session_lock_attempts"]=attempts
        write(pathlib.Path(result["execution"])/"result.json",result)
    return result

def extract_json_object(text):
    """A6: return the first balanced JSON object, tolerating fences and leading prose."""
    if not isinstance(text,str):return None
    start=text.find("{")
    while start!=-1:
        depth=0;in_string=False;escaped=False;end=None
        for index in range(start,len(text)):
            char=text[index]
            if in_string:
                if escaped:escaped=False
                elif char=="\\":escaped=True
                elif char=='"':in_string=False
            elif char=='"':in_string=True
            elif char=="{":depth+=1
            elif char=="}":
                depth-=1
                if depth==0:end=index;break
        if end is not None:
            try:
                parsed=json.loads(text[start:end+1])
                if isinstance(parsed,dict):return parsed
            except (ValueError,TypeError):pass
        start=text.find("{",start+1)
    return None

def parse_checker_verdict(review):
    verdict=extract_json_object(review.get("final",""))
    if not isinstance(verdict,dict):raise ValueError("no balanced JSON object in checker final text")
    if not isinstance(verdict.get("approved"),bool):raise ValueError("missing boolean approved")
    if not verdict["approved"] and not str(verdict.get("guidance","")).strip():
        raise ValueError("rejection lacks actionable guidance")
    if review.get("status")!="completed":raise ValueError("checker failed")
    return verdict

CHECKER_FORMAT_REMINDER=("Format reminder: your previous final answer could not be parsed as the required verdict. "
    "Return exactly one JSON object with keys approved (boolean), reason (string), evidence (array of strings), "
    "issues (array of strings), guidance (string; required when rejecting). Do not wrap it in prose or a code fence.")

# A14: the authoritative review rules live in main/REVIEW.md.  The scheduler
# records their hash on first use and refuses to run a checker after the file
# changes, so a checker cannot silently rewrite the rules it is judged by.
REVIEW_BASELINE_RELATIVE="main/REVIEW.md"
REVIEW_BASELINE_RECORD_RELATIVE="main/review-baseline.json"
REVIEW_RULE_ID_PATTERN=re.compile(r"(?m)^\s*(?:[-*+]\s+)?(?:\*\*)?([A-Za-z][A-Za-z0-9_]*-[A-Za-z0-9]*\d+)(?:\*\*)?\b")

def review_rule_ids(text):
    """A14: stable rule ids parsed from the baseline (e.g. R-001)."""
    ids=[]
    for match in REVIEW_RULE_ID_PATTERN.finditer(text):
        rule_id=match.group(1)
        if rule_id not in ids:ids.append(rule_id)
    return ids

# C1: finding fingerprint + diff-only convergence protocol.  A fingerprint is
# file:line plus the stable A14 REVIEW.md rule id; findings without a rule id
# fall back to a hash of their normalised text.  Pre-existing/upstream findings
# are recorded but never counted as this worker's failure.
FINDING_FILE_LINE_PATTERN=re.compile(r'((?:[A-Za-z]:)?[A-Za-z0-9_.\-/\\]+\.[A-Za-z0-9]{1,16}):(\d+)')
FINDING_RULE_PATTERN=re.compile(r'\b([A-Za-z][A-Za-z0-9_]*-[A-Za-z0-9]*\d+)\b')
PRE_EXISTING_TAG_PATTERN=re.compile(r'^\s*(?:[\[(]\s*)?(?:pre[\s_-]?existing|preexisting)(?:\s*[\])])?\s*[:：\-]?\s*',re.I)
FINDINGS_STATE_FILENAME="findings-state.json"
_FINDINGS_STATE_LOCK=threading.Lock()

# C3: verification stamps and risk levels.  A task may only enter the final
# delivery list once it carries a check-level stamp (checks/checker/final).
VERIFICATION_STAMPS=("none","checks","checker","final")
CHECK_LEVEL_STAMPS=("checks","checker","final")
RISK_LEVELS=("low","mid","high")
# C9: cheap_checks_first is the mandatory review order: deterministic local
# checks always run before any model checker session (recorded per result).
CHEAP_CHECKS_FIRST=True


def _finding_text(item):
    if isinstance(item,str):return item
    if isinstance(item,dict):
        for key in ("text","message","issue","reason","detail","finding","description"):
            value=item.get(key)
            if isinstance(value,str) and value.strip():return value
        try:return json.dumps(item,ensure_ascii=False,sort_keys=True)
        except (TypeError,ValueError):return str(item)
    return str(item)


def _finding_rule_id(item,rule_ids=None):
    # tri-state: None = unconstrained (legacy); [] = no REVIEW.md baseline, so
    # no rule id may be recognised; non-empty = A14 baseline whitelist.
    allowed=None if rule_ids is None else {str(value) for value in rule_ids}
    def acceptable(candidate):
        if not candidate:return None
        if allowed is not None and candidate not in allowed:return None
        return candidate
    if isinstance(item,dict):
        for key in ("rule_id","ruleId","rule","id"):
            value=item.get(key)
            if isinstance(value,str) and value.strip():
                match=FINDING_RULE_PATTERN.search(value)
                accepted=acceptable(match.group(1) if match else value.strip())
                if accepted:return accepted
    for match in FINDING_RULE_PATTERN.finditer(_finding_text(item)):
        accepted=acceptable(match.group(1))
        if accepted:return accepted
    return None


def _finding_locations(item):
    text=_finding_text(item)
    locations=[]
    if isinstance(item,dict):
        file_value=None
        for key in ("file","path","filepath","filename","location"):
            value=item.get(key)
            if isinstance(value,str) and value.strip():file_value=value.strip();break
        line_value=item.get("line")
        if not isinstance(line_value,(int,str)):line_value=None
        if file_value:
            line_match=FINDING_FILE_LINE_PATTERN.search(file_value)
            if line_match:
                file_value=line_match.group(1)
                line_value=line_value or line_match.group(2)
            locations.append(f"{file_value}:{line_value}" if line_value not in (None,"") else file_value)
    for match in FINDING_FILE_LINE_PATTERN.finditer(text):
        location=f"{match.group(1)}:{match.group(2)}"
        if location not in locations:locations.append(location)
    return locations


def _finding_pre_existing(item):
    if isinstance(item,dict):
        for key in ("pre_existing","preexisting","pre-existing","existing","upstream"):
            value=item.get(key)
            if value is True:return True
            if isinstance(value,str) and value.strip().lower() in ("true","yes","1","pre-existing","preexisting"):
                return True
    return bool(PRE_EXISTING_TAG_PATTERN.match(_finding_text(item)))


def _finding_record(item,rule_ids=None):
    text=_finding_text(item).strip()
    rule_id=_finding_rule_id(item,rule_ids)
    locations=_finding_locations(item)
    pre_existing=_finding_pre_existing(item)
    if rule_id:
        primary_location=locations[0] if locations else ""
        fingerprint=f"{primary_location}|{rule_id}"
        group=f"rule:{rule_id}"
    else:
        normalized=re.sub(r"\s+"," ",text).strip().lower()
        fingerprint="text:"+_text_sha256(normalized)
        # C1: same-class grouping with no rule id ignores the file:line so the
        # same finding text at several locations still forms one group.
        class_text=FINDING_FILE_LINE_PATTERN.sub("<location>",normalized)
        group="textclass:"+_text_sha256(re.sub(r"\s+"," ",class_text).strip())
    return {"fingerprint":fingerprint,"group":group,"rule_id":rule_id,"locations":locations,
            "text":text,"pre_existing":pre_existing}


def finding_fingerprint(item,rule_ids=None):
    """C1: canonical finding fingerprint (file:line + rule id, else text hash)."""
    return _finding_record(item,rule_ids)["fingerprint"]


def collect_findings(verdict,rule_ids=None):
    """C1: normalise a checker/local verdict into de-duplicated finding records.

    ``rule_ids`` (the A14 REVIEW.md baseline ids when available) constrains what
    counts as a rule citation, so ordinary tokens such as UTF-8 are not treated
    as review rules.
    """
    verdict=verdict if isinstance(verdict,dict) else {}
    raw=[]
    for key in ("findings","issues"):
        value=verdict.get(key)
        if isinstance(value,list):raw.extend(value)
    records=[];by_fingerprint={}
    for item in raw:
        record=_finding_record(item,rule_ids)
        if not record["text"] and not record["rule_id"]:continue
        existing=by_fingerprint.get(record["fingerprint"])
        if existing:
            for location in record["locations"]:
                if location not in existing["locations"]:existing["locations"].append(location)
            existing["pre_existing"]=existing["pre_existing"] and record["pre_existing"]
            continue
        by_fingerprint[record["fingerprint"]]=record;records.append(record)
    # An explicit verdict-level "pre_existing" array marks matching findings.
    markers=verdict.get("pre_existing")
    if isinstance(markers,list):
        marked={finding_fingerprint(marker,rule_ids) for marker in markers}
        for record in records:
            if record["fingerprint"] in marked:record["pre_existing"]=True
    return records


def findings_groups(records):
    """C1: group equivalent findings so every location is fixed in one pass."""
    groups={}
    for record in records:
        group=groups.setdefault(record["group"],{"group":record["group"],"rule_id":record["rule_id"],
            "pre_existing":True,"locations":[],"texts":[],"fingerprints":[]})
        group["pre_existing"]=group["pre_existing"] and record["pre_existing"]
        for location in record["locations"]:
            if location not in group["locations"]:group["locations"].append(location)
        if record["text"] and record["text"] not in group["texts"]:group["texts"].append(record["text"])
        if record["fingerprint"] not in group["fingerprints"]:group["fingerprints"].append(record["fingerprint"])
    return list(groups.values())


def effective_approval(verdict):
    """C1: pre-existing findings do not count as failure (approve if all are upstream)."""
    if not isinstance(verdict,dict):return False
    if verdict.get("approved") is True:return True
    records=collect_findings(verdict)
    return bool(records) and all(record["pre_existing"] for record in records)


def format_findings_feedback(groups,title="New findings"):
    if not groups:return ""
    lines=[title+":"]
    for group in groups:
        text=(group["texts"][0] if group["texts"] else "").strip()
        label=("[%s] "%group["rule_id"]) if group.get("rule_id") else ""
        locations=group["locations"]
        if len(locations)>1:
            lines.append(f"- {label}{text} | same issue class at {len(locations)} locations "
                         f"({', '.join(locations)}); fix ALL of them in one pass.")
        elif locations:
            lines.append(f"- {label}{text} | location: {locations[0]}")
        else:
            lines.append(f"- {label}{text}")
    return "\n".join(lines)


def _findings_state_path(root):
    """C1: findings-state.json lives in the run/dispatch directory when present."""
    root=pathlib.Path(root)
    context=_current_run_context()
    dispatch=getattr(context,"dispatch",None) if context is not None else None
    if dispatch:return root/"main"/"dispatches"/str(dispatch)/FINDINGS_STATE_FILENAME
    return root/"main"/FINDINGS_STATE_FILENAME


def _read_findings_state(path):
    try:data=read(path)
    except (OSError,ValueError):data={}
    if not isinstance(data,dict):data={}
    if not isinstance(data.get("tasks"),dict):data["tasks"]={}
    data.setdefault("version",1)
    return data


def record_findings_round(root,task_key,verdict,rule_ids=None):
    """C1: persist the seen fingerprint set and return this round's new findings."""
    records=collect_findings(verdict,rule_ids)
    path=_findings_state_path(root)
    with _FINDINGS_STATE_LOCK:
        data=_read_findings_state(path)
        entry=data["tasks"].get(task_key)
        if not isinstance(entry,dict):
            entry={"first_seen":now(),"rounds":[],"seen":{}}
            data["tasks"][task_key]=entry
        seen=entry.get("seen") if isinstance(entry.get("seen"),dict) else {}
        entry["seen"]=seen
        round_number=len(entry.get("rounds") or [])+1
        new_records=[]
        for record in records:
            if record["fingerprint"] not in seen:new_records.append(record)
            stored=seen.setdefault(record["fingerprint"],{"first_seen":now()})
            stored.update({"last_seen":now(),"round":round_number,"rule_id":record["rule_id"],
                           "group":record["group"],"locations":record["locations"],
                           "text":record["text"][:500],"pre_existing":record["pre_existing"]})
        entry.setdefault("rounds",[]).append({"round":round_number,"ts":now(),
            "approved":bool(verdict.get("approved")),
            "fingerprints":[record["fingerprint"] for record in records],
            "new_fingerprints":[record["fingerprint"] for record in new_records],
            "pre_existing":[record["fingerprint"] for record in records if record["pre_existing"]]})
        entry["updated"]=now();data["updated"]=now()
        try:write(path,data)
        except OSError:path=None
    return {"round":round_number,"new":new_records,"all":records,
            "groups":findings_groups(records),"new_groups":findings_groups(new_records),
            "path":str(path) if path else None}


def _raise_verification_stamp(result,stamp):
    """C3: stamps only ever move forward none -> checks -> checker -> final."""
    if not isinstance(result,dict) or stamp not in VERIFICATION_STAMPS:return None
    current=result.get("verified_by")
    if current not in VERIFICATION_STAMPS:current="none"
    if VERIFICATION_STAMPS.index(stamp)>VERIFICATION_STAMPS.index(current):
        result["verified_by"]=stamp
    return result.get("verified_by")


def _command_text(argv):
    if not isinstance(argv,list):return str(argv)
    try:return subprocess.list2cmdline(argv)
    except (TypeError,ValueError):return " ".join(str(item) for item in argv)


def _extend_executed(result,entries):
    if not isinstance(result,dict):return
    executed=result.get("executed")
    if not isinstance(executed,list):
        executed=[];result["executed"]=executed
    for entry in entries or []:
        if isinstance(entry,dict):executed.append(entry)


def _local_executed(local):
    """C3: real deterministic-check executions from a local_output_review record."""
    if not isinstance(local,dict):return []
    verdict=local.get("verdict") if isinstance(local.get("verdict"),dict) else {}
    evidence=verdict.get("evidence") if isinstance(verdict.get("evidence"),dict) else {}
    entries=[]
    for record in evidence.get("checks") or []:
        if not isinstance(record,dict):continue
        if "exit_code" not in record and "error" not in record:continue
        entry={"command":_command_text(record.get("argv")),"exit_code":record.get("exit_code"),
               "ts":record.get("ts") or now(),"cwd":record.get("cwd"),"source":"local_checks"}
        if record.get("error"):entry["error"]=_clip_text(record["error"],400)
        entries.append(entry)
    return entries


def normalize_risk(value):
    """C9: low/mid/high, default mid (legacy jobs unchanged)."""
    if isinstance(value,str) and value.strip().lower() in RISK_LEVELS:return value.strip().lower()
    return "mid"


def _result_review_approved(result):
    if not isinstance(result,dict):return None
    review=result.get("review") if isinstance(result.get("review"),dict) else {}
    effective=review.get("effective_approved")
    if isinstance(effective,bool):return effective
    verdict=review.get("verdict") if isinstance(review.get("verdict"),dict) else {}
    return verdict.get("approved")


def _merge_high_risk_reviews(primary,secondary):
    """C9: both independent checker sessions must approve; findings are unioned."""
    primary=primary if isinstance(primary,dict) else {}
    secondary=secondary if isinstance(secondary,dict) else {}
    primary_verdict=primary.get("verdict") if isinstance(primary.get("verdict"),dict) else {}
    secondary_verdict=secondary.get("verdict") if isinstance(secondary.get("verdict"),dict) else {}
    valid=bool(primary.get("valid")) and bool(secondary.get("valid"))
    approved=valid and effective_approval(primary_verdict) and effective_approval(secondary_verdict)
    issues=[]
    findings=[]
    pre_existing_markers=[]
    for verdict in (primary_verdict,secondary_verdict):
        for issue in verdict.get("issues") or []:
            if issue not in issues:issues.append(issue)
        for finding in verdict.get("findings") or []:
            if finding not in findings:findings.append(finding)
        markers=verdict.get("pre_existing")
        if isinstance(markers,list):
            for marker in markers:
                if marker not in pre_existing_markers:pre_existing_markers.append(marker)
    guidances=[]
    for verdict in (primary_verdict,secondary_verdict):
        text=str(verdict.get("guidance") or "").strip()
        if text and text not in guidances:guidances.append(text)
    reasons=[str(verdict.get("reason") or "").strip() for verdict in (primary_verdict,secondary_verdict)]
    merged=dict(primary_verdict)
    merged.update({"approved":approved,
        "reason":("both independent checker sessions approved" if approved else
                  "high-risk double check: "+"; ".join(reason for reason in reasons if reason)),
        "issues":issues,"findings":findings,"guidance":"\n".join(guidances),
        "risk":"high","checker_sessions":2})
    if pre_existing_markers:merged["pre_existing"]=pre_existing_markers
    merged_review=dict(primary)
    merged_review["verdict"]=merged
    merged_review["valid"]=valid
    merged_review["risk_second_review"]=secondary.get("execution")
    merged_review["risk_reviews"]=[primary.get("execution"),secondary.get("execution")]
    if merged_review.get("execution"):
        try:write(pathlib.Path(merged_review["execution"])/"review.json",merged_review)
        except (OSError,TypeError,ValueError):pass
    return merged_review,secondary

# C10: high-risk final-review quorum.  The existing final-review checker stays
# the decision authority; for artifacts owned by risk=high tasks, 2-3 additional
# independent checker sessions run in parallel as finding-hunters.  They share
# the same evidence summary and the same REVIEW.md baseline (no duplicated full
# final review).  Findings are aggregated with the C1 fingerprint: a finding hit
# by >=2 distinct checkers is quorum-confirmed and blocks approval; a finding
# hit by exactly one checker is recorded as an advisory single-checker opinion.
FINAL_QUORUM_MIN=2
FINAL_QUORUM_MAX=3
DEFAULT_FINAL_QUORUM_CHECKERS=2

def final_quorum_checkers(override=None):
    """C10: number of ADDITIONAL checkers (2 or 3); explicit override wins."""
    if override is not None:
        if isinstance(override,bool) or not isinstance(override,int) or override not in (FINAL_QUORUM_MIN,FINAL_QUORUM_MAX):
            raise ValueError("--quorum-checkers must be 2 or 3")
        return override
    raw=os.environ.get("ADMS_FINAL_QUORUM")
    if raw:
        try:value=int(raw)
        except ValueError:value=DEFAULT_FINAL_QUORUM_CHECKERS
        if value in (FINAL_QUORUM_MIN,FINAL_QUORUM_MAX):return value
    return DEFAULT_FINAL_QUORUM_CHECKERS

def _final_review_high_risk(matched):
    """C10: matched task results that explicitly declare risk=high."""
    high=[]
    for path,data in matched:
        if normalize_risk(data.get("risk"))!="high":continue
        high.append({"result":str(path),"workspace":data.get("workspace"),"risk":"high"})
    return high

def final_review_quorum(root,request,check_id,before,primary,added=None):
    """C10: run additional checkers in parallel and aggregate findings by vote.

    ``added`` is the number of extra sessions (2-3).  The return value is a
    self-contained quorum record with every checker verdict, per-fingerprint
    vote counts, blocking/advisory findings and the filtered feedback text.
    """
    added=final_quorum_checkers(added)
    primary=primary if isinstance(primary,dict) else {}
    primary_verdict=primary.get("verdict") if isinstance(primary.get("verdict"),dict) else {}
    baseline=primary.get("review_baseline") if isinstance(primary.get("review_baseline"),dict) else {}
    rule_ids=baseline.get("rule_ids") if isinstance(baseline.get("rule_ids"),list) else None
    stamp=_text_sha256(request)[:12]
    evidence={"scope":"final_quorum","artifacts":before,
              "review_request_sha256":_text_sha256(request)}
    def extra_request(label):
        return ("QUORUM FINDING PASS ("+label+" of "+str(added)+" additional checkers). "
                "Do not repeat the full final review; use this shared evidence summary and the REVIEW.md baseline. "
                "Inspect the actual final artifacts and hunt for concrete, evidence-backed problems only. "
                "Return exactly one JSON object with keys approved (boolean), reason (string), evidence (array), "
                "issues (array), findings (array), guidance (string). For each finding cite file:line and the "
                "stable REVIEW.md rule id, and list every location of the same issue class. "
                "Shared evidence summary: "+json.dumps(before,ensure_ascii=False))
    def run_extra(index):
        label=f"checker-{index+2}"
        try:
            review=_check_with_metadata(root,extra_request(label),"deepseek-official","deepseek-flash",check_id,
                session_key=f"final-quorum-{stamp}-{index+2}",evidence=evidence,
                assignment="final integrated artifacts: independent quorum finding pass")
            if not isinstance(review,dict):raise TypeError("checker returned a non-object review")
            return label,review
        except Exception as exc:
            # One failed extra checker degrades the quorum, never the final review.
            return label,{"workspace":None,"execution":None,"valid":False,"error":str(exc),
                          "verdict":{"approved":False,"reason":"quorum checker failed: "+str(exc),
                                     "issues":[],"findings":[],"guidance":""}}
    if added:
        with concurrent.futures.ThreadPoolExecutor(max_workers=added) as pool:
            extras=list(pool.map(run_extra,range(added)))
    else:
        extras=[]
    reviews=[("primary",primary)]+extras
    by_fingerprint={}
    checker_rows=[]
    for label,review in reviews:
        review=review if isinstance(review,dict) else {}
        verdict=review.get("verdict") if isinstance(review.get("verdict"),dict) else {}
        valid=bool(review.get("valid")) and isinstance(review.get("verdict"),dict)
        records=collect_findings(verdict,rule_ids) if valid else []
        for record in records:
            row=by_fingerprint.get(record["fingerprint"])
            if row is None:
                row={"fingerprint":record["fingerprint"],"rule_id":record["rule_id"],
                     "text":record["text"],"locations":[],"texts":[],"pre_existing":True,
                     "voters":[]}
                by_fingerprint[record["fingerprint"]]=row
            row["pre_existing"]=row["pre_existing"] and record["pre_existing"]
            for location in record["locations"]:
                if location not in row["locations"]:row["locations"].append(location)
            for value in ([record["text"]] if record["text"] else []):
                if value not in row["texts"]:row["texts"].append(value)
            if label not in row["voters"]:row["voters"].append(label)
        checker_rows.append({"label":label,
            "execution":review.get("execution"),"valid":valid,
            "approved":bool(valid and effective_approval(verdict)),
            "reason":verdict.get("reason"),
            "session_key":(review.get("checker_session") or {}).get("key")
                           if isinstance(review.get("checker_session"),dict) else None,
            "finding_fingerprints":[record["fingerprint"] for record in records],
            "verdict":verdict})
    findings=[]
    for row in by_fingerprint.values():
        row["votes"]=len(row["voters"])
        row["quorum_confirmed"]=bool(row["votes"]>=2 and not row["pre_existing"])
        findings.append(row)
    findings.sort(key=lambda row:(-row["votes"],row["fingerprint"]))
    confirmed=[row for row in findings if row["quorum_confirmed"]]
    single=[row for row in findings if row["votes"]==1 and not row["pre_existing"]]
    pre_existing=[row for row in findings if row["pre_existing"]]
    valid_count=sum(1 for row in checker_rows if row["valid"])
    primary_approved=bool(primary.get("valid") and effective_approval(primary_verdict))
    blocking=bool(confirmed) and valid_count>=2
    if valid_count<FINAL_QUORUM_MIN:status="degraded_insufficient_checkers"
    elif not primary.get("valid"):status="primary_invalid"
    elif blocking:status="blocked_by_quorum"
    elif primary_approved:status="confirmed"
    else:status="primary_rejected"
    def as_group(row):
        return {"group":"quorum:"+row["fingerprint"],"rule_id":row["rule_id"],
                "pre_existing":row["pre_existing"],"locations":row["locations"],
                "texts":row["texts"],"fingerprints":[row["fingerprint"]]}
    parts=[]
    if confirmed:
        parts.append(format_findings_feedback([as_group(row) for row in confirmed],
            "Quorum-confirmed findings (>=2 checkers; blocking)"))
    if single:
        parts.append(format_findings_feedback([as_group(row) for row in single],
            "Single-checker opinions (not confirmed by quorum; advisory)"))
    if pre_existing:
        parts.append("Pre-existing findings ignored (not counted): "+str(len(pre_existing)))
    if valid_count<FINAL_QUORUM_MIN:
        parts.append("Quorum degraded: only "+str(valid_count)+" valid checker(s); "
                     "the primary final-review verdict remains authoritative.")
    quorum={"version":1,"mode":"finding_vote","threshold":2,
            "added_checkers":added,"checkers":checker_rows,
            "findings":findings,
            "vote_counts":{row["fingerprint"]:row["votes"] for row in findings},
            "counts":{"checkers":len(checker_rows),"valid":valid_count,
                      "confirmed":len(confirmed),"single_checker":len(single),
                      "pre_existing":len(pre_existing)},
            "blocking":[row["fingerprint"] for row in confirmed],
            "advisory":[row["fingerprint"] for row in single],
            "feedback":"\n".join(part for part in parts if part),
            "status":status,"primary_approved":primary_approved,
            "approved":bool(primary_approved and not blocking)}
    return quorum


def _gate_mode(root):
    """C3: observe/enforce from ADMS_GATE or main/gate.json (default observe)."""
    candidates=[]
    env_value=os.environ.get("ADMS_GATE")
    if env_value:candidates.append(env_value)
    gate_path=pathlib.Path(root)/"main"/"gate.json"
    if gate_path.is_file():
        try:data=read(gate_path)
        except (OSError,ValueError):data=None
        if isinstance(data,dict):
            for key in ("mode","gate","verification_gate"):
                if key in data:candidates.append(data.get(key));break
        elif isinstance(data,str):candidates.append(data)
    for value in candidates:
        if isinstance(value,str) and value.strip().lower() in ("observe","enforce"):
            return value.strip().lower()
    return "observe"


def verification_gate_report(root,results,jobs=None):
    """C3: which approved tasks carry a check-level stamp and may be delivered."""
    mode=_gate_mode(root)
    entries=[]
    for index,result in enumerate(results):
        result=result if isinstance(result,dict) else {}
        stamp=result.get("verified_by") if result.get("verified_by") in VERIFICATION_STAMPS else "none"
        status=result.get("loop_status","unknown")
        approved=status=="approved"
        check_level=stamp in CHECK_LEVEL_STAMPS
        delivered=approved and (mode!="enforce" or check_level)
        entries.append({"task":index+1,"workspace":result.get("workspace"),"status":status,
                        "verified_by":stamp,"check_level":check_level,"approved":approved,
                        "delivered":delivered,"executed_count":len(result.get("executed") or [])})
    delivered=[item for item in entries if item["delivered"]]
    excluded=[item for item in entries if item["approved"] and not item["delivered"]]
    missing=[item for item in entries if item["approved"] and item["verified_by"] not in ("checker","final")]
    return {"mode":mode,"check_level":"checks","stamps":list(VERIFICATION_STAMPS),
            "delivered":delivered,"excluded":excluded,"missing_checker":missing,
            "observe_missing_checker":len(missing) if mode=="observe" else 0}


def _task_result_records(root):
    root=pathlib.Path(root)
    records=[]
    for pattern in ("subagent-*/runs/*/result.json","subc-*/runs/*/result.json","co-agent-*/runs/*/result.json"):
        try:paths=sorted(root.glob(pattern))
        except OSError:paths=[]
        for path in paths:
            try:data=read(path)
            except (OSError,ValueError):continue
            if isinstance(data,dict):records.append((path,data))
    return records


def _artifact_key(item):
    """Normalize an artifact record's path exactly like the other path helpers."""
    if not isinstance(item,dict) or not isinstance(item.get("path"),str):return None
    try:return os.path.normcase(str(pathlib.Path(item["path"]).resolve(strict=False)))
    except OSError:return os.path.normcase(item["path"])


def _artifact_hash_map(items):
    """C3 provenance index: normalized path -> set of lowercase approved SHA-256.

    Records without a path or without a SHA-256 are dropped, so a legacy/partial
    approved_artifacts entry can never satisfy the final-review hash predicate.
    """
    mapping={}
    for item in items or []:
        key=_artifact_key(item)
        sha=item.get("sha256") if isinstance(item,dict) else None
        if key is None or not isinstance(sha,str) or not sha.strip():continue
        mapping.setdefault(key,set()).add(sha.strip().lower())
    return mapping


def _final_review_task_records(root,before):
    """C3/C13: a task result owns a final artifact only when BOTH the normalized
    path and the approved SHA-256 equal the pre-review snapshot.

    A path-only intersection used to promote historical results whose bytes were
    long replaced; that rewrote their verified_by/artifact_pointers to point at
    the current bytes.  The hash predicate is fail-closed in both directions: a
    result without approved_artifacts hashes never matches, and a result that
    carries a stale hash for ANY final path is not promoted for that review.
    """
    before_hashes=_artifact_hash_map(before)
    if not before_hashes:return []
    matched=[]
    for path,data in _task_result_records(root):
        entries=[]
        for item in data.get("approved_artifacts") or []:
            key=_artifact_key(item)
            if key in before_hashes:entries.append((item,key))
        if not entries:continue
        stale=False
        for item,key in entries:
            sha=item.get("sha256") if isinstance(item,dict) else None
            if not isinstance(sha,str) or sha.strip().lower() not in before_hashes[key]:
                stale=True;break
        if stale:continue
        matched.append((path,data))
    return matched


def _final_review_matched_paths(matched,before):
    """Normalized final paths actually covered by a hash-equal task result."""
    before_hashes=_artifact_hash_map(before)
    covered=set()
    for _path,data in matched:
        approved=_artifact_hash_map((data or {}).get("approved_artifacts"))
        for key,shas in approved.items():
            if key in before_hashes and shas & before_hashes[key]:covered.add(key)
    return covered


def _final_review_promotion_checks(before):
    """C3/C13: re-hash every final artifact immediately before promotion."""
    failures=[]
    for item in before or []:
        if not isinstance(item,dict) or not isinstance(item.get("path"),str):continue
        expected=item.get("sha256") if isinstance(item.get("sha256"),str) else None
        try:actual=_file_sha256(pathlib.Path(item["path"])).lower()
        except OSError as exc:
            failures.append({"stage":"promotion","reason":"artifact_unreadable_before_promotion",
                             "path":item["path"],"expected_sha256":expected,"error":str(exc)});continue
        if not expected or actual!=expected.lower():
            failures.append({"stage":"promotion","reason":"artifact_changed_before_promotion",
                             "path":item["path"],"expected_sha256":expected,"actual_sha256":actual})
    return failures


def _final_review_pointer_drift(pointers,before_hashes):
    """Pointers whose current bytes no longer match the reviewed SHA-256."""
    drifted=[]
    for pointer in pointers or []:
        key=_artifact_key(pointer)
        claimed=pointer.get("sha256") if isinstance(pointer,dict) else None
        claimed=claimed.lower() if isinstance(claimed,str) else None
        try:actual=_file_sha256(pathlib.Path(pointer["path"])).lower()
        except (OSError,KeyError,TypeError):actual=None
        if (not actual or actual!=claimed or
                key not in before_hashes or actual not in before_hashes[key]):
            drifted.append(pointer)
    return drifted


def load_review_baseline(root, record=True):
    """A14: read main/REVIEW.md, compare it with the recorded hash, optionally record it.

    Missing rules are alert-only only when there is no baseline record at all
    (legacy/uninitialised project).  Once a record exists, deleting the rules is
    equivalent to a hash mismatch and is rejected; an existing but malformed
    record (including non-object JSON) is rejected instead of silently
    downgrading to a checker run without rules.
    """
    rules_path=pathlib.Path(root)/REVIEW_BASELINE_RELATIVE
    record_path=pathlib.Path(root)/REVIEW_BASELINE_RECORD_RELATIVE
    saved=None;record_error=None
    record_present=record_path.exists()
    if record_present:
        try:saved=read(record_path)
        except (ValueError,OSError) as exc:record_error=str(exc)
    saved_sha=saved.get("sha256") if isinstance(saved,dict) else None
    invalid_record=bool(record_present and record_error is None and
                        not (isinstance(saved_sha,str) and saved_sha.strip()))
    if not rules_path.is_file():
        baseline={"available":False,"path":str(rules_path),"relative_path":REVIEW_BASELINE_RELATIVE,
                  "sha256":None,"rule_ids":[],"text":"",
                  "mismatch":bool(record_error or invalid_record or saved_sha),
                  "recorded_sha256":saved_sha,"record":str(record_path),"record_present":record_present,
                  "checked":now(),"reason":"record_unreadable" if record_error else ("record_invalid" if invalid_record else "missing"),
                  "record_error":record_error}
        return baseline
    raw=rules_path.read_bytes()
    digest=hashlib.sha256(raw).hexdigest()
    text=raw.decode("utf-8",errors="replace")
    ids=review_rule_ids(text)
    mismatch=bool(record_error or invalid_record or (saved_sha and saved_sha!=digest))
    baseline={"available":True,"path":str(rules_path),"relative_path":REVIEW_BASELINE_RELATIVE,
              "sha256":digest,"rule_ids":ids,"text":text,"mismatch":mismatch,
              "recorded_sha256":saved_sha,"record":str(record_path),"record_present":record_present,
              "checked":now(),"reason":"record_unreadable" if record_error else ("record_invalid" if invalid_record else ("hash_mismatch" if mismatch else "ok")),
              "record_error":record_error}
    if record and not mismatch:
        first_recorded=(saved.get("first_recorded") if isinstance(saved,dict) else None) or now()
        payload={"path":REVIEW_BASELINE_RELATIVE,"sha256":digest,"rule_ids":ids,
                 "rule_count":len(ids),"recorded":now(),"first_recorded":first_recorded,
                 "note":"Authoritative checks/REVIEW.md baseline. A hash change rejects checks until reset intentionally by the central agent."}
        try:write(record_path,payload)
        except OSError:pass
    return baseline

def review_rules_prompt(baseline):
    """A14: checker-prompt block for the rule baseline (stable ids included)."""
    if not baseline.get("available"):return ""
    ids=", ".join(baseline.get("rule_ids") or []) or "(none parsed)"
    text=(baseline.get("text") or "").strip()
    return ("Review rules baseline (authoritative, read-only): "+REVIEW_BASELINE_RELATIVE+
            f" sha256={baseline.get('sha256')}; stable rule ids: {ids}. "
            "Apply these rules exactly. When a finding maps to a rule, cite that stable rule id.\n"
            "----- REVIEW.md baseline -----\n"+text+"\n----- end REVIEW.md baseline -----\n\n")

def review_baseline_rejection(root, check_id, workspace, baseline):
    """A14: reject a check without launching a checker when the baseline moved.

    The rejection record must not create a phantom check-agent-N directory for
    an unregistered region; such a directory would make a later preflight look
    registered (same invariant as preflight_region's rejection path).
    """
    stamp=datetime.datetime.now().strftime("%Y%m%d-%H%M%S")+"-"+uuid.uuid4().hex[:8]
    check_root=root/f"check-agent-{check_id}"
    if check_root.is_dir():
        folder=check_root/"baseline-rejections"/stamp
    else:
        folder=root/"main"/"baseline-rejections"/f"check-agent-{check_id}-{stamp}"
    reason=baseline.get("reason")
    if reason=="record_invalid":
        detail=("review baseline record is malformed: main/review-baseline.json has no usable sha256; "
                "restore the record (or reset it intentionally) before running checks")
    elif reason=="record_unreadable":
        detail=("review baseline record is unreadable: "+str(baseline.get("record_error"))+
                "; restore main/review-baseline.json (or reset it intentionally) before running checks")
    elif not baseline.get("available"):
        if baseline.get("recorded_sha256"):
            detail=("review baseline missing: main/REVIEW.md was deleted after sha256 "+
                    str(baseline.get("recorded_sha256"))+" was recorded")
        else:
            detail="review baseline missing: main/REVIEW.md does not exist and no usable baseline record was found"
    else:
        detail=("REVIEW.md baseline hash mismatch: expected "+str(baseline.get("recorded_sha256"))+
                ", found "+str(baseline.get("sha256"))+" at "+str(baseline.get("path")))
    issues=[detail]
    verdict={"approved":False,"reason":"review rule baseline missing or changed; checker was not started","issues":issues,
             "guidance":"Restore main/REVIEW.md to the recorded baseline. Only the central agent may reset main/review-baseline.json intentionally.",
             "evidence":[{"path":REVIEW_BASELINE_RELATIVE,"expected_sha256":baseline.get("recorded_sha256"),
                          "actual_sha256":baseline.get("sha256"),"rule_ids":baseline.get("rule_ids",[]),
                          "reason":reason}],
             "mode":"review_baseline"}
    review={"workspace":str(root/workspace),"check_id":check_id,"execution":str(folder),"status":"rejected",
            "valid":False,"verdict":verdict,"mode":"review_baseline","finished":now()}
    write(folder/"review.json",review)
    return review

def check(root, task, provider, model, check_id=1, *, preflight=False, session_key=None,
          evidence=None, assignment=None, acceptance=None, hooks=None, kind=None, timeout_seconds=1800):
    workspace=f"check-agent-{check_id}"
    # A14: validate the rule baseline before any checker process is started.
    baseline=load_review_baseline(root,record=True)
    if baseline.get("mismatch"):
        event(root,"review_baseline_mismatch",alert=True,path=str(root/REVIEW_BASELINE_RELATIVE),
              expected_sha256=baseline.get("recorded_sha256"),actual_sha256=baseline.get("sha256"),
              rule_ids=baseline.get("rule_ids",[]))
        return review_baseline_rejection(root,check_id,workspace,baseline)
    if not baseline.get("available") and (root/"main").is_dir():
        # Visible, but not fatal: this only happens before a baseline record
        # exists (legacy/external project).  Deleting the rules after a record
        # is a hash mismatch and was rejected above.
        event(root,"review_baseline_missing",alert=True,path=str(root/REVIEW_BASELINE_RELATIVE),
              note="checker will run without rule injection until the central agent creates main/REVIEW.md")
    region_path=root/workspace/"region.json"
    region=read(region_path).get("region","") if region_path.exists() else ""
    context=f"You are {workspace}, responsible only for this assigned project area: {region or 'the specific assigned tasks'}.\n"
    # B3: reuse one checker session per checker x task.  review_loop supplies a
    # stable job-hash key so revision rounds resume the same checker session.
    key=f"{int(check_id)}:"+("radeon:" if experiment_profile() else "")+(session_key if isinstance(session_key,str) and session_key.strip()
                              else "task-"+_text_sha256(task))
    assignment_text=assignment if isinstance(assignment,str) and assignment.strip() else task
    prompt_meta={"task_sha256":_text_sha256(assignment_text),"task_chars":len(assignment_text),
                 "system_prompt_summary":_role_prompt_summary("checker"),
                 "evidence":evidence if isinstance(evidence,dict) else
                            {"review_request_sha256":_text_sha256(task),"review_request_chars":len(task)},
                 "rules_sha256":baseline.get("sha256"),"session_key":key}
    if isinstance(acceptance,list):prompt_meta["acceptance_sha256"]=_text_sha256(json.dumps(acceptance,ensure_ascii=False))
    evidence_tool=pathlib.Path(__file__).with_name("evidence.py")
    task+=("\n\nFor hashes and compact logs use the read-only evidence helper rather than embedding commands or fixtures in a shell: "
           f'python -B "{evidence_tool}" "{root}" hash FILE [FILE ...]; use tail FILE for a short log. '
           "Use the read tool for source and JSON inspection.")
    job={"task":context+review_rules_prompt(baseline)+task,"provider":provider,"model":model,
         "_prompt_meta":prompt_meta}
    if kind is not None:job["kind"]=normalize_kind(kind)
    stored_session=checker_session_id(root,check_id,key)
    if stored_session and not preflight:job["session_id"]=stored_session
    if preflight:job.update(timeout_seconds=120,stall_seconds=90)
    else:job["timeout_seconds"]=timeout_seconds
    # A14: close the read/inject race: the bytes (and the record) must still
    # match right before launch.  A record that became unreadable also rejects.
    if baseline.get("available"):
        current=load_review_baseline(root,record=False)
        if current.get("mismatch") or current.get("sha256")!=baseline.get("sha256"):
            event(root,"review_baseline_mismatch",alert=True,path=str(root/REVIEW_BASELINE_RELATIVE),
                  expected_sha256=baseline.get("sha256"),actual_sha256=current.get("sha256"),
                  rule_ids=current.get("rule_ids",[]),reason=current.get("reason"),
                  changed_before="prompt_injection")
            return review_baseline_rejection(root,check_id,workspace,
                {**current,"recorded_sha256":baseline.get("sha256")})
    review=run_one(root,job,workspace,"checker")
    session_meta={"task_sha256":prompt_meta["task_sha256"],"last_execution":review.get("execution"),
                  "rules_sha256":baseline.get("sha256")}
    if review.get("tool_guard_denied") or review.get("status")=="tool_denied":
        discard_checker_session(root,check_id,key,stored_session)
        # C4: a deny-list/allow-list hit is a policy rejection, not a parse
        # failure; do not retry the same checker session.
        denial=review.get("tool_denial") if isinstance(review.get("tool_denial"),dict) else {}
        verdict={"approved":False,
                 "reason":"Checker attempted a tool call denied by the C4 policy scanner; the run was terminated.",
                 "issues":[json.dumps(denial,ensure_ascii=False)],
                 "guidance":"Use only the read-only checker tool allow-list and avoid every deny-listed command; "
                            "re-run the check after removing the denied call."}
        review["valid"]=True;review["policy_rejection"]=True
    elif review.get("status") in ("timeout","stalled"):
        verdict={"approved":False,"reason":"Checker stopped before producing a verdict",
                 "issues":[review["status"]],"guidance":""}
        review["valid"]=False
    else:
        record_checker_session(root,check_id,key,review.get("session_id"),session_meta)
        try:
            verdict=parse_checker_verdict(review)
            review["valid"]=True
        except (ValueError,TypeError,IndexError) as exc:
            # A6: one same-session retry with an explicit format reminder before failing the check.
            first_error=str(exc)
            retry_job=dict(job,task=job["task"]+"\n\n"+CHECKER_FORMAT_REMINDER+f" Previous parse error: {first_error}")
            if review.get("session_id"):retry_job["session_id"]=review["session_id"]
            if (root/"main").exists():progress(root,workspace,"checker_parse_retry",reason=first_error,previous=review.get("execution"))
            retry_review=run_one(root,retry_job,workspace,"checker")
            if retry_review.get("tool_guard_denied") or retry_review.get("status")=="tool_denied":
                discard_checker_session(root,check_id,key,review.get("session_id") or stored_session)
            else:
                record_checker_session(root,check_id,key,retry_review.get("session_id"),
                    {**session_meta,"last_execution":retry_review.get("execution")})
            retry_review.update(parse_retry=True,parse_retry_reason=first_error,parse_retry_from=review.get("execution"))
            try:
                verdict=parse_checker_verdict(retry_review)
                retry_review["valid"]=True
            except (ValueError,TypeError,IndexError) as retry_exc:
                verdict={"approved":False,"reason":"Checker did not provide a valid verdict",
                         "issues":[retry_review.get("status","unknown")],"guidance":""}
                retry_review["valid"]=False;retry_review["parse_error"]=str(retry_exc)
            review=retry_review
    review["verdict"]=verdict
    review["review_baseline"]={"path":REVIEW_BASELINE_RELATIVE,"available":baseline.get("available"),
                               "sha256":baseline.get("sha256"),"rule_ids":baseline.get("rule_ids",[]),
                               "record":REVIEW_BASELINE_RECORD_RELATIVE}
    review["checker_session"]={"key":key,"session_id":review.get("session_id"),"reused":bool(stored_session)}
    # B5: review.after runs once the checker verdict exists.  Exit 2 is only a
    # warning here: the hook is recorded, but it never overturns the verdict.
    try:
        review_hook_specs=_coerce_hook_specs(hooks,"job") if hooks is not None else hook_specs(root,"review.after")
        hook_context={"workspace":workspace,"role":"checker","check_id":check_id}
        run_context=_current_run_context()
        if run_context is not None:hook_context.update(run_id=run_context.run_id,dispatch=run_context.dispatch)
        hook_report=run_hooks(root,"review.after",review_hook_specs,hook_context,allow_block=False)
        if hook_report.get("results"):review["hooks"]=hook_report["results"]
    except Exception as exc:
        append_unified_event(root,{"event":"hook","hook":"review.after","status":"warning",
                                   "workspace":workspace,"role":"checker","check_id":check_id,"error":str(exc)})
    review_path=pathlib.Path(review["execution"])/"review.json"
    review_path.parent.mkdir(parents=True,exist_ok=True)
    write(review_path,review)
    return review

def _schema_kind(value):
    if value is None:return "null"
    if isinstance(value,bool):return "boolean"
    if isinstance(value,int):return "integer"
    if isinstance(value,float):return "number"
    if isinstance(value,str):return "string"
    if isinstance(value,list):return "array"
    if isinstance(value,dict):return "object"
    return type(value).__name__

def _schema_type_matches(value,expected):
    if expected=="number":return isinstance(value,(int,float)) and not isinstance(value,bool)
    if expected=="integer":return isinstance(value,int) and not isinstance(value,bool)
    if expected=="boolean":return isinstance(value,bool)
    if expected=="string":return isinstance(value,str)
    if expected=="array":return isinstance(value,list)
    if expected=="object":return isinstance(value,dict)
    if expected=="null":return value is None
    return True

# A5: a job's *work identity* ignores scheduler-assigned routing/timing fields.
# This keeps uniqueItems meaningful for multi-region batches: the same work
# order sent to two checkers (or writing two different outputs) is still a
# duplicate, not two distinct jobs that merely differ by routing metadata.
JOB_UNIQUE_IGNORED_FIELDS=frozenset({"check_id","outputs","provider","model",
                                     "timeout_seconds","stall_seconds","delivery","session_id"})

def _unique_item_key(item):
    job_shaped=isinstance(item,dict) and "task" in item
    value={k:v for k,v in item.items() if k not in JOB_UNIQUE_IGNORED_FIELDS} if job_shaped else item
    try:canonical=json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(",",":"))
    except (TypeError,ValueError):canonical=repr(value)
    return ("job:" if job_shaped else "item:")+canonical

def schema_issues(value,schema,path="$"):
    """A5: a minimal JSON-Schema validator (no third-party dependency)."""
    if schema is True:return []
    if schema is False:return [f"{path}: rejected by a false schema"]
    if not isinstance(schema,dict):return [f"{path}: schema must be an object or boolean"]
    issues=[]
    expected=schema.get("type")
    if expected is not None:
        types=expected if isinstance(expected,list) else [expected]
        if not any(isinstance(item,str) and _schema_type_matches(value,item) for item in types):
            issues.append(f"{path}: expected type {expected}, got {_schema_kind(value)}")
            return issues
    if "const" in schema and value!=schema["const"]:
        issues.append(f"{path}: expected const {schema['const']!r}")
    if "enum" in schema and isinstance(schema["enum"],list) and value not in schema["enum"]:
        issues.append(f"{path}: value {value!r} is not in enum")
    if isinstance(value,dict):
        required=schema.get("required") or []
        if isinstance(required,list):
            for key in required:
                if key not in value:issues.append(f"{path}: missing required property '{key}'")
        properties=schema.get("properties") or {}
        if isinstance(properties,dict):
            for key,item in value.items():
                if key in properties:issues.extend(schema_issues(item,properties[key],f"{path}.{key}"))
        additional=schema.get("additionalProperties",True)
        for key,item in value.items():
            if key in properties:continue
            if additional is False:issues.append(f"{path}: unexpected property '{key}' (additionalProperties false)")
            elif isinstance(additional,dict):issues.extend(schema_issues(item,additional,f"{path}.{key}"))
    elif isinstance(value,list):
        items=schema.get("items")
        if isinstance(items,dict):
            for index,item in enumerate(value):issues.extend(schema_issues(item,items,f"{path}[{index}]"))
        if isinstance(schema.get("minItems"),int) and len(value)<schema["minItems"]:
            issues.append(f"{path}: fewer than minItems {schema['minItems']}")
        if isinstance(schema.get("maxItems"),int) and len(value)>schema["maxItems"]:
            issues.append(f"{path}: more than maxItems {schema['maxItems']}")
        if schema.get("uniqueItems") is True:
            seen=set()
            for index,item in enumerate(value):
                canonical=_unique_item_key(item)
                if canonical in seen:
                    issues.append(f"{path}: duplicate array item at index {index} (uniqueItems is true)")
                else:seen.add(canonical)
    elif isinstance(value,str):
        if isinstance(schema.get("minLength"),int) and len(value)<schema["minLength"]:
            issues.append(f"{path}: shorter than minLength {schema['minLength']}")
        if isinstance(schema.get("maxLength"),int) and len(value)>schema["maxLength"]:
            issues.append(f"{path}: longer than maxLength {schema['maxLength']}")
        if isinstance(schema.get("pattern"),str):
            try:
                if re.search(schema["pattern"],value) is None:issues.append(f"{path}: does not match pattern {schema['pattern']!r}")
            except re.error:issues.append(f"{path}: invalid pattern in schema")
    elif isinstance(value,(int,float)) and not isinstance(value,bool):
        if isinstance(schema.get("minimum"),(int,float)) and value<schema["minimum"]:
            issues.append(f"{path}: below minimum {schema['minimum']}")
        if isinstance(schema.get("maximum"),(int,float)) and value>schema["maximum"]:
            issues.append(f"{path}: above maximum {schema['maximum']}")
    for keyword in ("allOf","anyOf","oneOf"):
        branches=schema.get(keyword)
        if not isinstance(branches,list):continue
        results=[schema_issues(value,branch,path) for branch in branches]
        passed=sum(1 for result in results if not result)
        if keyword=="allOf":
            for result in results:issues.extend(result)
        elif keyword=="anyOf" and passed==0:
            issues.append(f"{path}: matches no anyOf branch")
        elif keyword=="oneOf" and passed!=1:
            issues.append(f"{path}: matches {passed} oneOf branches (expected exactly one)")
    if "not" in schema and not schema_issues(value,schema["not"],path):
        issues.append(f"{path}: matches a forbidden not schema")
    return issues

def load_jobs_schema(root,schema):
    """A5: load a schema object/path; only used when the caller explicitly provides one."""
    if isinstance(schema,(dict,bool)):return schema
    if isinstance(schema,(str,os.PathLike)) and str(schema).strip():
        path=pathlib.Path(schema)
        if not path.is_absolute():path=pathlib.Path(root)/path
        try:return read(path)
        except (OSError,ValueError) as exc:raise ValueError(f"$schema file unreadable: {path}: {exc}")
    raise ValueError("$schema must be a local JSON file path or an object")

def _normalized_output_key(root,item):
    path=pathlib.Path(item)
    if not path.is_absolute():path=pathlib.Path(root)/path
    try:return os.path.normcase(str(path.resolve(strict=False)))
    except OSError:return os.path.normcase(os.path.abspath(str(path)))

def schema_targets_document(schema):
    """A5: object-shaped jobs schemas describe the document; array schemas describe the jobs array."""
    if not isinstance(schema,dict):return False
    if schema.get("type")=="object":return True
    properties=schema.get("properties")
    return isinstance(properties,dict) and "jobs" in properties

def jobs_schema_check(root,schema,jobs,document=None):
    """A5: validate one schema against the whole batch/document, exactly once.

    Array-shaped schemas describe the full ``jobs`` array (every check_id
    region together).  Object-shaped schemas describe the real jobs.json
    document, including ``$schema`` and any other top-level keys.  ``run``
    calls this before dispatching regions and gives the report to every
    preflight_region call, so all regions share one verdict instead of
    validating their own group or a synthetic ``{"jobs": jobs}`` document.
    """
    data=load_jobs_schema(root,schema)
    use_document=schema_targets_document(data) and isinstance(document,dict)
    target=document if use_document else jobs
    target_name="document" if use_document else "jobs_array"
    violations=schema_issues(target,data,"$")
    return {"checked":True,"target":target_name,"schema":data,
            "issues":[f"jobs.json $schema violation: {item}" for item in violations]}

# B1: dependency orchestration.  ``depends_on`` accepts 0-based task indices or
# an output path declared by another task; integer ``stage`` values add coarse
# layer edges (stage N waits for every lower numeric stage).  Jobs without an
# explicit dependency stay in the first batch, preserving legacy behaviour.
def _stage_error(index,value):
    return ValueError(f"task {index} (0-based): stage must be a non-negative integer or a nonempty string, got {value!r}")

def validate_stage(index,value):
    if value is None:return
    if isinstance(value,bool):raise _stage_error(index,value)
    if isinstance(value,int) and value>=0:return
    if isinstance(value,str) and value.strip():return
    raise _stage_error(index,value)

def _dependency_targets(root,jobs,index):
    job=jobs[index]
    raw=job.get("depends_on")
    if raw is None:return []
    values=raw if isinstance(raw,list) else [raw]
    targets=[]
    for value in values:
        if isinstance(value,bool) or isinstance(value,(dict,list)) or not isinstance(value,(int,str)):
            raise ValueError(f"task {index} (0-based): depends_on entries must be integer task indices or output paths")
        if isinstance(value,int):
            if not 0<=value<len(jobs):
                raise ValueError(f"task {index} (0-based): depends_on index {value} is out of range 0..{len(jobs)-1}")
            target=value
        else:
            text=value.strip()
            if not text:
                raise ValueError(f"task {index} (0-based): depends_on output path must be nonempty")
            key=_normalized_output_key(root,text)
            matches=[]
            for other,candidate in enumerate(jobs):
                declared=candidate.get("outputs")
                if not isinstance(declared,list):continue
                for item in declared:
                    if isinstance(item,str) and item.strip() and _normalized_output_key(root,item)==key and other not in matches:
                        matches.append(other)
            if not matches:
                raise ValueError(f"task {index} (0-based): depends_on output path is not declared by any task: {text}")
            if len(matches)>1:
                raise ValueError(f"task {index} (0-based): depends_on output path is ambiguous (declared by tasks {matches}): {text}")
            target=matches[0]
        if target not in targets:targets.append(target)
    return targets

def dependency_edges(root,jobs):
    """Resolve explicit dependencies and numeric-stage ordering."""
    root=pathlib.Path(root)
    edges={};numeric_stages=[]
    for index,job in enumerate(jobs):
        stage=job.get("stage");validate_stage(index,stage)
        edges[index]=set(_dependency_targets(root,jobs,index))
        if isinstance(stage,int) and not isinstance(stage,bool):numeric_stages.append((index,stage))
    for index,stage in numeric_stages:
        for other,other_stage in numeric_stages:
            if other!=index and other_stage<stage:edges[index].add(other)
    return edges


def dependency_batches(root,jobs):
    """Return topological levels for validation and reporting."""
    edges=dependency_edges(root,jobs)
    remaining=set(edges);batches=[]
    while remaining:
        ready=sorted(index for index in remaining if not (edges[index]&remaining))
        if not ready:
            cycle=sorted(remaining)
            raise ValueError("dependency cycle detected among task indices (0-based): "+", ".join(str(x) for x in cycle))
        batches.append(ready);remaining.difference_update(ready)
    return batches

def load_jobs_document(file):
    """B1 helper shared by ``run`` and ``start`` so cycles fail before dispatch."""
    document=read(file)
    jobs=document.get("jobs") if isinstance(document,dict) else document
    if not isinstance(jobs,list) or not jobs:raise ValueError("jobs must be a non-empty JSON array")
    for job in jobs:
        if not isinstance(job,dict):raise ValueError("each job must be an object")
        if type(job.get("check_id",1)) is not int or job.get("check_id",1)<1:raise ValueError("check_id must be a positive integer")
    return document,jobs

# B9: deterministic, local-only lint rules.  Every finding is structured with a
# stable code and an explicit "how to fix" string; the same text becomes the
# human-readable issue and the preflight feedback that is handed back verbatim.
def _lint_entry(code,task,field,message,fix):
    return {"code":code,"task":task,"field":field,"issue":message,"fix":fix}

def _lint_text(entry):
    return f"[{entry['code']}] task {entry['task']}: {entry['issue']}; fix: {entry['fix']}"

def _dependency_lint(root,scope):
    """B9: depends_on index/path errors, stage ordering and cycles, without raising.

    Numeric ``stage`` values add implicit prerequisite edges: a task at stage N
    waits for every task at a lower numeric stage.  Those implicit edges are
    part of the same graph as ``depends_on``, so a low-stage task that depends
    on a high-stage task is a contradiction and must be reported as a lint
    issue (with a fix), never allowed to fall through to a bare ValueError from
    dependency_batches().
    """
    entries=[]
    if not isinstance(scope,list) or not scope or any(not isinstance(job,dict) for job in scope):
        return entries
    explicit={};numeric={}
    for index,job in enumerate(scope):
        try:explicit[index]=set(_dependency_targets(root,scope,index))
        except ValueError as exc:
            message=str(exc)
            if "out of range" in message:
                entries.append(_lint_entry("dependency_index",index+1,"depends_on",message,
                    f"use an existing 0-based task index (0..{len(scope)-1}), or declare the referenced output path on another task"))
            elif "not declared" in message or "ambiguous" in message:
                entries.append(_lint_entry("dependency_target",index+1,"depends_on",message,
                    "add the path to exactly one task's outputs array, or replace it with an in-range 0-based task index"))
            else:
                entries.append(_lint_entry("dependency_shape",index+1,"depends_on",message,
                    "set depends_on to an integer task index, a declared output path, or an array of those"))
        if "stage" not in job:continue
        try:validate_stage(index,job.get("stage"))
        except ValueError as exc:
            entries.append(_lint_entry("stage_invalid",index+1,"stage",str(exc),
                'set "stage" to a non-negative integer or a nonempty string, or remove the field'))
            continue
        stage=job.get("stage")
        if isinstance(stage,int) and not isinstance(stage,bool):numeric[index]=stage
    # A lower numeric stage must never explicitly depend on a higher numeric
    # stage: the implicit ordering edge runs the other way.  Report each
    # contradiction directly so the error names both stages and the exact fix.
    for index,stage in sorted(numeric.items()):
        for target in sorted(explicit.get(index,set())):
            target_stage=numeric.get(target)
            if target_stage is None or target_stage<=stage:continue
            entries.append(_lint_entry("stage_dependency_conflict",index+1,"stage",
                f"numeric stage {stage} conflicts with depends_on task {target+1} at higher numeric stage {target_stage}",
                f"remove depends_on target {target+1} from task {index+1}, or set task {index+1} stage to at least "
                f"{target_stage} (higher stages may depend on lower stages, never the reverse)"))
    # Cycle detection uses the full graph: explicit depends_on plus the implicit
    # numeric-stage edges that dependency_batches() would add.
    edges={index:set(explicit.get(index,set())) for index in range(len(scope))}
    for index,stage in numeric.items():
        for other,other_stage in numeric.items():
            if other!=index and other_stage<stage:edges[index].add(other)
    remaining=set(edges)
    while remaining:
        ready=sorted(index for index in remaining if not (edges[index]&remaining))
        if not ready:
            cycle=sorted(index+1 for index in remaining)
            entries.append(_lint_entry("dependency_cycle",",".join(str(x) for x in cycle),"depends_on",
                "dependency cycle detected among tasks (1-based): "+", ".join(str(x) for x in cycle),
                "remove at least one depends_on edge in the cycle (or align the numeric stage values) so the dependency graph becomes a DAG"))
            break
        remaining.difference_update(ready)
    return entries

def _preflight_feedback(verdict):
    issues=verdict.get("issues") or []
    if not issues:return ""
    parts=["Dispatch preflight rejected this region; the following issues and fix instructions are authoritative."]
    for issue in issues:parts.append(f"- {issue}")
    guidance=verdict.get("guidance")
    if guidance:parts.append("How to fix:\n"+str(guidance))
    return "\n".join(parts)

def preflight_region(root, group, check_id, schema=None, batch=None, document=None, schema_result=None):
    """Fast local checks only; scientific correctness belongs to result review.

    Schema handling is shared across the whole batch: ``schema_result`` is the
    report produced once by :func:`jobs_schema_check` in ``run``.  Direct
    callers may instead pass ``schema``; array-shaped schemas then validate
    ``batch`` (the full jobs array) when available, and object-shaped schemas
    validate the real ``document`` when available.  Only the legacy no-batch
    call falls back to the per-region ``group``.
    """
    root=pathlib.Path(root).resolve()
    issues=[];warnings=[];lint_issues=[]
    registered=(root/f"check-agent-{check_id}").is_dir()
    registration_issue=None
    # Pre-init local lint compatibility: id 1 is the implicit default region
    # until main/multi-state.json exists.  This is the only exemption; it cannot
    # consume a subagent number because run() needs the state file (and the
    # allocation lock) before it assigns subagent-N.  Once initialized (or for
    # any other id), a missing check-agent-N directory is a hard registration error.
    registration_exempt=bool(not registered and check_id==1 and not state_path(root).is_file())
    if registration_exempt:
        warnings.append("check_id 1 registration exemption: main/multi-state.json is absent; "
                        "this is pre-init lint only, so run init/create-check before dispatching")
    if not registered and not registration_exempt:
        registration_issue=f"check_id {check_id} is not registered: missing check-agent-{check_id}/ directory; run create-check first"
    schema_checked=False
    schema_target="jobs_array"
    if schema_result is not None:
        schema_checked=bool(schema_result.get("checked"))
        schema_target=schema_result.get("target","jobs_array")
        issues.extend(schema_result.get("issues") or [])
    elif schema is not None:
        try:schema_data=load_jobs_schema(root,schema)
        except ValueError as exc:issues.append(f"jobs.json $schema error: {exc}");schema_data=None
        if schema_data is not None:
            schema_checked=True
            if document is not None and schema_targets_document(schema_data):
                target=document;schema_target="document"
            elif isinstance(batch,list) and batch:
                target=batch;schema_target="jobs_array"
            elif isinstance(document,dict) and isinstance(document.get("jobs"),list) and document["jobs"]:
                target=document["jobs"];schema_target="jobs_array"
            else:
                target=group;schema_target="jobs_array"
            for item in schema_issues(target,schema_data,"$"):
                issues.append(f"jobs.json $schema violation: {item}")
    scope=batch if isinstance(batch,list) and batch else group
    positions={id(job):index for index,job in enumerate(scope,1)}
    owners={}
    for position,job in enumerate(scope,1):
        declared=job.get("outputs") if isinstance(job,dict) else None
        if not isinstance(declared,list):continue
        for item in declared:
            if isinstance(item,str) and item.strip():
                owners.setdefault(_normalized_output_key(root,item),[]).append(position)
    conflict_keys=[]
    for index,job in enumerate(group,1):
        if not isinstance(job,dict):
            issues.append(f"task {index}: job must be an object");continue
        if not isinstance(job.get("task"),str) or not job["task"].strip():
            issues.append(f"task {index}: task must be a nonempty string")
        job_provider=job.get("provider","deepseek-official")
        job_model=job.get("model","deepseek-flash")
        job_adapter_valid=True
        eff_adapter=None
        if "adapter" in job:
            try:eff_adapter=normalize_sub_adapter(job.get("adapter"))
            except ValueError:job_adapter_valid=False
        else:
            eff_adapter=infer_sub_adapter(job_provider,job_model,None)
        if job_adapter_valid:
            try:validate_route(job_provider,job_model,"subagent",root,adapter=eff_adapter,
                               requested_effort=job.get("reasoning_effort"))
            except (ValueError,KeyError) as exc:issues.append(f"task {index}: {exc}")
        if "workspace" in job and job["workspace"] is not None:
            raw_ws=job.get("workspace")
            if not isinstance(raw_ws,str) or not re.fullmatch(r"subagent-\d+",raw_ws.strip()):
                issues.append(f"task {index}: workspace must match subagent-<N>, got {raw_ws!r}")
        for field in ("inputs","outputs","acceptance"):
            if field in job and (not isinstance(job[field],list) or any(not isinstance(x,str) or not x.strip() for x in job[field])):
                issues.append(f"task {index}: {field} must be a list of nonempty strings")
        # B8: skills is an opt-in approval gate; undeclared skills are never
        # injected.  A declared but missing package is a visible warning.
        if "skills" in job:
            declared_skills=job.get("skills")
            if not isinstance(declared_skills,list) or any(not isinstance(x,str) or not x.strip() for x in declared_skills):
                issues.append(f"task {index}: skills must be a list of nonempty skill names")
            else:
                for skill_name in declared_skills:
                    if skill_summary(root,skill_name) is None:
                        warnings.append(f"task {index}: declared skill not found: {skill_name}; "
                                        f"expected {SKILLS_DIRNAME}/{skill_name}/{SKILL_FILENAME}")
        review_mode=job.get("review_mode","model")
        if review_mode not in ("model","checks_only"):
            issues.append(f"task {index}: review_mode must be model or checks_only")
        elif review_mode=="checks_only" and (job.get("risk")!="low" or not job.get("checks") or not job.get("outputs")):
            issues.append(f"task {index}: checks_only requires risk=low, declared outputs and deterministic checks")
        if "review_passes" in job and (type(job["review_passes"]) is not int or
                                      job["review_passes"] not in (1,2) or
                                      (job["review_passes"]==2 and job.get("risk")!="high")):
            issues.append(f"task {index}: review_passes must be 1, or 2 for risk=high")
        if job.get("max_tool_calls") is not None and (type(job["max_tool_calls"]) is not int or job["max_tool_calls"]<1):
            issues.append(f"task {index}: max_tool_calls must be a positive integer or null")
        for field in ("timeout_seconds","stall_seconds","checker_timeout_seconds"):
            if field not in job or job[field] is None:continue
            value=job[field]
            fix=(f'set "{field}" to an integer number of seconds in range 1..86400 '
                 f'(for example {"1800" if field=="timeout_seconds" else "300"})')
            if isinstance(value,bool) or not isinstance(value,(int,float)):
                entry=_lint_entry("timeout_type",index,field,
                    f"{field} must be a number of seconds, got {type(value).__name__}",fix)
            elif not (0<value<=86400):
                entry=_lint_entry("timeout_range",index,field,
                    f"{field} must be in range 1..86400 seconds, got {value}",fix)
            else:entry=None
            if entry:
                lint_issues.append(entry);issues.append(_lint_text(entry))
        # B1: lightweight field shape checks; the full graph is resolved once
        # by dependency_batches() before any region preflight runs.
        if "depends_on" in job:
            raw=job["depends_on"]
            values=raw if isinstance(raw,list) else [raw]
            if isinstance(raw,bool) or not isinstance(raw,(list,int,str)):
                issues.append(f"task {index}: depends_on must be a task index, an output path, or an array of them")
            else:
                for item in values:
                    if isinstance(item,bool) or not isinstance(item,(int,str)):
                        issues.append(f"task {index}: depends_on entries must be integer task indices or output paths")
                    elif isinstance(item,str) and not item.strip():
                        issues.append(f"task {index}: depends_on output path must be nonempty")
        if "stage" in job:
            try:validate_stage(index,job["stage"])
            except ValueError as exc:issues.append(str(exc))
        # C9: risk is optional (default mid) and must use a known level when set.
        if "risk" in job:
            raw_risk=job.get("risk")
            if not isinstance(raw_risk,str) or raw_risk.strip().lower() not in RISK_LEVELS:
                entry=_lint_entry("risk_invalid",index,"risk",
                    f"risk must be one of low/mid/high, got {raw_risk!r}",
                    'set "risk" to "low", "mid", or "high" (or omit it to use the default mid)')
                lint_issues.append(entry);issues.append(_lint_text(entry))
        # C11: adapter is optional (default dsh) and must name a built-in adapter.
        if "adapter" in job:
            try:normalize_sub_adapter(job.get("adapter"))
            except ValueError as exc:
                entry=_lint_entry("adapter_invalid",index,"adapter",str(exc),
                    'set "adapter" to "dsh" (default, DeepSeek Flash), "antigravity" (Gemini Hydrogen via agy CLI), '
                    '"codex" (Codex Sol via codex CLI), or "mock" (deterministic test adapter), or remove the field')
                lint_issues.append(entry);issues.append(_lint_text(entry))
        # C5: kind selects a built-in executor/checker template; callback is an
        # optional argv executed on settle/final with B5 exit-code semantics.
        if "kind" in job:
            raw_kind=job.get("kind")
            if not isinstance(raw_kind,str) or raw_kind.strip().lower() not in TASK_KINDS:
                entry=_lint_entry("kind_invalid",index,"kind",
                    f"kind must be one of code/research/doc, got {raw_kind!r}",
                    'set "kind" to "code", "research", or "doc" (or omit it to use the default research)')
                lint_issues.append(entry);issues.append(_lint_text(entry))
        if "callback" in job:
            callback=job.get("callback")
            if callback is not None and not _coerce_hook_specs(callback,"job.callback"):
                entry=_lint_entry("callback_invalid",index,"callback",
                    "callback must be a nonempty argv string array or {\"argv\": [...]} object",
                    'set "callback" to ["python", "path/to/callback.py"] or {"argv": [...], "timeout_seconds": 60}, or remove it')
                lint_issues.append(entry);issues.append(_lint_text(entry))
        if "id" in job:
            raw_id=job.get("id")
            if not _valid_task_id(raw_id):
                entry=_lint_entry("task_id_invalid",index,"id",
                    f"task id must match {TASK_ID_PATTERN.pattern}, got {raw_id!r}",
                    'use 1-128 characters from A-Z, a-z, 0-9, ".", "_" or "-", starting with a letter or digit')
                lint_issues.append(entry);issues.append(_lint_text(entry))
        # C4: permissions is optional (default full); when declared it must use
        # a known tier, and the workspace tier may only declare outputs under
        # the task's own subagent-N/ tree.
        if "permissions" in job:
            raw_permission=job.get("permissions")
            if not isinstance(raw_permission,str) or raw_permission.strip().lower() not in PERMISSION_LEVELS:
                entry=_lint_entry("permission_invalid",index,"permissions",
                    f"permissions must be one of readonly/workspace/full, got {raw_permission!r}",
                    'set "permissions" to "readonly", "workspace", or "full" (or omit it to keep the legacy full default)')
                lint_issues.append(entry);issues.append(_lint_text(entry))
            elif raw_permission.strip().lower()=="workspace":
                for violation in permission_workspace_violations(root,job):
                    entry=_lint_entry("permission_workspace_outputs",index,"outputs",violation,
                        "declare every output under the task's own subagent-N/ workspace (for example subagent-1/report.md), "
                        "or omit permissions/use full for reports/ outputs")
                    lint_issues.append(entry);issues.append(_lint_text(entry))
        for field in ("max_concurrency","max_total_tokens"):
            if field not in job or job[field] is None:continue
            value=job[field]
            if isinstance(value,bool) or not isinstance(value,int) or value<1:
                issues.append(f"task {index}: {field} must be a positive integer")
        checks=job.get("checks")
        if checks is not None:
            if not isinstance(checks,list):
                issues.append(f"task {index}: checks must be a list")
            else:
                for check_index,spec in enumerate(checks,1):
                    prefix=f"task {index}: checks[{check_index}]"
                    if not isinstance(spec,dict):
                        issues.append(f"{prefix} must be an object");continue
                    argv=spec.get("argv")
                    if not isinstance(argv,list) or not argv or any(not isinstance(arg,str) or not arg for arg in argv):
                        issues.append(f"{prefix} argv must be a nonempty string array")
                    readonly=spec.get("readonly",True)
                    if not isinstance(readonly,bool):
                        issues.append(f"{prefix} readonly must be a boolean")
                    cwd=spec.get("cwd")
                    if cwd is not None and (not isinstance(cwd,str) or not cwd.strip()):
                        issues.append(f"{prefix} cwd must be a nonempty string")
                    if readonly is False:
                        if not isinstance(cwd,str) or not cwd.strip():
                            issues.append(f"{prefix} readonly:false requires an explicit cwd inside a controlled workspace")
                        else:
                            path=pathlib.Path(cwd)
                            if not path.is_absolute():path=root/path
                            try:path=path.resolve()
                            except OSError:pass
                            if not path.is_dir():
                                issues.append(f"{prefix} cwd is not a directory: {cwd}")
                            elif not _controlled_check_cwd(root,path):
                                issues.append(f"{prefix} readonly:false cwd must be inside check-agent-*/subagent-*/subc-*/co-agent-*")
                    if "timeout_seconds" in spec:
                        value=spec["timeout_seconds"]
                        if value is not None and (isinstance(value,bool) or not isinstance(value,(int,float)) or not (0<value<=86400)):
                            entry=_lint_entry("timeout_type",index,"checks.timeout_seconds",
                                f"{prefix} timeout_seconds must be a number in range 1..86400",
                                'set "timeout_seconds" in this checks entry to an integer number of seconds in 1..86400')
                            lint_issues.append(entry);issues.append(_lint_text(entry))
        if isinstance(job.get("inputs"),list):
            for item in job["inputs"]:
                if isinstance(item,str) and item.strip():
                    path=pathlib.Path(item)
                    if not path.is_absolute():path=root/path
                    if not path.exists():issues.append(f"task {index}: required input missing: {item}")
        if isinstance(job.get("outputs"),list):
            position=positions.get(id(job),index)
            for item in job["outputs"]:
                if not isinstance(item,str) or not item.strip():continue
                key=_normalized_output_key(root,item)
                others=[other for other in owners.get(key,[]) if other!=position]
                if others:
                    if key not in conflict_keys:conflict_keys.append(key)
                    entry=_lint_entry("output_conflict",index,"outputs",
                        f"outputs conflict: '{item}' is also declared by task {others}",
                        "give every task a unique output path (for example move one deliverable under that task's own subagent workspace)")
                    lint_issues.append(entry);issues.append(_lint_text(entry))
        # B9: acceptance is required for every deliverable job.  The lint issue
        # and its fix text are authoritative and flow verbatim into the rejection
        # feedback.  allow_missing_acceptance is a narrow legacy opt-out: it is
        # honored only when the task has neither outputs nor checks.  A task that
        # declares either one is deliverable/gated and may not bypass the hard
        # acceptance lint.
        acceptance_value=job.get("acceptance")
        allow_missing_acceptance=(job.get("allow_missing_acceptance") is True)
        has_outputs=bool(job.get("outputs"))
        has_checks=bool(job.get("checks"))
        allow_effective=allow_missing_acceptance and not has_outputs and not has_checks
        if "allow_missing_acceptance" in job and not isinstance(job.get("allow_missing_acceptance"),bool):
            issues.append(f"task {index}: allow_missing_acceptance must be a boolean")
        if not acceptance_value:
            fix=('add a nonempty "acceptance": ["<observable criterion>", ...] array that states how completion '
                 'will be verified; allow_missing_acceptance is honored only when the task has neither outputs nor checks')
            if allow_effective:
                warnings.append(f"task {index}: acceptance missing but explicitly allowed by allow_missing_acceptance")
            else:
                detail="acceptance is missing or empty"
                if allow_missing_acceptance:
                    detail+=(" (allow_missing_acceptance is ignored because the task declares outputs or checks)")
                entry=_lint_entry("acceptance_missing",index,"acceptance",detail,fix)
                lint_issues.append(entry);issues.append(_lint_text(entry))
        if not job.get("outputs"):
            warnings.append(f"task {index}: outputs not provided as a structured field; review task text")
    dependency_lint=_dependency_lint(root,scope)
    for entry in dependency_lint:
        if entry not in lint_issues:
            lint_issues.append(entry);issues.append(_lint_text(entry))
    # A5: keep the finding even when another issue is present, but merge it into
    # the first issue so legacy callers that count issues keep their contract.
    if registration_issue:
        if issues:issues[0]=issues[0]+"; "+registration_issue
        else:issues.append(registration_issue)
    stamp=datetime.datetime.now().strftime("%Y%m%d-%H%M%S")+"-"+uuid.uuid4().hex[:8]
    if registered:
        folder=root/f"check-agent-{check_id}"/"preflights"/stamp
    else:
        # Never create check-agent-N while rejecting it: that would make the
        # next identical preflight look registered (and shift create-check ids).
        folder=root/"main"/"preflights"/f"check-agent-{check_id}-{stamp}"
    if lint_issues:
        guidance=("Fix the structural lint issues before dispatch:\n"+
                  "\n".join(f"- [{entry['code']}] task {entry['task']}: {entry['fix']}" for entry in lint_issues))
    elif issues:
        guidance="correct the listed input or field issues"
    else:
        guidance=""
    verdict={"approved":not issues,"reason":"local dispatch checks passed" if not issues else "local dispatch checks failed",
             "issues":issues,"warnings":warnings,"guidance":guidance,"lint_issues":lint_issues,
             "evidence":{"check_id":check_id,"registered":registered,"registration_exempt":registration_exempt,
                         "schema_checked":schema_checked,"schema_target":schema_target,
                         "output_conflicts":conflict_keys,"batch_size":len(scope),
                         "lint_issue_count":len(lint_issues)},
             "mode":"local_structural"}
    review={"execution":str(folder),"valid":True,"verdict":verdict}
    review["feedback"]=_preflight_feedback(verdict)
    write(folder/"review.json",review)
    return review

def artifact_snapshot(root, paths):
    items=[]
    for item in paths:
        path=pathlib.Path(item)
        if not path.is_absolute():path=root/path
        path=path.resolve()
        if not path.is_file():items.append({"path":str(path),"error":"missing_or_not_file"});continue
        digest=hashlib.sha256()
        with path.open("rb") as f:
            for chunk in iter(lambda:f.read(1024*1024),b""):digest.update(chunk)
        items.append({"path":str(path),"size":path.stat().st_size,"sha256":digest.hexdigest()})
    return items

# A4: read-only checks are audited with a project-root snapshot.  Only the
# scheduler's root-level role/state directories are out of scope; a nested
# path such as src/main or src/runs is normal project content and is audited.
SNAPSHOT_EXCLUDED_DIR_PATTERNS=("main","subagent-*","subc-*","co-agent-*","check-agent-*","runs")
SNAPSHOT_CONTROLLED_CWD_PATTERNS=("check-agent-*","subagent-*","subc-*","co-agent-*")

def _root_excluded_dir(name):
    folded=name.casefold()
    return any(fnmatch.fnmatch(folded,pattern.casefold()) for pattern in SNAPSHOT_EXCLUDED_DIR_PATTERNS)

def project_snapshot(root):
    """A4: SHA-256 snapshot of files under the project root, minus root-level scheduler trees."""
    root=pathlib.Path(root).resolve()
    snapshot={}
    try:walker=os.walk(root,onerror=lambda exc:None)
    except OSError:return snapshot
    for dirpath,dirnames,filenames in walker:
        if pathlib.Path(dirpath)==root:
            dirnames[:]=[name for name in dirnames if not _root_excluded_dir(name)]
        for filename in filenames:
            path=pathlib.Path(dirpath)/filename
            try:
                stat=path.stat()
                digest=hashlib.sha256()
                with path.open("rb") as handle:
                    for chunk in iter(lambda:handle.read(1024*1024),b""):digest.update(chunk)
                relative=path.relative_to(root).as_posix()
            except (OSError,ValueError):continue
            snapshot[relative]={"sha256":digest.hexdigest(),"size":stat.st_size}
    return snapshot

def snapshot_digest(snapshot):
    payload=json.dumps(snapshot,sort_keys=True,separators=(",",":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()

def excluded_workspace_snapshot(root):
    """A4: shallow snapshot of excluded top-level workspaces (for out-of-scope evidence only)."""
    root=pathlib.Path(root).resolve()
    snapshot={}
    try:entries=list(os.scandir(root))
    except OSError:return snapshot
    for entry in entries:
        try:
            if not entry.is_dir(follow_symlinks=False):continue
            if not _root_excluded_dir(entry.name):continue
            stat=entry.stat(follow_symlinks=False)
        except OSError:continue
        snapshot[entry.name]={"mtime_ns":stat.st_mtime_ns}
    return snapshot

def excluded_workspace_changes(before,after):
    changes=[]
    for name in sorted(set(before)|set(after)):
        if name not in after:changes.append({"path":name,"change":"deleted","classification":"out_of_scope"})
        elif name not in before:changes.append({"path":name,"change":"created","classification":"out_of_scope"})
        elif before[name].get("mtime_ns")!=after[name].get("mtime_ns"):
            changes.append({"path":name,"change":"modified","classification":"out_of_scope"})
    return changes

def snapshot_changes(before,after):
    """A4: created/modified/deleted entries between two project snapshots."""
    changes=[]
    for relative in sorted(set(before)|set(after)):
        old=before.get(relative);new=after.get(relative)
        if new is None:
            changes.append({"path":relative,"change":"deleted","sha256_before":old.get("sha256")})
        elif old is None:
            changes.append({"path":relative,"change":"created","sha256_after":new.get("sha256")})
        elif old.get("sha256")!=new.get("sha256"):
            changes.append({"path":relative,"change":"modified","sha256_before":old.get("sha256"),
                            "sha256_after":new.get("sha256")})
    return changes

def _normalized_paths(root, paths):
    normalized=set()
    for item in paths or []:
        if not isinstance(item,str) or not item.strip():continue
        path=pathlib.Path(item)
        if not path.is_absolute():path=root/path
        try:normalized.add(os.path.normcase(str(path.resolve(strict=False))))
        except OSError:normalized.add(os.path.normcase(os.path.abspath(str(path))))
    return normalized

def _path_within(path,base):
    base=base.rstrip("\\/")
    return path==base or path.startswith(base+os.sep)

def attribute_snapshot_changes(root,changes,outputs,all_outputs):
    """A4: attribute diff to this task (its outputs + undeclared paths); other tasks' outputs are excluded."""
    root=pathlib.Path(root).resolve()
    current=_normalized_paths(root,outputs)
    declared=_normalized_paths(root,all_outputs if all_outputs is not None else outputs)
    attributed=[];foreign=[]
    for change in changes:
        absolute=os.path.normcase(str((root/pathlib.Path(change["path"])).resolve(strict=False)))
        if any(_path_within(absolute,item) for item in current):
            # A readonly check does not write, so a changed current output must
            # have been touched by a foreign/external writer (or an undeclared
            # write command); either way it fails attribution.
            attributed.append({**change,"attribution":"current_task_output","writer":"foreign_or_unknown"})
        elif any(_path_within(absolute,item) for item in declared):
            foreign.append({**change,"attribution":"other_task_declared_output"})
        else:
            attributed.append({**change,"attribution":"undeclared_path"})
    return attributed,foreign

def _controlled_check_cwd(root,cwd):
    try:relative=cwd.relative_to(pathlib.Path(root).resolve())
    except ValueError:return False
    if not relative.parts:return False
    first=relative.parts[0].casefold()
    return any(fnmatch.fnmatch(first,pattern.casefold()) for pattern in SNAPSHOT_CONTROLLED_CWD_PATTERNS)

def _check_timeout(spec):
    if os.environ.get("MULTI_HUB_ADVISORY_RUNTIME")=="1":return None
    value=spec.get("timeout_seconds",60)
    if value is None:return None
    if isinstance(value,bool) or not isinstance(value,(int,float)) or value<=0:return 60
    return value

def check_environment(root):
    """A4: redirect Python bytecode caches outside the project so py_compile checks stay read-only.

    This is a narrow mechanism (PYTHONPYCACHEPREFIX) rather than a broad
    __pycache__ snapshot exclusion: a check that explicitly writes into the
    project's __pycache__ is still detected and attributed.
    """
    env=os.environ.copy()
    key=hashlib.sha256(str(pathlib.Path(root).resolve()).encode("utf-8")).hexdigest()[:16]
    env["PYTHONPYCACHEPREFIX"]=str(pathlib.Path(tempfile.gettempdir())/"multi-sys-pycache"/key)
    return env

def local_output_review(root, job, check_id, all_outputs=None):
    """A4: artifact checks + readonly check commands with before/after snapshots and attribution.

    ``all_outputs`` is the declared outputs list of the whole batch (run passes it).
    For a readonly check, changes to this task's outputs or to paths declared by no
    task are attributed to the check and fail it; changes to another task's declared
    outputs are ignored because a concurrent worker legitimately owns them.
    """
    root=pathlib.Path(root).resolve()
    outputs=job.get("outputs",[])
    checks=job.get("checks",[])
    if not isinstance(outputs,list):outputs=[]
    if not isinstance(checks,list):checks=[]
    if not outputs and not checks:return None
    items=artifact_snapshot(root,outputs)
    problems=[x for x in items if x.get("error") or x.get("size")==0]
    command_results=[]
    project_before=project_snapshot(root) if checks else {}
    baseline=project_before
    excluded_before=excluded_workspace_snapshot(root) if checks else {}
    excluded_baseline=excluded_before
    out_of_scope_changes=[]
    for spec_index,spec in enumerate(checks,1):
        if not isinstance(spec,dict):
            record={"index":spec_index,"error":"check must be an object"}
            problems.append(record);command_results.append(record);continue
        argv=spec.get("argv")
        raw_readonly=spec.get("readonly",True)
        readonly=raw_readonly is not False
        record={"index":spec_index,"argv":argv,"readonly":readonly,"ts":now()}
        if not isinstance(raw_readonly,bool):
            problems.append({"check":argv,"error":"readonly must be a boolean"})
        if not isinstance(argv,list) or not argv or any(not isinstance(arg,str) or not arg for arg in argv):
            record["error"]="argv must be a nonempty string array"
            problems.append({"check":argv,"error":record["error"]})
            command_results.append(record);continue
        cwd_value=spec.get("cwd")
        if cwd_value is None:cwd=root
        elif isinstance(cwd_value,str) and cwd_value.strip():
            cwd=pathlib.Path(cwd_value)
            if not cwd.is_absolute():cwd=root/cwd
            cwd=cwd.resolve()
        else:
            record["error"]="cwd must be a nonempty string"
            problems.append({"check":argv,"error":record["error"]})
            command_results.append(record);continue
        record["cwd"]=str(cwd)
        if not cwd.is_dir():
            record["error"]=f"cwd is not a directory: {cwd}"
            problems.append({"check":argv,"error":record["error"]})
            command_results.append(record);continue
        if not readonly:
            if "cwd" not in spec:
                record["error"]="readonly:false requires an explicit cwd inside a controlled workspace"
                problems.append({"check":argv,"error":record["error"]})
                command_results.append(record);continue
            if not _controlled_check_cwd(root,cwd):
                record["error"]="readonly:false cwd must be inside check-agent-*/subagent-*/subc-*/co-agent-*"
                problems.append({"check":argv,"error":record["error"]})
                command_results.append(record);continue
        try:
            process=subprocess.run(argv,cwd=cwd,capture_output=True,timeout=_check_timeout(spec),
                                   env=check_environment(root),
                                   creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
            record.update(exit_code=process.returncode,
                          stdout=process.stdout.decode("utf-8",errors="replace")[-4000:],
                          stderr=process.stderr.decode("utf-8",errors="replace")[-4000:])
            if process.returncode:problems.append({"check":argv,"exit_code":process.returncode})
        except (OSError,subprocess.TimeoutExpired) as exc:
            record["error"]=str(exc);problems.append({"check":argv,"error":str(exc)})
        if readonly:
            after=project_snapshot(root)
            changes=snapshot_changes(baseline,after)
            attributed,foreign=attribute_snapshot_changes(root,changes,outputs,all_outputs)
            excluded_after=excluded_workspace_snapshot(root)
            scoped=excluded_workspace_changes(excluded_baseline,excluded_after)
            record.update(snapshot_before_sha256=snapshot_digest(baseline),
                          snapshot_after_sha256=snapshot_digest(after),
                          changes=changes,attributed_changes=attributed,foreign_changes=foreign,
                          out_of_scope_changes=scoped)
            out_of_scope_changes.extend(scoped)
            if attributed:
                problems.append({"check":argv,
                                 "error":"readonly check observed a foreign/external write to current-task outputs or an undeclared path",
                                 "attributed_changes":attributed})
            baseline=after;excluded_baseline=excluded_after
        else:
            # Declared write command: keep the rolling baselines current, but do not attribute.
            baseline=project_snapshot(root);excluded_baseline=excluded_workspace_snapshot(root)
        command_results.append(record)
    folder=root/f"check-agent-{check_id}"/"local-reviews"/(datetime.datetime.now().strftime("%Y%m%d-%H%M%S")+"-"+uuid.uuid4().hex[:8])
    verdict={"approved":not problems,"reason":"local checks passed" if not problems else "local output or command checks failed","issues":problems,
             "guidance":"Fix the listed output or command failures and verify again." if problems else "",
             "evidence":{"artifacts":items,"snapshot_before":project_before,"snapshot_after":baseline,
                         "before":{"files":len(project_before),"sha256":snapshot_digest(project_before)},
                         "after":{"files":len(baseline),"sha256":snapshot_digest(baseline)},
                         "checks":command_results,
                         "excluded_paths":list(SNAPSHOT_EXCLUDED_DIR_PATTERNS),
                         "excluded_workspaces":sorted(set(excluded_before)|set(excluded_baseline)),
                         "out_of_scope_changes":out_of_scope_changes,
                         "out_of_scope":"writes inside excluded paths (main/, subagent-*, subc-*, co-agent-*, check-agent-*, runs) are out-of-scope and not detected",
                         "attribution_policy":"readonly diff is attributed to current-task outputs and undeclared paths; other tasks' declared outputs are excluded"}}
    review={"execution":str(folder),"valid":True,"verdict":verdict,"mode":"local_outputs"}
    write(folder/"review.json",review);return review

# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# C5/C6/C7/C13: task objects, append-only checkpoints/snapshots, the shared
# helper task board, and the content-addressed artifact chain.
# ---------------------------------------------------------------------------
TASK_KINDS=("code","research","doc")
TASK_ID_PATTERN=re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
TASK_BOARD_RELATIVE="main/tasks.jsonl"

KIND_EXECUTOR_TEMPLATES={
    "code":("Kind=code executor policy: treat runnable quality as part of the deliverable. Prefer real lint, type-check "
            "and test commands when the environment provides them; record every exact command and exit code; never claim "
            "a check that was not actually run; keep the change minimal and executable."),
    "research":("Kind=research executor policy: ground every claim in inspectable evidence, distinguish verified facts "
                "from assumptions, and state uncertainty plus the concrete verification steps."),
    "doc":("Kind=doc executor policy: produce a structured document with an explicit outline, consistent heading "
           "hierarchy, defined symbols, logical section order and a self-contained summary; verify cross-references "
           "before reporting completion."),
}
KIND_CHECKER_TEMPLATES={
    "code":("Kind=code checker policy: require inspectable lint/type/test evidence with exact commands and exit codes; "
            "flag unchecked claims, placeholder implementations, swallowed errors, and missing regression tests; "
            "prioritize build/runtime breakage over style."),
    "research":("Kind=research checker policy: verify evidence paths, separate verified facts from inference, and flag "
                "unsupported claims or missing uncertainty statements."),
    "doc":("Kind=doc checker policy: verify outline and heading structure, section order, terminology consistency, "
           "cross-references, completeness against the acceptance criteria, and whether the document is self-contained."),
}

def normalize_kind(value):
    if isinstance(value,str):
        folded=value.strip().lower()
        if folded in TASK_KINDS:return folded
    return "research"

def kind_executor_template(value):return KIND_EXECUTOR_TEMPLATES[normalize_kind(value)]
def kind_checker_template(value):return KIND_CHECKER_TEMPLATES[normalize_kind(value)]

def _valid_task_id(value):
    return isinstance(value,str) and bool(TASK_ID_PATTERN.fullmatch(value.strip()))

def _task_root(root):return pathlib.Path(root)/"main"/"tasks"
def _task_dir(root,task_id):return _task_root(root)/task_id
def _task_record_path(root,task_id):return _task_dir(root,task_id)/"task.json"

def load_task(root,task_id):
    if not _valid_task_id(task_id):return None
    path=_task_record_path(root,task_id)
    if not path.is_file():return None
    try:data=read(path)
    except (OSError,ValueError):return None
    return data if isinstance(data,dict) else None

def save_task(root,record):
    record=record if isinstance(record,dict) else {}
    task_id=record.get("id")
    if not _valid_task_id(task_id):raise ValueError("task record requires a valid id")
    record["updated"]=now()
    path=_task_record_path(root,task_id)
    with file_lock(path.parent/"task.lock"):
        write(path,record)
    return record

def append_task_history(root,task_id,event_name,**data):
    if not _valid_task_id(task_id):return None
    folder=_task_dir(root,task_id);folder.mkdir(parents=True,exist_ok=True)
    payload={"ts":now(),"event":event_name,**data}
    with file_lock(folder/"history.lock"):
        with (folder/"history.jsonl").open("a",encoding="utf-8") as handle:
            handle.write(json.dumps(payload,ensure_ascii=False)+"\n")
    return payload

def _task_public_definition(job):
    if not isinstance(job,dict):return {}
    return {key:value for key,value in job.items() if not str(key).startswith("_")}

def _job_declared_task_id(job):
    for key in ("id","task_id"):
        value=job.get(key) if isinstance(job,dict) else None
        if isinstance(value,str) and value.strip():return value.strip()
    return None

def create_or_update_task(root,job,index,dispatch_id,task_id=None):
    """C5: persist the task definition and lifecycle history before dispatch."""
    definition=_task_public_definition(job)
    task_id=task_id or _job_declared_task_id(definition)
    if not _valid_task_id(task_id):
        raise ValueError(f"invalid task id {task_id!r}: use 1-128 characters from A-Z, a-z, 0-9, '.', '_' or '-' and start with a letter or digit")
    record=load_task(root,task_id)
    timestamp=now()
    if record is None:
        record={"version":1,"id":task_id,"created":timestamp,"updated":timestamp,
                "status":"running","paused":False,"dispatch":str(dispatch_id),
                "task_index":index,"kind":normalize_kind(definition.get("kind")),
                "definition":definition,"workspace":None,"settle_status":None,
                "attempts":[],"snapshots":[],"artifact_pointers":[],"artifact_versions":[],
                "callbacks":[],"run_now_requests":0}
        action="created"
    else:
        record.setdefault("definition_history",[])
        previous=record.get("definition")
        if isinstance(previous,dict) and previous!=definition:
            record["definition_history"]=record["definition_history"][-9:]+[{"ts":timestamp,"definition":previous}]
        record["definition"]=definition
        record["dispatch"]=str(dispatch_id);record["task_index"]=index
        record["kind"]=normalize_kind(definition.get("kind"))
        if not record.get("paused"):record["status"]="running"
        action="updated"
    save_task(root,record)
    append_task_history(root,task_id,action,dispatch=str(dispatch_id),task_index=index,kind=record["kind"])
    event(root,"task_snapshot",task_id=task_id,action=action,dispatch=str(dispatch_id),task_kind=record["kind"])
    return record

def snapshot_started_tasks(root,document,jobs,dispatch_id,task_ids=None,run_now_ids=None):
    """C5: write main/tasks/<id>/ for every job in a dispatch and return the map."""
    task_ids=task_ids if isinstance(task_ids,dict) else {}
    run_now_ids=set(run_now_ids or [])
    used=set();rows=[]
    for index,job in enumerate(jobs):
        explicit=task_ids.get(index)
        if explicit is None:explicit=_job_declared_task_id(job)
        if explicit is None:
            base=f"{dispatch_id}-t{index+1}"
            base=re.sub(r"[^A-Za-z0-9._-]+","-",base).strip("-._") or f"task-{index+1}"
            if not _valid_task_id(base):base="task-"+uuid.uuid4().hex[:12]
            candidate=base;suffix=1
            while candidate in used or load_task(root,candidate) is not None:
                candidate=f"{base}-{suffix}";suffix+=1
            explicit=candidate
        if not _valid_task_id(explicit):
            raise ValueError(f"invalid task id {explicit!r}: use 1-128 characters from A-Z, a-z, 0-9, '.', '_' or '-' and start with a letter or digit")
        if explicit in used:
            raise ValueError(f"duplicate task id {explicit!r} in one jobs document")
        used.add(explicit)
        create_or_update_task(root,job,index,dispatch_id,explicit)
        rows.append({"index":index,"task_id":explicit,"run_now":explicit in run_now_ids})
    return rows

def load_task_map(summary_path):
    if summary_path is None:return None
    path=pathlib.Path(summary_path).parent/"task-map.json"
    if not path.is_file():return None
    try:data=read(path)
    except (OSError,ValueError):return None
    return data if isinstance(data,dict) else None

def ensure_run_tasks(root,jobs,task_map,dispatch_id):
    """C5: attach a stable task id to every in-memory job for this run."""
    mapped={}
    if isinstance(task_map,dict):
        for item in task_map.get("tasks") or []:
            if isinstance(item,dict) and isinstance(item.get("index"),int):
                mapped[item["index"]]=item
    used=set();result={}
    for index,job in enumerate(jobs):
        entry=mapped.get(index) or {}
        task_id=entry.get("task_id") or job.get("_task_id") or _job_declared_task_id(job)
        if task_id is None:
            base=f"{dispatch_id}-t{index+1}"
            base=re.sub(r"[^A-Za-z0-9._-]+","-",base).strip("-._") or f"task-{index+1}"
            candidate=base;suffix=1
            while candidate in used or load_task(root,candidate) is not None:
                candidate=f"{base}-{suffix}";suffix+=1
            task_id=candidate
        if not _valid_task_id(task_id):
            raise ValueError(f"invalid task id {task_id!r}: use 1-128 characters from A-Z, a-z, 0-9, '.', '_' or '-' and start with a letter or digit")
        if task_id in used:raise ValueError(f"duplicate task id {task_id!r} in one jobs document")
        used.add(task_id)
        if load_task(root,task_id) is None:
            create_or_update_task(root,job,index,dispatch_id,task_id)
        job["_task_id"]=task_id
        if entry.get("run_now") or job.get("_run_now"):job["_run_now"]=True
        result[index]=task_id
    return result

def task_is_paused(root,task_id):
    record=load_task(root,task_id)
    if not isinstance(record,dict):return False
    return bool(record.get("paused")) or record.get("status")=="paused"

def pause_task(root,task_id):
    record=load_task(root,task_id)
    if record is None:raise ValueError(f"unknown task id: {task_id}")
    record["pause_previous_status"]=record.get("status")
    record["paused"]=True;record["status"]="paused";record["paused_at"]=now()
    save_task(root,record);append_task_history(root,task_id,"paused",previous=record["pause_previous_status"])
    event(root,"task_paused",task_id=task_id,previous=record["pause_previous_status"])
    return record

def resume_task(root,task_id):
    record=load_task(root,task_id)
    if record is None:raise ValueError(f"unknown task id: {task_id}")
    record["paused"]=False;record["status"]="active";record["resumed_at"]=now()
    record["resume_requests"]=int(record.get("resume_requests") or 0)+1
    save_task(root,record);append_task_history(root,task_id,"resumed")
    event(root,"task_resumed",task_id=task_id)
    return record

def start_task_run_now(root,task_id,max_revisions=3):
    """C5: dispatch exactly one immediate round for a persisted task."""
    record=load_task(root,task_id)
    if record is None:raise ValueError(f"unknown task id: {task_id}")
    definition=record.get("definition")
    if not isinstance(definition,dict) or not definition:
        raise ValueError(f"task {task_id} has no persisted definition")
    owner=record.get("dispatch") or ""
    original=root/"main"/"dispatches"/owner
    if owner and (original/"task-map.json").is_file():
        return resume_dispatch(root,owner,retry_task=task_id,max_revisions=max_revisions)
    if definition.get("depends_on"):
        raise ValueError(f"task {task_id} requires its original dispatch to retry its dependencies")
    if owner and _dispatch_has_live_process(root,owner):
        raise ValueError(f"task {task_id!r} may still be running in dispatch {owner}")
    jobs_path=_task_dir(root,task_id)/("run-now-"+datetime.datetime.now().strftime("%Y%m%d-%H%M%S")+".json")
    write(jobs_path,{"jobs":[definition]})
    record["run_now_requests"]=int(record.get("run_now_requests") or 0)+1
    record["run_now_at"]=now();record["run_now_jobs"]=str(jobs_path)
    record["run_now_previous_status"]=record.get("status");record["status"]="running"
    save_task(root,record);append_task_history(root,task_id,"run_now_requested",jobs=str(jobs_path))
    event(root,"task_run_now",task_id=task_id,jobs=str(jobs_path),paused=bool(record.get("paused")))
    try:
        info=start_dispatch(root,jobs_path,max_revisions,task_ids={0:task_id},run_now_ids={task_id})
    except Exception as exc:
        # Reload first: a fast child may already have settled and updated the
        # record while the parent process was starting it.
        current=load_task(root,task_id) or record
        current["status"]="paused" if current.get("paused") else "active"
        current["run_now_error"]=str(exc);save_task(root,current)
        append_task_history(root,task_id,"run_now_failed",error=str(exc))
        raise
    current=load_task(root,task_id) or record
    current["run_now_dispatch"]=info.get("dispatch")
    save_task(root,current);append_task_history(root,task_id,"run_now_dispatched",dispatch=info.get("dispatch"))
    return info

def _file_sha256(path):
    digest=hashlib.sha256()
    with pathlib.Path(path).open("rb") as handle:
        for chunk in iter(lambda:handle.read(1024*1024),b""):digest.update(chunk)
    return digest.hexdigest()

def _path_under(path,base):
    try:pathlib.Path(path).resolve(strict=False).relative_to(pathlib.Path(base).resolve(strict=False));return True
    except (ValueError,OSError):return False

def _copy_hashed_blob(source,blob_dir):
    """Copy a file once, hashing the bytes actually written; return (sha256,size)."""
    tmp=blob_dir/(".tmp-"+uuid.uuid4().hex);digest=hashlib.sha256();size=0
    with pathlib.Path(source).open("rb") as src,tmp.open("wb") as dst:
        for chunk in iter(lambda:src.read(1024*1024),b""):
            digest.update(chunk);dst.write(chunk);size+=len(chunk)
    sha=digest.hexdigest();target=blob_dir/sha
    if target.exists():tmp.unlink()
    else:tmp.replace(target)
    return sha,size

def _snapshot_excluded_reason(root,path,execution=None):
    """C6 boundary: main/ and scheduler run trees are never in an outputs snapshot.

    A declared output such as "." is an ancestor of main/; every candidate (not
    just the declared root) must be filtered, otherwise rollback could delete
    main/ or its own snapshot blobs.
    """
    root=pathlib.Path(root).resolve()
    try:path=pathlib.Path(path).resolve(strict=False)
    except OSError:path=pathlib.Path(path).absolute()
    if _path_under(path,root/"main"):return "main"
    if execution is not None and _path_under(path,execution):return "run"
    try:relative=path.relative_to(root)
    except ValueError:relative=None
    if relative is not None and len(relative.parts)>=2:
        first=relative.parts[0].casefold()
        if ("runs" in relative.parts[1:] and
                any(fnmatch.fnmatch(first,pattern.casefold()) for pattern in
                    ("subagent-*","subc-*","co-agent-*","check-agent-*"))):
            return "run"
    return None

def snapshot_outputs(root,task_id,job,result,status):
    """C6: hash + blob snapshot of the declared outputs tree in the run dir."""
    root=pathlib.Path(root).resolve()
    job=job if isinstance(job,dict) else {}
    record=load_task(root,task_id);outputs=job.get("outputs")
    if not isinstance(outputs,list) and isinstance(record,dict):
        definition=record.get("definition") if isinstance(record.get("definition"),dict) else {}
        outputs=definition.get("outputs")
    outputs=[item for item in (outputs or []) if isinstance(item,str) and item.strip()]
    execution=pathlib.Path((result or {}).get("execution") or "") if isinstance(result,dict) and (result or {}).get("execution") else None
    if execution is None or not execution.is_dir():
        execution=_task_dir(root,task_id)/"snapshots"/(datetime.datetime.now().strftime("%Y%m%d-%H%M%S")+"-"+uuid.uuid4().hex[:6])
    execution.mkdir(parents=True,exist_ok=True)
    blob_dir=execution/"snapshot-files";blob_dir.mkdir(parents=True,exist_ok=True)
    files=[];missing=[];skipped_main=[];skipped_runs=[];seen=set()
    skipped_main_count=0;skipped_runs_count=0
    def note_skip(reason,path):
        nonlocal skipped_main_count,skipped_runs_count
        if reason=="main":
            skipped_main_count+=1
            if len(skipped_main)<100:skipped_main.append(str(path))
        else:
            skipped_runs_count+=1
            if len(skipped_runs)<100:skipped_runs.append(str(path))
    for item in outputs:
        path=pathlib.Path(item)
        if not path.is_absolute():path=root/path
        try:path=path.resolve(strict=False)
        except OSError:path=path.absolute()
        declared_reason=_snapshot_excluded_reason(root,path,execution)
        if declared_reason:
            note_skip(declared_reason,path);continue
        candidates=[]
        if path.is_file():candidates=[path]
        elif path.is_dir():
            try:candidates=[entry for entry in sorted(path.rglob("*")) if entry.is_file()]
            except OSError:candidates=[]
        else:missing.append(str(path))
        for candidate in candidates:
            key=os.path.normcase(str(candidate))
            if key in seen:continue
            seen.add(key)
            reason=_snapshot_excluded_reason(root,candidate,execution)
            if reason:
                note_skip(reason,candidate);continue
            try:
                sha,size=_copy_hashed_blob(candidate,blob_dir)
                try:relative=str(candidate.relative_to(root))
                except ValueError:relative=None
            except OSError as exc:
                files.append({"path":str(candidate),"error":str(exc)});continue
            files.append({"path":str(candidate),"relative":relative,"sha256":sha,"size":size,
                          "blob":str((blob_dir/sha).relative_to(execution))})
    digest=hashlib.sha256(json.dumps([[item.get("path"),item.get("sha256")] for item in files],
        sort_keys=True,separators=(",",":")).encode("utf-8")).hexdigest()
    manifest={"version":1,"ts":now(),"task_id":task_id,"task_status":status,
              "workspace":(result or {}).get("workspace") if isinstance(result,dict) else None,
              "outputs":outputs,"files":files,"missing":missing,
              "skipped_main":skipped_main,"skipped_runs":skipped_runs,
              "skipped_main_count":skipped_main_count,"skipped_runs_count":skipped_runs_count,
              "digest":digest}
    manifest_path=execution/"snapshot.json"
    write(manifest_path,manifest)
    record=load_task(root,task_id)
    if isinstance(record,dict):
        record.setdefault("snapshots",[])
        record["snapshots"]=record["snapshots"][-49:]+[{"ts":manifest["ts"],"status":status,
            "execution":str(execution),"snapshot":str(manifest_path),"digest":digest,"file_count":len(files)}]
        save_task(root,record)
        append_task_history(root,task_id,"snapshot",snapshot=str(manifest_path),digest=digest,
                            file_count=len(files),status=status)
    return str(manifest_path)

def find_snapshot_path(root,task_id,snapshot_path=None):
    if snapshot_path:
        path=pathlib.Path(snapshot_path)
        if not path.is_absolute():path=pathlib.Path(root)/path
        return path if path.is_file() else None
    record=load_task(root,task_id)
    for item in reversed((record or {}).get("snapshots") or []):
        candidate=pathlib.Path(item.get("snapshot") or "")
        if candidate.is_file():return candidate
    candidates=[]
    for pattern in ("subagent-*/runs/*/snapshot.json","subc-*/runs/*/snapshot.json","co-agent-*/runs/*/snapshot.json"):
        try:candidates.extend(pathlib.Path(root).glob(pattern))
        except OSError:continue
    matching=[]
    for candidate in candidates:
        try:data=read(candidate)
        except (OSError,ValueError):continue
        if isinstance(data,dict) and data.get("task_id")==task_id:
            matching.append((candidate.stat().st_mtime,candidate))
    return sorted(matching)[-1][1] if matching else None

def rollback_task(root,task_id,snapshot_path=None):
    """C6: restore the declared outputs tree from a snapshot (never main/)."""
    root=pathlib.Path(root).resolve()
    with file_lock(root/"main"/"dispatch-claims.lock"):
        record=load_task(root,task_id)
        owner=(record or {}).get("dispatch")
        if owner and _dispatch_has_live_process(root,owner):
            raise ValueError(f"task {task_id!r} may still be running in dispatch {owner}")
        return _rollback_task(root,task_id,record,snapshot_path)


def _rollback_task(root,task_id,record,snapshot_path):
    manifest_path=find_snapshot_path(root,task_id,snapshot_path)
    if manifest_path is None:raise ValueError(f"no snapshot found for task {task_id}")
    manifest=read(manifest_path)
    files=manifest.get("files") if isinstance(manifest,dict) else None
    if not isinstance(files,list):raise ValueError(f"snapshot is not a files manifest: {manifest_path}")
    declared=manifest.get("outputs") if isinstance(manifest.get("outputs"),list) else []
    if not declared and isinstance(record,dict):
        declared=(record.get("definition") or {}).get("outputs") or []
    allowed={os.path.normcase(str(pathlib.Path(item["path"]))) for item in files
             if isinstance(item,dict) and item.get("path")}
    # The snapshot records absent declared paths separately from its file blobs.
    missing={os.path.normcase(str(pathlib.Path(item))) for item in (manifest.get("missing") or [])
             if isinstance(item,str)}
    deleted=0;restored=0;missing_blobs=[];errors=[];skipped=[]
    execution=manifest_path.parent
    protected=[root/"main",execution,execution/"snapshot-files"]
    removed=set()
    for item in declared:
        path=pathlib.Path(item)
        if not path.is_absolute():path=root/path
        try:path=path.resolve(strict=False)
        except OSError:path=path.absolute()
        reason=_snapshot_excluded_reason(root,path,execution)
        if reason:
            if reason=="main":skipped.append(str(path))
            continue
        key=os.path.normcase(str(path))
        if path.is_file() and key in missing and key not in allowed:
            removed.add(path)
            continue
        if not path.is_dir():continue
        try:walked=[entry for entry in path.rglob("*") if entry.is_file()]
        except OSError:continue
        for existing in walked:
            if os.path.normcase(str(existing.resolve(strict=False))) in allowed:continue
            if any(_path_under(existing,base) for base in protected):continue
            if _snapshot_excluded_reason(root,existing,execution):continue
            removed.add(existing)
    restore=[]
    for item in files:
        if not isinstance(item,dict):continue
        target=pathlib.Path(item.get("path") or "")
        if not target.is_absolute():target=root/target
        try:target=target.resolve(strict=False)
        except OSError:target=target.absolute()
        if not item.get("sha256") or _snapshot_excluded_reason(root,target,execution):
            skipped.append(str(target));continue
        blob=manifest_path.parent/pathlib.Path(item.get("blob") or "")
        if not blob.is_file():
            missing_blobs.append({"path":str(target),"blob":str(blob)});continue
        actual=_file_sha256(blob)
        if actual!=item.get("sha256"):
            missing_blobs.append({"path":str(target),"blob":str(blob),"expected":item.get("sha256"),"actual":actual});continue
        restore.append((target,blob))
    if not missing_blobs:
        for target,blob in restore:
            tmp=target.with_name(target.name+".rollback-"+uuid.uuid4().hex+".tmp")
            try:
                target.parent.mkdir(parents=True,exist_ok=True)
                shutil.copyfile(blob,tmp)
                tmp.replace(target)
                restored+=1
            except OSError as exc:
                errors.append({"path":str(target),"error":str(exc)})
                tmp.unlink(missing_ok=True)
                break
    if not missing_blobs and not errors:
        for path in sorted(removed):
            try:path.unlink();deleted+=1
            except OSError as exc:errors.append({"path":str(path),"error":str(exc)})
    result={"task_id":task_id,"snapshot":str(manifest_path),"restored":restored,"deleted":deleted,
            "missing_blobs":missing_blobs,"errors":errors,"skipped_main":skipped,
            "ok":not missing_blobs and not errors}
    if isinstance(record,dict):
        record["last_rollback"]={"ts":now(),"snapshot":str(manifest_path),"restored":restored,
                                 "deleted":deleted,"ok":result["ok"]}
        save_task(root,record);append_task_history(root,task_id,"rollback",**{key:result[key] for key in
            ("snapshot","restored","deleted","ok")})
    append_entry(root,"checkpoint",label=f"rollback:{task_id}",task_id=task_id,
                 summary={"rollback":result},artifacts=[{"path":item.get("path"),"sha256":item.get("sha256")}
                     for item in files if isinstance(item,dict) and item.get("path")])
    event(root,"task_rollback",task_id=task_id,snapshot=str(manifest_path),restored=restored,
          deleted=deleted,ok=result["ok"])
    return result

def _task_declared_outputs(record):
    definition=(record or {}).get("definition") if isinstance(record,dict) else {}
    outputs=(definition or {}).get("outputs")
    return [item for item in outputs or [] if isinstance(item,str) and item.strip()]

def run_task_callback(root,task_id,phase,status,result=None,job=None):
    """C5: run job.callback with B5 exit-code semantics (never blocks settlement)."""
    record=load_task(root,task_id)
    if record is None:return None
    job=job if isinstance(job,dict) else record.get("definition")
    if not isinstance(job,dict):return None
    raw=job.get("callback")
    if raw is None:return None
    specs=_coerce_hook_specs(raw,"job.callback")
    if not specs:return None
    workspace_value=(result or {}).get("workspace") if isinstance(result,dict) else None
    if not isinstance(workspace_value,str) or not workspace_value:workspace_value=record.get("workspace")
    context={"task_id":task_id,"task_status":status,"phase":phase,
             "workspace":pathlib.Path(workspace_value).name if isinstance(workspace_value,str) and workspace_value else None,
             "role":"subagent","loop_status":status}
    try:report=run_hooks(root,"task.callback",specs,context,allow_block=False)
    except Exception as exc:
        entry={"ts":now(),"phase":phase,"status":"warning","error":str(exc),"results":[]}
    else:
        results=[]
        for item in report.get("results") or []:
            results.append({"status":item.get("status"),"exit_code":item.get("exit_code"),
                            "blocking_requested":item.get("blocking_requested"),
                            "timed_out":item.get("timed_out"),"error":item.get("error"),
                            "duration_seconds":item.get("duration_seconds"),
                            "stdout":_clip_text(item.get("stdout"),2000),
                            "stderr":_clip_text(item.get("stderr"),2000)})
        codes=[item.get("exit_code") for item in results]
        if results and all(code==0 for code in codes):overall="passed"
        elif any(code==2 for code in codes):overall="blocked_requested"
        else:overall="warning"
        entry={"ts":now(),"phase":phase,"status":overall,"results":results}
    record.setdefault("callbacks",[])
    record["callbacks"]=record["callbacks"][-49:]+[entry]
    save_task(root,record);append_task_history(root,task_id,"callback",phase=phase,status=entry["status"])
    event(root,"task_callback",task_id=task_id,phase=phase,status=entry["status"],
          results=[{"status":item.get("status"),"exit_code":item.get("exit_code")} for item in entry.get("results") or []])
    return entry

def update_task_settle(root,task_id,result,status,snapshot_path):
    record=load_task(root,task_id)
    if record is None:return None
    record["workspace"]=(result or {}).get("workspace") or record.get("workspace")
    record["settle_status"]=status;record["last_settle"]={"ts":now(),"status":status,
        "workspace":(result or {}).get("workspace"),"execution":(result or {}).get("execution"),
        "verified_by":(result or {}).get("verified_by"),"snapshot":snapshot_path}
    attempt={"ts":now(),"status":status,"execution":(result or {}).get("execution"),
             "session_id":(result or {}).get("session_id"),"verified_by":(result or {}).get("verified_by"),
             "snapshot":snapshot_path,"review":((result or {}).get("review") or {}).get("execution")
                          if isinstance((result or {}).get("review"),dict) else None}
    record["attempts"]=record.get("attempts",[])[-49:]+[attempt]
    if record.get("paused"):record["status"]="paused"
    elif status=="approved":record["status"]="settled"
    else:record["status"]="failed"
    save_task(root,record)
    append_task_history(root,task_id,"settled",status=status,snapshot=snapshot_path,
                        execution=attempt["execution"])
    return record

def settle_task_record(root,index,job,result):
    """C5/C6: snapshot outputs, persist the settle, then run the callback."""
    if not isinstance(result,dict):return None
    task_id=job.get("_task_id") if isinstance(job,dict) else None
    if not task_id:task_id=result.get("task_id")
    if not _valid_task_id(task_id):return None
    result["task_id"]=task_id
    result["kind"]=normalize_kind((job or {}).get("kind"))
    status=result.get("loop_status") or result.get("status") or "unknown"
    try:snapshot_path=snapshot_outputs(root,task_id,job or {},result,status)
    except Exception as exc:
        snapshot_path=None;result["snapshot_error"]=str(exc)
    result["snapshot"]=snapshot_path
    update_task_settle(root,task_id,result,status,snapshot_path)
    outputs=(job or {}).get("outputs") if isinstance((job or {}).get("outputs"),list) else []
    try:pointers=artifact_snapshot(root,[item for item in outputs if isinstance(item,str) and item.strip()])
    except Exception:pointers=[]
    append_entry(root,"dispatch",label=f"settle:{task_id}",task_id=task_id,
                 summary={"phase":"settled","task_id":task_id,"status":status,
                          "workspace":result.get("workspace"),"execution":result.get("execution"),
                          "snapshot":snapshot_path,"verified_by":result.get("verified_by"),
                          "task":(job or {}).get("task")},artifacts=pointers)
    run_task_callback(root,task_id,"settle",status,result=result,job=job)
    event(root,"task_settled",task_id=task_id,task_status=status,execution=result.get("execution"),
          snapshot=snapshot_path)
    return result

# C7: shared task board.  Every row is one line of main/tasks.jsonl; claims and
# completions rewrite the file while holding one OS file lock, so two claimants
# can never both observe status=open for the same row.
def read_task_board(root):
    path=pathlib.Path(root)/TASK_BOARD_RELATIVE
    rows=[]
    if not path.is_file():return rows
    try:
        with path.open(encoding="utf-8",errors="replace") as handle:
            for line in handle:
                line=line.strip()
                if not line:continue
                try:item=json.loads(line)
                except ValueError:continue
                if isinstance(item,dict):rows.append(item)
    except OSError:
        return rows
    return rows

def _write_task_board(root,rows):
    path=pathlib.Path(root)/TASK_BOARD_RELATIVE
    path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_name(path.name+"."+uuid.uuid4().hex+".tmp")
    tmp.write_text("".join(json.dumps(row,ensure_ascii=False)+"\n" for row in rows),encoding="utf-8")
    tmp.replace(path)

def create_board_tasks(root,entries):
    created=[]
    with file_lock(pathlib.Path(root)/"main"/"tasks.lock"):
        rows=read_task_board(root)
        by_id={row.get("id"):row for row in rows if isinstance(row.get("id"),str)}
        for spec in entries or []:
            if not isinstance(spec,dict):continue
            task_id=spec.get("id")
            if not isinstance(task_id,str) or not task_id.strip():continue
            if task_id in by_id:continue
            row={"id":task_id,"status":"open","outputs":[],"claimant":None,
                 "task":spec.get("task"),"check_id":spec.get("check_id"),
                 "workspace":spec.get("workspace"),"created":now(),
                 "claimed_at":None,"completed_at":None,"source":"helper"}
            rows.append(row);by_id[task_id]=row;created.append(row)
        _write_task_board(root,rows)
    return created

def claim_board_task(root,task_id,claimant):
    with file_lock(pathlib.Path(root)/"main"/"tasks.lock"):
        rows=read_task_board(root)
        for row in rows:
            if row.get("id")!=task_id:continue
            if row.get("status")!="open":return None
            row["status"]="claimed";row["claimant"]=claimant;row["claimed_at"]=now()
            _write_task_board(root,rows)
            return row
    return None

def complete_board_task(root,task_id,outputs,claimant=None,execution=None):
    outputs=[item for item in outputs or [] if isinstance(item,str) and item.strip()]
    hashes={}
    for item in outputs:
        path=pathlib.Path(item)
        try:hashes[item]=_file_sha256(path) if path.is_file() else None
        except OSError:hashes[item]=None
    with file_lock(pathlib.Path(root)/"main"/"tasks.lock"):
        rows=read_task_board(root)
        for row in rows:
            if row.get("id")!=task_id:continue
            if claimant is not None and row.get("claimant")!=claimant:return None
            if row.get("status")=="done":return row
            row.update(status="done",outputs=outputs,output_hashes=hashes,
                       completed_at=now(),execution=execution)
            _write_task_board(root,rows)
            return row
    return None

def release_board_task(root,task_id,claimant=None,reason=None):
    with file_lock(pathlib.Path(root)/"main"/"tasks.lock"):
        rows=read_task_board(root)
        for row in rows:
            if row.get("id")!=task_id:continue
            if claimant is not None and row.get("claimant")!=claimant:return None
            if row.get("status")=="done":return row
            row.update(status="open",claimant=None,claimed_at=None,
                       last_error=reason,last_released=now())
            _write_task_board(root,rows)
            return row
    return None

def board_landed_outputs(root,task_ids=None):
    landed=[]
    wanted=None if task_ids is None else set(task_ids)
    for row in read_task_board(root):
        if row.get("status")!="done" or (wanted is not None and row.get("id") not in wanted):continue
        # C7 integration consumes helper contributions; C13 also records main-task
        # artifact pointers on the same board with source=artifact-chain.  Rows
        # without a source (minimal {id,status,outputs} board entries) stay visible.
        if row.get("source")=="artifact-chain":continue
        landed.append({"id":row.get("id"),"outputs":row.get("outputs") or [],
                       "output_hashes":row.get("output_hashes") or {},
                       "execution":row.get("execution"),"completed_at":row.get("completed_at")})
    return landed

# C13: content-addressed artifact store.  A file is copied under
# main/artifacts/<sha256>/<basename>; a changed version gets a different hash
# directory, so re-finalizing the same path never overwrites an old version.
def _artifact_dir(root,sha256):
    return pathlib.Path(root)/"main"/"artifacts"/sha256

def store_artifact_file(root,path,sha256=None):
    root=pathlib.Path(root).resolve()
    source=pathlib.Path(path)
    if not source.is_absolute():source=root/source
    try:source=source.resolve(strict=False)
    except OSError:source=source.absolute()
    if not source.is_file():
        return {"path":str(source),"sha256":sha256,"content_addressed":False,
                "error":"missing_or_not_file"}
    try:digest=sha256 or _file_sha256(source)
    except OSError as exc:
        return {"path":str(source),"sha256":sha256,"content_addressed":False,"error":str(exc)}
    folder=_artifact_dir(root,digest);folder.mkdir(parents=True,exist_ok=True)
    name=source.name or "artifact"
    target=folder/name
    if not target.is_file():
        tmp=folder/("."+name+".tmp-"+uuid.uuid4().hex)
        try:
            shutil.copyfile(source,tmp)
            if _file_sha256(tmp)!=digest:tmp.unlink();raise OSError("artifact copy hash mismatch")
            tmp.replace(target)
        except OSError as exc:
            try:tmp.unlink()
            except OSError:pass
            return {"path":str(source),"sha256":digest,"content_addressed":False,"error":str(exc)}
    elif _file_sha256(target)!=digest:
        return {"path":str(source),"sha256":digest,"content_addressed":False,
                "error":"content-addressed target exists with a different hash"}
    meta_path=folder/"meta.json"
    with file_lock(folder/"meta.lock"):
        try:meta=read(meta_path) if meta_path.is_file() else {}
        except (OSError,ValueError):meta={}
        sources=meta.get("sources") if isinstance(meta.get("sources"),list) else []
        record={"path":str(source),"size":source.stat().st_size,"ts":now()}
        if not any(item.get("path")==record["path"] for item in sources if isinstance(item,dict)):
            sources.append(record)
        write(meta_path,{"sha256":digest,"content_addressed":True,"sources":sources,
                         "note":"Content-addressed artifact; the directory name is the SHA-256 of the bytes."})
    try:stored=str(target.relative_to(root))
    except ValueError:stored=str(target)
    return {"path":str(source),"sha256":digest,"size":target.stat().st_size,
            "stored":stored,"stored_path":str(target),"content_addressed":True}

def store_final_artifacts(root,artifacts):
    pointers=[]
    for item in artifacts or []:
        if not isinstance(item,dict) or not item.get("path"):continue
        pointer=store_artifact_file(root,item["path"],item.get("sha256"))
        if item.get("size") is not None:pointer.setdefault("size",item["size"])
        pointers.append(pointer)
    return pointers

def _artifact_paths(items):
    paths=set()
    for item in items or []:
        if isinstance(item,dict) and isinstance(item.get("path"),str):
            try:paths.add(os.path.normcase(str(pathlib.Path(item["path"]).resolve(strict=False))))
            except OSError:paths.add(os.path.normcase(item["path"]))
    return paths

def find_task_id_for_result(root,data):
    if not isinstance(data,dict):return None
    task_id=data.get("task_id")
    if _valid_task_id(task_id) and load_task(root,task_id) is not None:return task_id
    workspace=data.get("workspace")
    workspace_name=pathlib.Path(workspace).name if isinstance(workspace,str) and workspace else None
    approved=_artifact_paths(data.get("approved_artifacts"))
    for path in sorted(_task_root(root).glob("*/task.json")):
        try:record=read(path)
        except (OSError,ValueError):continue
        if not isinstance(record,dict):continue
        record_workspace=record.get("workspace")
        if workspace_name and isinstance(record_workspace,str) and pathlib.Path(record_workspace).name==workspace_name:
            return record.get("id")
        outputs=_normalized_paths(root,_task_declared_outputs(record))
        if approved and approved & outputs:return record.get("id")
    board_ids={row.get("id") for row in read_task_board(root) if isinstance(row.get("id"),str)}
    if workspace_name in board_ids:return workspace_name
    return None

def _task_artifact_evidence(root,record):
    """C3/C13: (normalized path, sha256) pairs a task object has recorded."""
    pairs=set()
    if not isinstance(record,dict):return pairs
    for field in ("artifact_pointers","artifact_versions"):
        for item in record.get(field) or []:
            key=_artifact_key(item)
            sha=item.get("sha256") if isinstance(item,dict) else None
            if key is not None and isinstance(sha,str) and sha.strip():
                pairs.add((key,sha.strip().lower()))
    for item in record.get("snapshots") or []:
        manifest=item.get("snapshot") if isinstance(item,dict) else None
        if not isinstance(manifest,str) or not manifest:continue
        try:data=read(pathlib.Path(manifest))
        except (OSError,ValueError):continue
        if not isinstance(data,dict):continue
        for entry in data.get("files") or []:
            key=_artifact_key(entry)
            sha=entry.get("sha256") if isinstance(entry,dict) else None
            if key is not None and isinstance(sha,str) and sha.strip():
                pairs.add((key,sha.strip().lower()))
    return pairs

def _task_owns_result(root,task_id,data):
    """C3/C13: never rewrite a task record that cannot be tied to this result.

    An explicit result.task_id is authoritative.  Otherwise the task must carry
    matching execution evidence or a recorded output hash, so a historical task
    that merely shares a workspace/output path is left byte-identical.
    """
    if not isinstance(data,dict):return False
    if isinstance(data.get("task_id"),str) and data.get("task_id")==task_id:return True
    record=load_task(root,task_id)
    if not isinstance(record,dict):return False
    execution=data.get("execution")
    if isinstance(execution,str) and execution:
        try:wanted=os.path.normcase(str(pathlib.Path(execution).resolve(strict=False)))
        except (OSError,ValueError):wanted=os.path.normcase(execution)
        attempts=[record.get("last_settle") or {}]+list(record.get("attempts") or [])
        for item in attempts:
            candidate=item.get("execution") if isinstance(item,dict) else None
            if not isinstance(candidate,str) or not candidate:continue
            try:current=os.path.normcase(str(pathlib.Path(candidate).resolve(strict=False)))
            except (OSError,ValueError):current=os.path.normcase(candidate)
            if current==wanted:return True
    approved=_artifact_hash_map(data.get("approved_artifacts"))
    evidence=_task_artifact_evidence(root,record)
    return any((key,sha) in evidence for key,shas in approved.items() for sha in shas)

def update_task_artifacts(root,task_id,pointers,record_path=None,task_status="final"):
    record=load_task(root,task_id)
    timestamp=now()
    if record is None:
        # C7/C13: helper tasks live only on the shared board; keep their
        # content-addressed pointers there instead of inventing a task object.
        with file_lock(pathlib.Path(root)/"main"/"tasks.lock"):
            rows=read_task_board(root)
            for row in rows:
                if row.get("id")!=task_id:continue
                versions=row.get("artifact_versions") if isinstance(row.get("artifact_versions"),list) else []
                for pointer in pointers or []:
                    if not isinstance(pointer,dict) or not pointer.get("path") or not pointer.get("sha256"):continue
                    versions.append({"ts":timestamp,"path":pointer.get("path"),"sha256":pointer.get("sha256"),
                                     "size":pointer.get("size"),"stored":pointer.get("stored"),
                                     "stored_path":pointer.get("stored_path"),
                                     "content_addressed":bool(pointer.get("content_addressed")),
                                     "final_review":str(record_path) if record_path else None,
                                     "version":len(versions)+1})
                row["artifact_versions"]=versions
                latest={item["path"]:item for item in row.get("artifact_pointers") or []
                        if isinstance(item,dict) and item.get("path")}
                for pointer in pointers or []:
                    if isinstance(pointer,dict) and pointer.get("path"):latest[pointer["path"]]=pointer
                row["artifact_pointers"]=list(latest.values())
                row["outputs"]=[item.get("path") for item in row["artifact_pointers"] if item.get("path")]
                row["updated"]=timestamp
                _write_task_board(root,rows)
                return {"id":task_id,"artifact_pointers":row["artifact_pointers"],
                        "artifact_versions":versions}
        return None
    timestamp=now()
    versions=record.get("artifact_versions") if isinstance(record.get("artifact_versions"),list) else []
    for pointer in pointers or []:
        if not isinstance(pointer,dict) or not pointer.get("path") or not pointer.get("sha256"):continue
        versions.append({"ts":timestamp,"path":pointer.get("path"),"sha256":pointer.get("sha256"),
                         "size":pointer.get("size"),"stored":pointer.get("stored"),
                         "stored_path":pointer.get("stored_path"),
                         "content_addressed":bool(pointer.get("content_addressed")),
                         "final_review":str(record_path) if record_path else None,
                         "version":len(versions)+1})
    record["artifact_versions"]=versions
    latest={}
    for pointer in record.get("artifact_pointers") or []:
        if isinstance(pointer,dict) and pointer.get("path"):latest[pointer["path"]]=pointer
    for pointer in pointers or []:
        if isinstance(pointer,dict) and pointer.get("path"):latest[pointer["path"]]=pointer
    record["artifact_pointers"]=list(latest.values())
    record["status"]=task_status
    final_review=load_final_review_record(record_path) if record_path else None
    if isinstance(final_review,dict):
        record["final_review"]={"record":str(record_path),"ts":final_review.get("created") or timestamp,
                                "check_id":final_review.get("check_id"),"status":final_review.get("status")}
    save_task(root,record)
    append_task_history(root,task_id,"artifacts",pointers=[{"path":item.get("path"),"sha256":item.get("sha256"),
        "content_addressed":bool(item.get("content_addressed"))}
        for item in pointers or [] if isinstance(item,dict)],final_review=str(record_path) if record_path else None)
    # C13: main task records also appear on the shared board with pointers only.
    # source=artifact-chain keeps them out of C7's helper "landed outputs" list.
    with file_lock(pathlib.Path(root)/"main"/"tasks.lock"):
        rows=read_task_board(root)
        row=next((item for item in rows if item.get("id")==task_id),None)
        if row is None:
            definition=record.get("definition") if isinstance(record.get("definition"),dict) else {}
            row={"id":task_id,"status":"done","outputs":[],"claimant":None,
                 "task":definition.get("task"),"check_id":definition.get("check_id"),
                 "workspace":record.get("workspace"),"created":timestamp,
                 "claimed_at":timestamp,"completed_at":timestamp,"source":"artifact-chain"}
            rows.append(row)
        row["artifact_pointers"]=record["artifact_pointers"]
        row["artifact_versions"]=record["artifact_versions"]
        row["outputs"]=[item.get("path") for item in record["artifact_pointers"] if item.get("path")]
        row["updated"]=timestamp
        row["completed_at"]=row.get("completed_at") or timestamp
        _write_task_board(root,rows)
    return record

def load_final_review_record(path):
    if not path:return None
    try:data=read(pathlib.Path(path))
    except (OSError,ValueError):return None
    return data if isinstance(data,dict) else None

def finalize_task_record(root,task_id,record_path,pointers):
    record=update_task_artifacts(root,task_id,pointers,record_path=record_path,task_status="final")
    if record is None:return None
    event(root,"task_final",task_id=task_id,final_review=str(record_path),
          artifacts=len(pointers or []))
    run_task_callback(root,task_id,"final","final",result={"workspace":record.get("workspace")},
                      job=record.get("definition"))
    return record

def artifacts_view(root,task_id):
    record=load_task(root,task_id)
    versions=record.get("artifact_versions") if isinstance(record,dict) else None
    board_row=None
    for row in read_task_board(root):
        if row.get("id")==task_id:board_row=row;break
    if not isinstance(versions,list):
        versions=[]
        if isinstance(board_row,dict):
            for pointer in board_row.get("artifact_pointers") or []:
                if isinstance(pointer,dict):
                    versions.append({**pointer,"ts":board_row.get("completed_at"),"final_review":None})
    rows=[]
    by_path={}
    for item in versions:
        if not isinstance(item,dict):continue
        enriched=dict(item)
        current=None
        try:
            path=pathlib.Path(item.get("path") or "")
            if path.is_file():current=_file_sha256(path)
        except OSError:current=None
        enriched["current_sha256"]=current
        enriched["current_matches"]=bool(current and current==item.get("sha256"))
        stored=item.get("stored_path")
        if stored:
            try:
                stored_path=pathlib.Path(stored)
                enriched["stored_exists"]=stored_path.is_file()
                enriched["stored_valid"]=stored_path.is_file() and _file_sha256(stored_path)==item.get("sha256")
            except OSError:
                enriched["stored_exists"]=False;enriched["stored_valid"]=False
        rows.append(enriched)
        by_path.setdefault(item.get("path"),[]).append(enriched)
    return {"task_id":task_id,"found":bool(record or board_row),"versions":rows,
            "paths":by_path,"artifact_pointers":(record or {}).get("artifact_pointers")
                              or (board_row or {}).get("artifact_pointers") or []}

# C2: final-review record signatures (HMAC-SHA256) and the DPAPI key store.
#
# Canonical form: UTF-8 JSON of the record body with the top-level "signature"
# field removed, keys sorted at every nesting level (stable/fixed field order),
# separators (",", ":"), ensure_ascii=False.  The signature therefore covers
# every other field/value of the record, including the top-level key_id.
#
# Threat model (also printed by verify-review):
#   * 防误改: any change to the canonical record body that does not also
#     recompute the HMAC with the key named by key_id fails verification.
#     This is the C2 acceptance bar ("未重算 HMAC 的篡改").
#   * A malicious process running as the same Windows user can ask DPAPI to
#     decrypt the key, recompute the HMAC and rewrite the record.  DPAPI is
#     user-scoped, so this layer cannot defend against a same-user adversary.
#   * 防篡改需要 OS 级密钥隔离（独立账户/服务、TPM/CNG 不可导出密钥、远程
#     只追加日志），与 #17 同列远期；本期不声称提供该保证。
# ---------------------------------------------------------------------------
KEY_DIR_ENV="MULTI_SYS_KEY_DIR"
KEY_ID_ENV="MULTI_SYS_KEY_ID"
KEY_FILE_SUFFIX=".key"
KEY_ALG="HMAC-SHA256"
KEY_FORMAT_DPAPI="dpapi-v1"
KEY_FORMAT_PLAIN="plain-v1"  # only on non-Windows with an explicit MULTI_SYS_KEY_DIR
KEY_ENTROPY=b"multi-sys/final-review/hmac/v1"
KEY_ID_PATTERN=re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$")
THREAT_MODEL=("防误改：能检测任何改变规范化记录体（排序键/紧凑分隔/UTF-8）且未重算 HMAC 的改动。同一 Windows 用户下的恶意进程可解密 DPAPI 密钥并重算 HMAC，"
              "本层不防同用户敌手；防篡改需 OS 级密钥隔离（独立账户/服务、TPM/CNG 不可导出密钥、远程只追加日志），列远期。")

def key_store_dir():
    """%LOCALAPPDATA%\\multi-sys\\keys by default; MULTI_SYS_KEY_DIR only relocates it."""
    override=os.environ.get(KEY_DIR_ENV)
    if override:return pathlib.Path(override).expanduser()
    base=os.environ.get("LOCALAPPDATA") or str(pathlib.Path.home()/"AppData"/"Local")
    return pathlib.Path(base)/"multi-sys"/"keys"

def key_path(key_id):
    if not isinstance(key_id,str) or not KEY_ID_PATTERN.match(key_id):
        raise ValueError("invalid key_id: "+repr(key_id))
    return key_store_dir()/(key_id+KEY_FILE_SUFFIX)

def _assert_key_store_outside(root):
    root_text=os.path.normcase(str(pathlib.Path(root).resolve()))
    keys_text=os.path.normcase(str(key_store_dir().resolve()))
    if _path_within(keys_text,root_text):
        raise ValueError("C2 key store must live outside the project tree: "+keys_text)

def _dpapi_crypt(data, protect):
    """Standard-library-only DPAPI bridge (no pywin32)."""
    if os.name!="nt":raise RuntimeError("Windows DPAPI is unavailable on this platform")
    import ctypes.wintypes as wintypes
    class DataBlob(ctypes.Structure):
        _fields_=[("cbData",wintypes.DWORD),("pbData",ctypes.c_void_p)]
    crypt32=ctypes.WinDLL("crypt32",use_last_error=True)
    kernel32=ctypes.WinDLL("kernel32",use_last_error=True)
    blob_ptr=ctypes.POINTER(DataBlob)
    if protect:
        crypt32.CryptProtectData.argtypes=[blob_ptr,ctypes.c_wchar_p,blob_ptr,ctypes.c_void_p,ctypes.c_void_p,wintypes.DWORD,blob_ptr]
        crypt32.CryptProtectData.restype=wintypes.BOOL
    else:
        crypt32.CryptUnprotectData.argtypes=[blob_ptr,ctypes.POINTER(ctypes.c_wchar_p),blob_ptr,ctypes.c_void_p,ctypes.c_void_p,wintypes.DWORD,blob_ptr]
        crypt32.CryptUnprotectData.restype=wintypes.BOOL
    kernel32.LocalFree.argtypes=[ctypes.c_void_p];kernel32.LocalFree.restype=ctypes.c_void_p
    in_buf=(ctypes.c_ubyte*len(data)).from_buffer_copy(data)
    entropy_buf=(ctypes.c_ubyte*len(KEY_ENTROPY)).from_buffer_copy(KEY_ENTROPY)
    in_blob=DataBlob(len(data),ctypes.cast(in_buf,ctypes.c_void_p))
    entropy_blob=DataBlob(len(KEY_ENTROPY),ctypes.cast(entropy_buf,ctypes.c_void_p))
    out_blob=DataBlob()
    if protect:
        ok=crypt32.CryptProtectData(ctypes.byref(in_blob),"multi-sys final-review HMAC key",
                                    ctypes.byref(entropy_blob),None,None,0x1,ctypes.byref(out_blob))
    else:
        ok=crypt32.CryptUnprotectData(ctypes.byref(in_blob),None,ctypes.byref(entropy_blob),
                                      None,None,0x1,ctypes.byref(out_blob))
    if not ok:raise OSError(ctypes.get_last_error(),"CryptProtectData/CryptUnprotectData failed")
    try:return ctypes.string_at(out_blob.pbData,out_blob.cbData)
    finally:kernel32.LocalFree(out_blob.pbData)

def _protect_key_material(material):
    # DPAPI is the production path.  The plain fallback exists only for an
    # explicit, non-Windows MULTI_SYS_KEY_DIR (e.g. a CI sandbox); it is never
    # selected on Windows.
    if os.name=="nt":return KEY_FORMAT_DPAPI,_dpapi_crypt(material,True)
    if not os.environ.get(KEY_DIR_ENV):
        raise RuntimeError("DPAPI key storage requires Windows; set MULTI_SYS_KEY_DIR to an explicit path for the fallback")
    return KEY_FORMAT_PLAIN,material

def _unprotect_key_material(fmt,payload):
    if fmt==KEY_FORMAT_DPAPI:
        if os.name!="nt":raise RuntimeError("DPAPI key file cannot be read on this platform")
        return _dpapi_crypt(payload,False)
    if fmt==KEY_FORMAT_PLAIN:
        if os.name=="nt":raise ValueError("refusing plaintext key material on Windows")
        return payload
    raise ValueError("unknown key format: "+repr(fmt))

def new_key(key_id=None):
    """Generate a fresh 32-byte HMAC key; rotation keeps old key files for old records."""
    if key_id is None:
        stamp=datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
        for _ in range(32):
            key_id="k-"+stamp+"-"+secrets.token_hex(4)
            if not key_path(key_id).exists():break
        else:raise RuntimeError("could not allocate a unique key_id")
    path=key_path(key_id)
    if path.exists():
        raise ValueError("key_id already exists: "+key_id+" (rotation creates a new key_id and preserves old key files)")
    fmt,payload=_protect_key_material(secrets.token_bytes(32))
    wrapper={"format":fmt,"key_id":key_id,
             "created":datetime.datetime.now().isoformat(timespec="microseconds"),
             "protected":base64.b64encode(payload).decode("ascii")}
    write(path,wrapper)
    try:os.chmod(path,0o600)
    except OSError:pass
    return {"key_id":key_id,"path":str(path),"format":fmt,"created":wrapper["created"]}

def _key_metadata(path):
    wrapper=read(path)
    if not isinstance(wrapper,dict):raise ValueError("invalid key file")
    key_id=wrapper.get("key_id") or path.stem
    if key_id!=path.stem:raise ValueError("key file name/key_id mismatch")
    created=wrapper.get("created") or datetime.datetime.fromtimestamp(path.stat().st_mtime).isoformat(timespec="seconds")
    return {"key_id":key_id,"path":str(path),"created":created,"format":wrapper.get("format"),
            "mtime_ns":path.stat().st_mtime_ns}

def list_keys():
    folder=key_store_dir()
    if not folder.is_dir():return []
    items=[]
    for path in folder.glob("*"+KEY_FILE_SUFFIX):
        try:items.append(_key_metadata(path))
        except (OSError,ValueError,TypeError):continue
    return sorted(items,key=lambda item:(str(item.get("created") or ""),item.get("mtime_ns",0),item["key_id"]))

def current_key_id():
    pinned=os.environ.get(KEY_ID_ENV)
    if pinned:
        if not key_path(pinned).is_file():raise ValueError("MULTI_SYS_KEY_ID points to a missing key file: "+pinned)
        return pinned
    items=list_keys()
    return items[-1]["key_id"] if items else None

def signing_key_id():
    key_id=current_key_id()
    if key_id:return key_id
    return new_key()["key_id"]

def load_key(key_id):
    path=key_path(key_id)
    if not path.is_file():raise FileNotFoundError("key file not found for key_id "+repr(key_id)+": "+str(path))
    wrapper=read(path)
    if not isinstance(wrapper,dict):raise ValueError("invalid key file")
    if wrapper.get("key_id") not in (None,key_id):raise ValueError("key file key_id mismatch")
    encoded=wrapper.get("protected")
    if not isinstance(encoded,str) or not encoded:raise ValueError("key file has no protected material")
    try:payload=base64.b64decode(encoded,validate=True)
    except (ValueError,TypeError) as exc:raise ValueError("key file protected material is not valid base64") from exc
    material=_unprotect_key_material(wrapper.get("format"),payload)
    if len(material)<32:raise ValueError("key material is too short")
    return material

def canonical_review_bytes(record):
    """Stable canonical form: signature excluded, keys sorted, UTF-8, no ASCII escaping."""
    body={key:value for key,value in record.items() if key!="signature"}
    return json.dumps(body,ensure_ascii=False,sort_keys=True,separators=(",",":")).encode("utf-8")

def sign_final_review_record(record,key_id=None):
    key_id=key_id or signing_key_id()
    record["key_id"]=key_id
    value=hmac.new(load_key(key_id),canonical_review_bytes(record),hashlib.sha256).hexdigest()
    record["signature"]={"alg":KEY_ALG,"key_id":key_id,"value":value,
                         "canonical":"json/utf-8/sort-keys/separators=(',',':')/ensure_ascii=False",
                         "signed_body":"all top-level fields except 'signature'"}
    return record

def verify_record_signature(record):
    if not isinstance(record,dict):
        return {"present":False,"valid":False,"alg":None,"key_id":None,
                "reason":"record is not a JSON object"}
    signature=record.get("signature")
    report={"present":isinstance(signature,dict),"valid":False,"alg":None,"key_id":None,
            "reason":None}
    if not isinstance(signature,dict):
        report["reason"]="missing signature (legacy or stripped record); cannot authenticate"
        return report
    report["alg"]=signature.get("alg");report["key_id"]=signature.get("key_id")
    key_id=signature.get("key_id") or record.get("key_id")
    if signature.get("alg")!=KEY_ALG:
        report["reason"]="unsupported signature algorithm: "+repr(signature.get("alg"));return report
    if not key_id:
        report["reason"]="signature has no key_id";return report
    if record.get("key_id") not in (None,key_id):
        report["reason"]="record key_id does not match signature key_id";return report
    expected=signature.get("value")
    if not isinstance(expected,str) or not expected:
        report["reason"]="signature value is missing";return report
    try:key=load_key(key_id)
    except (OSError,ValueError,RuntimeError) as exc:
        report["reason"]="cannot load key "+repr(key_id)+": "+str(exc);report["error"]="key_unavailable";return report
    actual=hmac.new(key,canonical_review_bytes(record),hashlib.sha256).hexdigest()
    if hmac.compare_digest(actual,expected):
        report["valid"]=True;report["reason"]="HMAC-SHA256 matches"
    else:
        report["reason"]="HMAC-SHA256 mismatch: record body was modified without recomputing the signature"
    return report

def final_review(root, paths, check_id, *, quorum_checkers=None):
    root=pathlib.Path(root)
    _assert_key_store_outside(root)
    before=artifact_snapshot(root,paths)
    if not before or any(x.get("error") or x.get("size")==0 for x in before):
        raise ValueError("every final artifact must exist and be nonempty")
    # C3: cheap gates first.  In enforce mode a final artifact whose owning task
    # result lacks a check-level stamp is refused before any checker cost.
    gate_mode=_gate_mode(root)
    before_hashes=_artifact_hash_map(before)
    matched=_final_review_task_records(root,before)
    # C3: report final artifacts with no hash-equal current task result.  They
    # stay reviewable, but they cannot be promoted or (in enforce mode) counted
    # as stamped provenance.
    covered_paths=_final_review_matched_paths(matched,before)
    unmatched=[{"path":item.get("path"),"sha256":item.get("sha256")}
               for item in before if _artifact_key(item) not in covered_paths]
    # C10: only artifacts owned by explicit risk=high task results enter quorum.
    high_risk=_final_review_high_risk(matched)
    blocked=[]
    executed=[]
    for record_path,data in matched:
        stamp=data.get("verified_by") if data.get("verified_by") in VERIFICATION_STAMPS else "none"
        if gate_mode=="enforce" and stamp not in CHECK_LEVEL_STAMPS:
            blocked.append({"result":str(record_path),"workspace":data.get("workspace"),"verified_by":stamp})
        for item in data.get("executed") or []:
            if isinstance(item,dict) and item not in executed:executed.append(item)
    gate={"mode":gate_mode,"enforced":gate_mode=="enforce","matched_results":len(matched),
          "blocked":blocked,
          "matched_artifacts":sum(1 for item in before if _artifact_key(item) in covered_paths),
          "unmatched":unmatched,"unmatched_count":len(unmatched)}
    if unmatched:
        event(root,"final_review_provenance_unmatched",mode=gate_mode,artifacts=unmatched)
    # C3 fail closed: in enforce mode a final artifact without a hash-equal
    # current task result has no owning check-level stamp, so the whole review
    # is blocked before any checker cost instead of being approved without
    # provenance.  Observe mode keeps the legacy review path and reports the
    # unmatched statistics through gate.unmatched / gate.unmatched_count.
    if gate_mode=="enforce" and unmatched:
        for item in unmatched:
            blocked.append({"path":item.get("path"),"sha256":item.get("sha256"),
                            "reason":"no_hash_equal_task_result"})
        gate["blocked"]=blocked
    target=root/"main"/"final-reviews"/(datetime.datetime.now().strftime("%Y%m%d-%H%M%S")+"-"+uuid.uuid4().hex[:8]+".json")
    if blocked:
        block_reasons=[]
        if any(isinstance(item,dict) and "verified_by" in item for item in blocked):
            block_reasons.append("matched task results lack a check-level verification stamp")
        if any(isinstance(item,dict) and item.get("reason")=="no_hash_equal_task_result" for item in blocked):
            block_reasons.append("unmatched final artifacts have no hash-equal current task result")
        record={"created":now(),"check_id":check_id,"artifacts":before,"before":before,
                "status":"gate_blocked","verified_by":"none","executed":executed,"gate":gate,
                "reason":"enforce gate: "+"; ".join(block_reasons)}
        sign_final_review_record(record)
        write(target,record);event(root,"final_review",record=str(target),status=record["status"])
        append_entry(root,"final",label=f"final:{target.stem}",summary={"status":record["status"],
                     "check_id":check_id,"artifact_count":len(before),"stored":0},
                     artifacts=before,data={"record":str(target)})
        event(root,"verification_gate_blocked",stage="final_review",mode=gate_mode,blocked=blocked)
        print(json.dumps({"record":str(target),"threat_model":THREAT_MODEL,**record},ensure_ascii=False,indent=2))
        return 1
    request=("Review the FINAL INTEGRATED artifacts for correctness and consistency against the project goal, "
             "checkpoint, and relevant task acceptance criteria. Inspect actual artifacts, including units, formulas, "
             "cross-section consistency, and references where applicable. Explicitly report unresolved issues. "
             "Artifact paths and initial SHA-256: "+json.dumps(before,ensure_ascii=False))
    review=check(root,request,"deepseek-official","deepseek-flash",check_id,timeout_seconds=180)
    # C10: optional extra checkers for high-risk integrated artifacts.
    quorum=None
    if high_risk and (quorum_checkers is not None or os.environ.get("ADMS_FINAL_QUORUM") in ("2","3")):
        quorum=final_review_quorum(root,request,check_id,before,review,quorum_checkers)
    after=artifact_snapshot(root,paths)
    fresh=before==after
    verdict=review.get("verdict") if isinstance(review,dict) and isinstance(review.get("verdict"),dict) else {}
    approved=bool(fresh and isinstance(review,dict) and review.get("valid") and effective_approval(verdict))
    if quorum and quorum.get("blocking"):approved=False
    if not fresh:status="changed_during_review"
    elif approved:status="approved"
    else:status="not_approved"
    # C13: approved artifacts are copied into main/artifacts/<sha256>/ before the
    # final record is signed.  Task records receive pointers only; a second
    # version of the same path gets a different hash directory and never
    # overwrites the first.
    artifact_store=[];task_pointer_map={};task_match_ids={};artifact_store_failures=[]
    if approved:
        try:artifact_store=store_final_artifacts(root,after)
        except Exception as exc:
            artifact_store=[{"error":str(exc),"content_addressed":False}]
        # C13 fail closed: an approval is only valid when every approved byte is
        # actually present under main/artifacts/<sha256>/ and verifies.
        for pointer in artifact_store:
            stored=pointer.get("stored_path")
            stored_ok=False
            if isinstance(stored,str) and stored:
                candidate=pathlib.Path(stored)
                try:stored_ok=candidate.is_file() and _file_sha256(candidate)==pointer.get("sha256")
                except OSError:stored_ok=False
            if (pointer.get("error") or not pointer.get("content_addressed") or not stored_ok):
                artifact_store_failures.append(pointer)
        if artifact_store_failures:
            approved=False;status="artifact_store_failed"
            task_pointer_map={};task_match_ids={}
        else:
            # C3/C13: re-hash the final artifacts immediately before promotion.
            # The reviewed bytes must still be the bytes on disk; a modified
            # artifact fails the whole approval closed instead of pointing the
            # task at different content.
            promotion_failures=_final_review_promotion_checks(before)
            if promotion_failures:
                artifact_store_failures.extend(promotion_failures)
                approved=False;status="artifact_store_failed"
                task_pointer_map={};task_match_ids={}
            for record_path,data in matched:
                if promotion_failures:break
                task_id=find_task_id_for_result(root,data)
                if task_id and not _task_owns_result(root,task_id,data):
                    # Same workspace/output path but no hash or execution link:
                    # never rewrite a historical task record.
                    event(root,"final_review_task_unowned",task_id=task_id,result=str(record_path))
                    task_id=None
                if not task_id:continue
                approved_hashes=_artifact_hash_map(data.get("approved_artifacts"))
                subset=[]
                for pointer in artifact_store:
                    key=_artifact_key(pointer)
                    sha=pointer.get("sha256") if isinstance(pointer,dict) else None
                    sha=sha.lower() if isinstance(sha,str) else None
                    if (key in approved_hashes and sha in approved_hashes[key]
                            and key in before_hashes and sha in before_hashes[key]):
                        subset.append(pointer)
                if not subset:
                    artifact_store_failures.append({"stage":"promotion",
                        "reason":"no_hash_matched_pointer","result":str(record_path),
                        "task_id":task_id,"approved_artifacts":data.get("approved_artifacts")})
                    continue
                task_pointer_map[task_id]=subset
                task_match_ids[str(record_path)]=task_id
            if artifact_store_failures:
                # A provenance failure is not a partial success: withdraw the
                # whole approval and every pointer that has not been written yet.
                approved=False;status="artifact_store_failed"
                task_pointer_map={};task_match_ids={}
    record={"created":now(),"check_id":check_id,"artifacts":after,"before":before,"review":review,
            "status":status,"verified_by":"final" if approved else "none",
            "executed":executed,"gate":gate,
            "artifact_store":artifact_store,
            "artifact_store_failures":artifact_store_failures,
            "artifact_pointers":[{"path":pointer.get("path"),"sha256":pointer.get("sha256"),
                                  "stored":pointer.get("stored"),
                                  "content_addressed":bool(pointer.get("content_addressed"))}
                                 for pointer in artifact_store],
            "task_artifact_pointers":{task_id:[{"path":pointer.get("path"),"sha256":pointer.get("sha256"),
                                                "stored":pointer.get("stored"),
                                                "content_addressed":bool(pointer.get("content_addressed"))}
                                               for pointer in pointers]
                                      for task_id,pointers in task_pointer_map.items()}}
    if quorum:
        # C10: the aggregated quorum record is embedded in the signed record and
        # also written next to it under final-reviews/quorum/ for inspection.
        record["quorum"]=quorum
        record["feedback"]=quorum.get("feedback","")
        record["high_risk_tasks"]=high_risk
        try:
            quorum_path=target.parent/"quorum"/(target.stem+".json")
            write(quorum_path,quorum)
            record["quorum_record"]=str(quorum_path)
        except OSError as exc:
            event(root,"final_review_quorum_write_failed",error=str(exc),check_id=check_id)
    sign_final_review_record(record)
    if approved:
        # C3: final-review approval promotes every owning task result to "final".
        # Re-hash the exact bytes being pointed at one last time; a result whose
        # artifact changed after the approval check is left byte-identical.
        for record_path,data in matched:
            task_id=task_match_ids.get(str(record_path))
            # C3/C13: only a result with an owning task may be promoted.  A
            # hash-equal but unowned historical result is skipped here without
            # touching any of its fields; otherwise every matched result would
            # get verified_by=final even though no task pointer was created.
            if not task_id:
                continue
            pointers=task_pointer_map.get(task_id) or []
            drifted=_final_review_pointer_drift(pointers,before_hashes)
            if drifted:
                event(root,"final_review_promotion_skipped",result=str(record_path),
                      reason="artifact_changed_before_write",
                      paths=[pointer.get("path") for pointer in drifted])
                continue
            data["verified_by"]="final"
            data["final_review"]={"record":str(target),"ts":now(),"check_id":check_id}
            if task_id:
                data["artifact_pointers"]=[{"path":pointer.get("path"),"sha256":pointer.get("sha256"),
                                            "stored":pointer.get("stored"),
                                            "content_addressed":bool(pointer.get("content_addressed"))}
                                           for pointer in pointers]
                data["final_review"]["artifact_pointers"]=data["artifact_pointers"]
            try:write(record_path,data)
            except OSError:pass
    write(target,record);event(root,"final_review",record=str(target),status=record["status"])
    if quorum:
        event(root,"final_review_quorum",record=str(target),check_id=check_id,risk="high",
              checkers=quorum["counts"]["checkers"],valid=quorum["counts"]["valid"],
              added=quorum["added_checkers"],confirmed=quorum["blocking"],
              advisory=quorum["advisory"],status=quorum["status"])
    if approved:
        for task_id,pointers in task_pointer_map.items():
            try:finalize_task_record(root,task_id,target,pointers)
            except Exception as exc:event(root,"task_final_failed",task_id=task_id,error=str(exc))
    stored_count=sum(1 for pointer in artifact_store
                     if isinstance(pointer,dict) and pointer.get("content_addressed") is True
                     and not pointer.get("error")
                     and isinstance(pointer.get("stored_path"),str) and pointer.get("stored_path")
                     and pathlib.Path(pointer["stored_path"]).is_file())
    summary={"status":record["status"],
             "check_id":check_id,"artifact_count":len(after),"stored":stored_count,
             "store_failures":len(artifact_store_failures),"tasks":sorted(task_pointer_map)}
    if quorum:
        summary["quorum_status"]=quorum.get("status")
        summary["quorum_confirmed"]=len(quorum.get("blocking") or [])
    append_entry(root,"final",label=f"final:{target.stem}",summary=summary,
                 artifacts=after if approved else before,
                 data={"record":str(target),"artifact_pointers":record["artifact_pointers"]})
    print(json.dumps({"record":str(target),"threat_model":THREAT_MODEL,**record},ensure_ascii=False,indent=2))
    return 0 if record["status"]=="approved" else 1

def verify_final_review(root, record_path):
    root=pathlib.Path(root)
    _assert_key_store_outside(root)
    try:record=read(record_path)
    except (OSError,ValueError) as exc:
        print(json.dumps({"valid":False,"record":str(record_path),
                          "error":"cannot read record: "+str(exc),
                          "threat_model":THREAT_MODEL},ensure_ascii=False,indent=2));return 1
    if not isinstance(record,dict):
        print(json.dumps({"valid":False,"record":str(record_path),
                          "error":"record is not a JSON object",
                          "threat_model":THREAT_MODEL},ensure_ascii=False,indent=2));return 1
    signature=verify_record_signature(record)
    recorded=record.get("artifacts")
    if isinstance(recorded,list):
        current=artifact_snapshot(root,[x["path"] for x in recorded if isinstance(x,dict) and x.get("path")])
        artifacts_ok=current==recorded
    else:
        current=[];artifacts_ok=False
    status=record.get("status")
    valid=status=="approved" and artifacts_ok and signature["valid"]
    print(json.dumps({"valid":valid,"record":str(record_path),"status":status,
                      "key_id":record.get("key_id"),"signature":signature,
                      "artifact_integrity":artifacts_ok,
                      "threat_model":THREAT_MODEL,"current":current},ensure_ascii=False,indent=2))
    return 0 if valid else 1

def _check_with_metadata(root, task, provider, model, check_id, **metadata):
    """Call check() with B3 metadata only when its real signature accepts it.

    Older/third-party check replacements (including the test doubles) keep the
    five positional arguments they were written for, so this stays compatible
    while the real checker receives the session key and evidence summary.
    """
    try:parameters=inspect.signature(check).parameters
    except (TypeError,ValueError):parameters={}
    kwargs={key:value for key,value in metadata.items() if key in parameters}
    return check(root,task,provider,model,check_id,**kwargs)

def _helper_inherited_job(job, check_id, task):
    """B7: a helper explicitly inherits the original job's routing and timeouts."""
    helper={"task":task,
            "provider":job.get("provider","deepseek-official"),
            "model":job.get("model","deepseek-flash"),
            "check_id":check_id}
    for field in ("timeout_seconds","stall_seconds","stall_action","retry_attempts","delivery",
                  "kind","callback","adapter"):
        if job.get(field) is not None:helper[field]=job[field]
    return helper

def _helper_review_outcome(subreview):
    """B7: classify a helper checker response; invalid/rejected reviews degrade.

    A returned-but-invalid review (for example a checker parse/baseline
    failure) is an audit anomaly even though check() did not raise, so it must
    be recorded as a failed helper instead of completed.
    """
    if not isinstance(subreview,dict):
        return "review_failed","helper review invalid: checker returned no review object"
    verdict=subreview.get("verdict")
    if subreview.get("valid") is not True:
        detail=(subreview.get("parse_error") or
                (verdict.get("reason") if isinstance(verdict,dict) else None) or
                "checker returned an invalid review")
        return "review_failed","helper review invalid: "+str(detail)
    if not isinstance(verdict,dict):
        return "review_failed","helper review invalid: checker verdict is not an object"
    approved=verdict.get("approved")
    if not isinstance(approved,bool):
        return "review_failed","helper review invalid: checker verdict lacks boolean approved"
    if not approved:
        detail=verdict.get("reason") or verdict.get("guidance") or "checker rejected the helper contribution"
        return "review_rejected","helper review rejected: "+str(detail)
    return "completed",None

def helper_plan(root, job, attempts, review, check_id):
    name=f"check-agent-{check_id}"
    task=("The same assigned task failed two reviews. Propose focused helper tasks based on the original assignment, "
          "review history and latest guidance. Helpers should create their contributions only in their own workspaces; "
          "the original worker will integrate them. Original assignment: "+json.dumps(job,ensure_ascii=False)+
          "\nReview history: "+json.dumps(attempts,ensure_ascii=False)+
          "\nLatest verdict: "+json.dumps(review["verdict"],ensure_ascii=False))
    # B7: the planner always starts a fresh, independent session.  It must not
    # resume the checker's session carried by ``review``.
    try:plan=run_one(root,{"task":task},name,"planner")
    except Exception as exc:
        return {"status":"plan_failed","execution":None,"helpers":[],
                "error":str(exc),"planner_session_reused":False}
    text=plan.get("final","").strip()
    if text.startswith("```"):text=text.split("\n",1)[1].rsplit("```",1)[0].strip()
    try:
        tasks=json.loads(text)["tasks"]
        if plan.get("status")!="completed" or not isinstance(tasks,list) or not 2<=len(tasks)<=3:
            raise ValueError("expected two or three tasks")
        if any(not isinstance(x,dict) or not isinstance(x.get("task"),str) or not x["task"].strip() for x in tasks):
            raise ValueError("each helper needs a task")
    except (ValueError,KeyError,TypeError,IndexError):
        return {"status":"plan_failed","execution":plan.get("execution"),"helpers":[],
                "planner_session_id":plan.get("session_id"),"planner_session_reused":False}
    with project_lock(root):
        counter=root/name/"subc-counter.json"
        next_id=read(counter)["next"] if counter.exists() else 1
        allocated=[]
        for item in tasks:
            while (root/f"subc-{check_id}-{next_id}").exists():next_id+=1
            subc=f"subc-{check_id}-{next_id}";next_id+=1
            (root/subc).mkdir(exist_ok=False);allocated.append((subc,item))
        write(counter,{"next":next_id})
    event(root,"helpers_planned",checker=name,plan=plan["execution"],assignments=allocated)
    # C7: every extracted helper task is also a row on the shared board.  A
    # board write failure degrades the helpers, never the main review loop.
    try:
        create_board_tasks(root,[{"id":subc,"task":item["task"],"check_id":check_id,"workspace":subc}
                                 for subc,item in allocated])
    except Exception as exc:
        event(root,"helpers_board_failed",checker=name,plan=plan["execution"],error=str(exc))
    # C7: one turn event per helper orders the atomic claims (so startup and the
    # legacy observed order stay deterministic) without serializing run_one:
    # after claiming, the helper immediately releases the next turn and works
    # concurrently with its peers.
    claim_turns=[threading.Event() for _ in range(len(allocated)+1)]
    if claim_turns:claim_turns[0].set()
    def execute(indexed):
        index,pair=indexed
        claim_turns[index].wait()
        subc,item=pair
        helper_job=_helper_inherited_job(job,check_id,item["task"])
        record={"workspace":subc,"task":item["task"],"status":"pending",
                "provider":helper_job.get("provider"),"model":helper_job.get("model"),
                "check_id":check_id}
        def release_next():
            if index+1<len(claim_turns):claim_turns[index+1].set()
        # C7: the subc execution itself claims its own board row under the file
        # lock; a row already taken by another claimant fails only this helper.
        try:claimed=claim_board_task(root,subc,subc)
        except Exception as exc:
            release_next()
            record.update(status="board_claim_failed",reason="shared task board claim failed: "+str(exc),
                          error="shared task board claim failed: "+str(exc))
            return record
        if claimed is None:
            release_next()
            record.update(status="board_claim_failed",reason="shared task board claim failed (row is not open)",
                          error="shared task board claim failed (row is not open)")
            return record
        release_next()
        for field in ("timeout_seconds","stall_seconds","stall_action","retry_attempts","delivery"):
            if field in helper_job:record[field]=helper_job[field]
        scoped=("Complete only the following helper task. Put your work and any proposed changes in your own workspace; "
                "do not alter the shared project or another agent's workspace. The original worker will integrate reviewed contributions.\n"
                "Original assignment: "+json.dumps(job,ensure_ascii=False)+"\nYour helper task: "+item["task"])
        helper_job=dict(helper_job,task=scoped)
        try:
            result=run_one(root,helper_job,subc)
            record["execution"]=result.get("execution")
            record["session_id"]=result.get("session_id")
            if result.get("status")=="completed":
                try:
                    helper_outputs=workspace_evidence_paths(root/subc)
                    evidence=review_evidence(root,{"task":item["task"],"outputs":helper_outputs},result)
                    req=("Review this helper's contribution against its assigned task, inspect the actual files and evidence, "
                         "and give feedback if inadequate. Helper task: "+item["task"]+
                         "\nEvidence summary: "+json.dumps(evidence,ensure_ascii=False))
                    subreview=_check_with_metadata(root,req,"deepseek-official","deepseek-flash",check_id,
                        session_key="helper-"+_text_sha256(item["task"])[:16],evidence=evidence,
                        assignment=item["task"],kind=normalize_kind(job.get("kind")))
                    execution=subreview.get("execution") if isinstance(subreview,dict) else None
                    verdict=subreview.get("verdict") if isinstance(subreview,dict) else None
                    approved=verdict.get("approved") if isinstance(verdict,dict) else None
                    review_record={"execution":execution,
                                   "valid":subreview.get("valid") if isinstance(subreview,dict) else False,
                                   "approved":approved}
                    status,reason=_helper_review_outcome(subreview)
                    result["review"]=dict(review_record)
                    if reason:result["review"]["error"]=reason
                    write(pathlib.Path(result["execution"])/"result.json",result)
                    if status=="completed":
                        record.update(status="completed",review=review_record)
                        # C7: write the landed outputs back to the shared board.
                        try:
                            completed=complete_board_task(root,subc,helper_outputs,claimant=subc,
                                                          execution=result.get("execution"))
                            record["board"]={"id":subc,"status":(completed or {}).get("status"),
                                             "outputs":(completed or {}).get("outputs") or helper_outputs}
                        except Exception as exc:
                            record["board"]={"id":subc,"status":"write_failed","outputs":helper_outputs,
                                             "error":str(exc)}
                    else:
                        # Invalid or rejected helper reviews are helper-local
                        # degradation: helpers.json records the reason and the
                        # other helpers/main review loop continue.
                        record.update(status=status,error=reason,reason=reason,review=review_record)
                except Exception as exc:
                    # One helper's review failure must not abort the other helpers.
                    record.update(status="review_failed",error=str(exc),
                                  reason="helper review failed: "+str(exc))
                    result.setdefault("review",{})["error"]=str(exc)
                    if result.get("execution"):write(pathlib.Path(result["execution"])/"result.json",result)
            else:
                record.update(status="failed",reason="helper execution "+str(result.get("status","failed")),
                              error=result.get("error"))
        except Exception as exc:
            record.update(status="failed",error=str(exc),reason="helper execution raised: "+str(exc))
        if record.get("status")!="completed":
            # C7: unlanded helpers return to open so a later claimant can retry;
            # the failure reason stays on the row for audit.
            try:release_board_task(root,subc,claimant=subc,
                                   reason=record.get("reason") or record.get("error"))
            except Exception:pass
        return record
    # B7: restore baseline concurrency (ThreadPoolExecutor/pool.map); each subc
    # claims its own row inside execute, and map() preserves allocation/result
    # order for the original worker's integration list.
    if allocated:
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(allocated)) as pool:
            helpers=list(pool.map(execute,enumerate(allocated)))
    else:
        helpers=[]
    failed=[item for item in helpers if item.get("status")!="completed"]
    helper_ids={subc for subc,_ in allocated}
    report={"status":"completed","execution":plan["execution"],"helpers":helpers,
            "degraded":bool(failed),"failed_helpers":[item["workspace"] for item in failed],
            "planner_session_id":plan.get("session_id"),"planner_session_reused":False,
            "planner_session_independent":True,
            "inherited":{"provider":job.get("provider","deepseek-official"),
                         "model":job.get("model","deepseek-flash"),"check_id":check_id,
                         "timeout_seconds":job.get("timeout_seconds"),
                         "stall_seconds":job.get("stall_seconds")},
            "board":[{"id":row["id"],"status":row.get("status"),"outputs":row.get("outputs",[])}
                     for row in read_task_board(root) if row.get("id") in helper_ids],
            "landed_outputs":board_landed_outputs(root,helper_ids)}
    write(pathlib.Path(plan["execution"])/"helpers.json",report)
    event(root,"helpers_finished",checker=name,plan=plan["execution"],
          helpers=[h["workspace"] for h in helpers],degraded=report["degraded"],
          failed=report["failed_helpers"])
    return report

def review_loop(root, job, initial, checker_provider, checker_model, max_revisions, all_outputs=None, document=None):
    """Review against the original assignment, resuming the same worker when rejected.

    C1: findings are fingerprinted per task and persisted in findings-state.json;
    from the second review round the revision feedback only carries new findings
    (and asks to fix every location of a same-class finding).  Pre-existing
    upstream findings are recorded but do not count as failures.
    C9: deterministic checks precede model review. High-risk jobs may request
    a second fresh session whose findings are unioned into the feedback.
    C3: passes raise result.json verified_by (none -> checks -> checker -> final)
    and real check commands are recorded in result.json executed.
    """
    current=initial
    resume=job.get("_review_resume") or {}
    attempts=list(resume.get("attempts",[]))
    start_revision=resume.get("revision",0)
    name=pathlib.Path(initial["workspace"]).name
    check_id=job.get("check_id",1)
    session_key=_job_session_key(job)
    task_key=job.get("_task_id") or session_key
    risk=normalize_risk(job.get("risk"))
    current.setdefault("verified_by","none")
    if current.get("verified_by") not in VERIFICATION_STAMPS:current["verified_by"]="none"
    if not isinstance(current.get("executed"),list):current["executed"]=[]
    current["risk"]=risk
    current["verification_order"]="checks->checker"
    # C1: constrain rule-id recognition to the A14 REVIEW.md baseline when it exists.
    try:
        baseline=load_review_baseline(root,record=False)
        baseline_rule_ids=[item for item in baseline.get("rule_ids") or [] if isinstance(item,str)]
    except (OSError,ValueError):
        baseline_rule_ids=[]
    review_stages=list(resume.get("stages",[]))
    checker_calls_total=resume.get("calls",0)
    review_mode=job.get("review_mode","model")
    checker_timeout=job.get("checker_timeout_seconds",{"low":120,"mid":180,"high":300}[risk])
    outcome="revision_limit"
    pipeline=None
    context=_current_run_context()
    if job.get("hub_review"):
        bridge_root=os.environ.get("MULTI_HUB_REVIEW_HOME")
        if not bridge_root:
            raise ValueError("Hub task review requires the Hub ADMS bridge")
        if bridge_root not in sys.path:
            sys.path.insert(0,bridge_root)
        from multi_hub.task_review import TaskReview
        pipeline=TaskReview(job,root,progress)
    revisions=itertools.count(start_revision) if pipeline else range(start_revision,max_revisions+1)
    for revision in revisions:
        # C9/C3: a run_one revision returns a fresh result dict, so re-attach the
        # risk plan and cheap-first order on every round (not only before the loop).
        current["risk"]=risk
        current["verification_order"]="checks->checker"
        current["cheap_checks_first"]=CHEAP_CHECKS_FIRST
        if checker_calls_total:current["checker_calls"]=checker_calls_total
        if current.get("status")=="queued":
            outcome="queued";break
        if current.get("status")!="completed":
            outcome="worker_failed"
            break
        # C9: cheap first.  The deterministic checks stage always precedes any
        # model checker session; the order is recorded for audit.
        restored_local=resume.get("local") if revision==start_revision else None
        pre_check_files=artifact_snapshot(root,job.get("outputs") or []) if not restored_local else None
        local=restored_local or local_output_review(root,job,check_id,all_outputs=all_outputs)
        if not restored_local:
            _extend_executed(current,_local_executed(local))
        local_verdict=local.get("verdict") if isinstance(local,dict) and isinstance(local.get("verdict"),dict) else {}
        reviewed_files=artifact_snapshot(root,job.get("outputs") or [])
        check_changed=bool(not restored_local and pre_check_files is not None and pre_check_files!=reviewed_files)
        checks_approved=bool(local and effective_approval(local_verdict) and not check_changed)
        if check_changed:
            current["artifact_changed_during_checks"]=True
        if not restored_local:
            review_stages.append({"stage":"checks","revision":revision,"ts":now(),
                                  "executed":bool(local),"approved":checks_approved,
                                  "artifact_changed":check_changed,
                                  "execution":(local or {}).get("execution")})
        saved_reviews=dict(resume.get("reviews") or {}) if revision==start_revision else {}
        if not check_changed:
            save_pending_review(root,job,current,revision,attempts,local,review_stages,
                                checker_calls_total,reviews=saved_reviews,outputs=reviewed_files)
        checker_reviews=[]
        if check_changed:
            review={"execution":(local or {}).get("execution"),"valid":True,
                    "verdict":{"approved":False,
                               "reason":"declared outputs changed during deterministic checks",
                               "issues":["declared outputs changed during deterministic checks; refusing to certify mutated artifacts"]}}
        elif pipeline:
            evidence=review_evidence(root,job,current,local,artifacts=reviewed_files)
            review=saved_reviews.get("hub-primary")
            if review is None:
                if context:
                    context.budget.wait_for_capacity(job=job,workspace=name,role="checker")
                review=pipeline.review(current,evidence,revision)
                if context:
                    append_unified_event(root,{"event":"hub_model_usage","role":"checker","run_id":context.run_id,
                                               "dispatch":context.dispatch,"workspace":name,
                                               "token_usage":review.get("usage")})
                checker_calls_total+=1
                if review.get("valid"):
                    saved_reviews["hub-primary"]=review
                    save_pending_review(root,job,current,revision,attempts,local,review_stages,
                                        checker_calls_total,reviews=saved_reviews,outputs=reviewed_files)
            checker_reviews.append(review)
            notes=current.setdefault("hub_plan_notes",[])
            for note in review.get("plan_notes",[]):
                if note not in notes:
                    notes.append(note)
            stage_rec={"stage":"checker","revision":revision,"ts":now(),
                       "approved":bool(checks_approved and review.get("valid") and review["verdict"].get("approved")),
                       "route":review["route"],"execution":review["execution"]}
            for opt_key in ("requested_route","effective_model","effective_effort","model_mismatch"):
                if opt_key in review and review[opt_key] is not None:
                    stage_rec[opt_key]=review[opt_key]
            review_stages.append(stage_rec)
        elif review_mode=="checks_only":
            if risk!="low" or not job.get("checks") or not job.get("outputs") or not local:
                raise ValueError("checks_only requires low risk, declared outputs and deterministic checks")
            review=local
            if checks_approved:
                _raise_verification_stamp(current,"checks")
        elif local and not checks_approved:
            review=local
        else:
            if local:_raise_verification_stamp(current,"checks")
            # B3: send paths + SHA-256 + clipped check output + the original
            # acceptance list, never the full job/result JSON.
            evidence=review_evidence(root,job,current,local,artifacts=reviewed_files)
            request=("Review the worker's actual result and relevant artifacts against the ORIGINAL assignment. "
                     "Use the supplied deterministic check evidence for covered requirements; inspect gaps without repeating "
                     "passed checks against unchanged files. Keep each finding and its verification step concise. "
                     "For every finding cite file:line and, when applicable, the stable REVIEW.md rule id, and list every "
                     "location of the same issue class. Prefix findings that already existed upstream before this task with "
                     "[pre-existing]; those are not counted as this worker's failures.\n"
                     "Original assignment:\n"+str(job.get("task",""))+
                     "\nOriginal acceptance criteria:\n"+json.dumps(job.get("acceptance") or [],ensure_ascii=False)+
                     "\nEvidence summary:\n"+json.dumps(evidence,ensure_ascii=False))
            def checker_step(stage, step_request, key):
                nonlocal checker_calls_total
                if stage in saved_reviews:
                    return saved_reviews[stage]
                result=_check_with_metadata(root,step_request,checker_provider,checker_model,check_id,
                    session_key=key,evidence=evidence,assignment=job.get("task",""),
                    acceptance=job.get("acceptance"),kind=normalize_kind(job.get("kind")),
                    hooks=hook_specs(root,"review.after",document=document,job=job),timeout_seconds=checker_timeout)
                checker_calls_total+=1
                if result.get("valid") or result.get("status")=="tool_denied":
                    saved_reviews[stage]=result
                    save_pending_review(root,job,current,revision,attempts,local,review_stages,
                                        checker_calls_total,reviews=saved_reviews,outputs=reviewed_files)
                return result

            review=checker_step("primary",request,session_key)
            checker_reviews.append(review)
            if review.get("status")=="tool_denied":
                recovery_request=(request+"\n\nThe previous checker encountered a tool restriction. "
                                  "Use the read or glob tools and the fixed evidence helper for this independent review.")
                review=checker_step("recovery",recovery_request,session_key+f"::tool-recovery-r{revision}")
                checker_reviews.append(review)
            review_stages.append({"stage":"checker","revision":revision,"ts":now(),
                                  "approved":bool(review.get("valid") and effective_approval(review.get("verdict"))),
                                  "execution":review.get("execution")})
            # An optional fresh recheck requires both verdicts to approve.
            if risk=="high" and job.get("review_passes")==2 and review.get("valid") and review.get("status")!="tool_denied":
                second_request=(request+"\n\nIndependent second verification pass (risk=high): inspect the actual "
                    "artifacts again in a fresh session and return your own verdict. List only findings you can evidence.")
                second=checker_step("recheck",second_request,session_key+f"::risk-high-recheck-r{revision}")
                review,second_review=_merge_high_risk_reviews(review,second)
                checker_reviews.append(second_review)
                review_stages.append({"stage":"checker_recheck","revision":revision,"ts":now(),
                                      "approved":bool(second_review.get("valid") and
                                                      effective_approval(second_review.get("verdict"))),
                                      "execution":second_review.get("execution")})
            if review.get("valid") and effective_approval(review.get("verdict")):
                _raise_verification_stamp(current,"checker")
        # C1: persist seen fingerprints and compute this round's new-finding diff.
        verdict=review.get("verdict") if isinstance(review.get("verdict"),dict) else {}
        round_info=record_findings_round(root,task_key,verdict,baseline_rule_ids)
        review_failed=not review.get("valid") or (bool(checker_reviews) and
            checker_reviews[-1].get("status")=="tool_denied")
        review_changed=reviewed_files!=artifact_snapshot(root,job.get("outputs") or [])
        effective=not review_failed and not check_changed and not review_changed and effective_approval(verdict)
        if pipeline:
            effective=effective and checks_approved and verdict.get("approved") is True
            if effective:
                _raise_verification_stamp(current,"checker")
        current["findings"]={"round":round_info["round"],"path":round_info["path"],
                             "fingerprints":[record["fingerprint"] for record in round_info["all"]],
                             "new_fingerprints":[record["fingerprint"] for record in round_info["new"]],
                             "pre_existing":[record["fingerprint"] for record in round_info["all"] if record["pre_existing"]],
                             "new_count":len(round_info["new"]),
                             "ignored_count":len([record for record in round_info["all"] if record["pre_existing"]])}
        current["review"]={"execution":review["execution"],"verdict":review["verdict"],"valid":review["valid"],
                           "effective_approved":effective,"risk":risk,
                           "checker_reviews":[item.get("execution") for item in checker_reviews
                                              if isinstance(item,dict)]}
        current["review_stages"]=review_stages
        current["revision"]=revision
        current["risk"]=risk
        current["verification_order"]="checks->checker"
        current["cheap_checks_first"]=CHEAP_CHECKS_FIRST
        current["checker_calls"]=checker_calls_total
        write(pathlib.Path(current["execution"])/"result.json",current)
        attempts.append({"revision":revision,"result":str(pathlib.Path(current["execution"])/"result.json"),
                         "review":review["execution"],"approved":effective,"valid":review["valid"],
                         "findings_round":round_info["round"],
                         "new_findings":len(round_info["new"]),
                         "pre_existing_ignored":len(current["findings"]["pre_existing"])})
        event(root,"worker_reviewed",workspace=name,**attempts[-1])
        # C6: every review round is an append-only entry with its artifact pointers.
        try:
            review_artifacts=artifact_snapshot(root,[item for item in (job.get("outputs") or [])
                                                     if isinstance(item,str) and item.strip()])
        except Exception:review_artifacts=[]
        append_entry(root,"review",label=f"review:{name}:r{revision+1}:"+("approved" if effective else "rejected"),
                     task_id=job.get("_task_id"),
                     summary={"workspace":name,"revision":revision+1,"approved":effective,
                              "valid":review.get("valid"),"risk":risk,
                              "new_findings":len(round_info["new"]),
                              "pre_existing_ignored":len(current["findings"]["pre_existing"]),
                              "findings_round":round_info["round"],
                              "review":review.get("execution"),
                              "checker_calls":checker_calls_total},
                     artifacts=review_artifacts)
        if review_failed:
            outcome="checker_failed";break
        if check_changed:
            outcome="artifact_changed_during_checks";break
        if review_changed:
            outcome="artifact_changed_during_review";break
        if pipeline and review.get("status")=="blocked":
            outcome="checker_blocked";break
        if effective:
            current["approved_artifacts"]=reviewed_files
            write(pathlib.Path(current["execution"])/"result.json",current)
            outcome="approved";break
        # C9: low risk runs exactly one checker session for the task.  A first
        # rejection is terminal (no revised round is sent back to the checker).
        if not pipeline and risk=="low" and checker_reviews:
            current["low_risk_single_check"]=True
            current["risk_stop_reason"]="low_risk_single_checker_rejected"
            outcome="revision_limit";break
        if not pipeline and revision==max_revisions:
            outcome="revision_limit";break
        # C5: pause stops every NEW attempt; a run-now round is explicitly
        # allowed to finish its current cycle.
        if job.get("_task_id") and not job.get("_run_now") and task_is_paused(root,job.get("_task_id")):
            current["paused_stop"]=True
            outcome="paused";break
        escalate=pipeline and revision+1>=pipeline.policy["primary_rounds"]
        if not escalate and not pipeline and not current.get("session_id"):
            outcome="session_unavailable";break
        helper_report=None
        include_all=round_info["round"]==1
        actionable=[record for record in round_info["all"] if not record["pre_existing"]]
        if not pipeline and revision==1 and review.get("verdict",{}).get("guidance") and len(
            {record["group"] for record in actionable})>=2:
            helper_report=helper_plan(root,job,attempts,review,check_id)
            if helper_report["status"]!="completed":
                event(root,"helper_plan_degraded",workspace=name,check_id=check_id)
                helper_report=None
        new_fingerprints={record["fingerprint"] for record in round_info["new"]}
        new_items=[record for record in actionable if record["fingerprint"] in new_fingerprints]
        unresolved=[record for record in actionable if record["fingerprint"] not in new_fingerprints]
        pre_existing_ignored=[record for record in round_info["all"] if record["pre_existing"]]
        filtered_verdict={"approved":False,"guidance":verdict.get("guidance","")}
        if not actionable:
            filtered_verdict["reason"]=verdict.get("reason","")
        finding_block="\n".join(part for part in (
            format_findings_feedback(findings_groups(new_items),"New findings"),
            format_findings_feedback(findings_groups(unresolved),"Still unresolved")) if part)
        helper_block=""
        if helper_report:
            helper_block=("\nHelper contributions and checker reviews: "+json.dumps(helper_report,ensure_ascii=False)+
                          "\nLanded helper outputs (integrate only these): "+
                          json.dumps(helper_report.get("landed_outputs") or [],ensure_ascii=False))
        assignment=_task_public_definition(job)
        if pipeline:
            assignment.pop("hub_review",None)
        feedback=("The independent checker rejected your prior result. Continue the same assigned work. "
                  "Follow the specific feedback, inspect actual artifacts, verify fixes, and report evidence. "
                  "Do not broaden the original scope.\nOriginal assignment: "+json.dumps(assignment,ensure_ascii=False)+
                  "\nChecker verdict and guidance: "+json.dumps(filtered_verdict,ensure_ascii=False)+
                  (("\n"+finding_block) if finding_block else "")+
                  (("\nPre-existing upstream findings ignored (not counted against you): "+str(len(pre_existing_ignored)))
                   if pre_existing_ignored else "")+helper_block)
        landed_outputs_for_integration=(helper_report or {}).get("landed_outputs") or []
        if pipeline and not checks_approved:
            feedback+="\nDeterministic checks still failed:\n"+json.dumps(_check_summary(local),ensure_ascii=False)
        event(root,"worker_revision_requested",workspace=name,revision=revision+1,review=review["execution"],
              new_findings=len(round_info["new"]),diff_only=not include_all)
        # C6: append the revision request, pointing at the new attempt's target.
        append_entry(root,"revision",label=f"revision:{name}:r{revision+2}",task_id=job.get("_task_id"),
                     summary={"workspace":name,"from_revision":revision+1,"to_revision":revision+2,
                              "new_findings":len(round_info["new"]),"diff_only":not include_all,
                              "landed_helper_outputs":(helper_report or {}).get("landed_outputs") or []},
                     artifacts=review_artifacts)
        notes=current.get("hub_plan_notes") if pipeline else None
        if escalate:
            slot=_acquire_execution_slot(context,job,name,"subagent")
            try:
                current=pipeline.repair(current,feedback,revision+1,pathlib.Path(current["workspace"]))
                if context:
                    append_unified_event(root,{"event":"hub_model_usage","role":"subagent","run_id":context.run_id,
                                               "dispatch":context.dispatch,"workspace":name,
                                               "token_usage":current.get("usage")})
            finally:
                if slot:
                    slot.release()
        else:
            rev_job=dict(job,task=feedback)
            if current.get("session_id"):
                rev_job["session_id"]=current["session_id"]
            else:
                rev_job.pop("session_id",None)
            current=run_one(root,rev_job,name)
        if pipeline:
            current["hub_plan_notes"]=notes
            current["hub_prior_review"]=review["verdict"]
            if current.get("status")=="completed":
                save_pending_review(root,job,current,revision+1,attempts,stages=review_stages,calls=checker_calls_total)
        if landed_outputs_for_integration:
            # C7: the integration round records the exact landed-output list it
            # was asked to consume, not just a prose summary.
            current["helper_landed_outputs"]=landed_outputs_for_integration
    current["loop_status"]=outcome
    current["attempts"]=attempts
    if current.get("execution"):
        write(pathlib.Path(current["execution"])/"result.json",current)
    event(root,"worker_loop_finished",workspace=name,status=outcome,attempts=attempts)
    return current

def dependency_passed(root,result):
    return (result.get("loop_status")=="approved" and
            (_gate_mode(root)!="enforce" or result.get("verified_by") in CHECK_LEVEL_STAMPS))


def task_input_snapshot(root,job):
    rows=[]
    outputs={_normalized_output_key(root,item) for item in job.get("outputs") or []}
    inputs=dict.fromkeys([*(job.get("inputs") or []),*job.get("_dependency_outputs",[])])
    for item in inputs:
        path=(root/item).resolve()
        if _normalized_output_key(root,path) in outputs:
            continue
        if path.is_dir():
            files=sorted(p for p in path.rglob("*") if p.is_file()
                         and "__pycache__" not in p.relative_to(path).parts
                         and (path!=root or not _root_excluded_dir(p.relative_to(root).parts[0]))
                         and _normalized_output_key(root,p) not in outputs)
            rows.append({"path":str(path),"files":artifact_snapshot(root,files)})
        else:
            rows.extend(artifact_snapshot(root,[path]))
    return rows


def reusable_result(root,job,result):
    if result.get("task_id")!=job.get("_task_id") or not dependency_passed(root,result):
        return False
    if result.get("input_snapshot",[])!=task_input_snapshot(root,job):
        return False
    outputs=job.get("outputs") or []
    reviewed=result.get("approved_artifacts") or []
    current=artifact_snapshot(root,outputs)
    return current==reviewed and not any(item.get("error") for item in current)


def _pending_review_policy(root,job):
    baseline=load_review_baseline(root,record=False)
    return {"baseline":baseline.get("sha256"),"baseline_mismatch":bool(baseline.get("mismatch")),
            "profile":EXPERIMENT_PROFILE if experiment_profile() else None,
            "definition":_text_sha256(json.dumps(_task_public_definition(job),sort_keys=True,ensure_ascii=False))}


def save_pending_review(root,job,worker,revision=0,attempts=None,local=None,stages=None,calls=0,*,reviews=None,outputs=None):
    checkpoint=job.get("_review_checkpoint")
    if not checkpoint:
        return
    write(pathlib.Path(checkpoint),{"task_id":job.get("_task_id"),"inputs":job["_input_snapshot"],
          "outputs":artifact_snapshot(root,job.get("outputs") or []) if outputs is None else outputs,
          "worker":worker,"policy":_pending_review_policy(root,job),
          "revision":revision,"attempts":attempts or [],"local":local,
          "stages":stages or [],"calls":calls,"reviews":reviews or {}})


def load_pending_review(root,job):
    checkpoint=job.get("_review_checkpoint")
    if not checkpoint or not pathlib.Path(checkpoint).is_file() or not job.get("outputs"):
        return None
    saved=read(pathlib.Path(checkpoint))
    outputs=artifact_snapshot(root,job["outputs"])
    if (saved.get("task_id")==job.get("_task_id") and saved.get("inputs")==job["_input_snapshot"]
        and saved.get("outputs")==outputs and not any(row.get("error") for row in outputs)):
        if saved.get("policy")!=_pending_review_policy(root,job):
            saved.update(local=None,stages=[],calls=0,reviews={})
        return saved
    return None


def run(root, file, max_revisions=3, summary_path=None, *, generation=None, retry_task=None):
    root=pathlib.Path(root).resolve()
    document,jobs=load_jobs_document(file)
    if summary_path:
        return _run_jobs(root,document,jobs,max_revisions,summary_path,generation,retry_task)

    dispatch_id="run-"+datetime.datetime.now().strftime("%Y%m%d-%H%M%S")+"-"+uuid.uuid4().hex[:8]
    meta=root/"main"/"foreground-runs"/dispatch_id/"dispatch.json"
    with file_lock(root/"main"/"dispatch-claims.lock"):
        declared=[_job_declared_task_id(job) for job in jobs]
        keys=[os.path.normcase(task_id) for task_id in declared if task_id]
        if len(keys)!=len(set(keys)):
            raise ValueError("duplicate task id in jobs document")
        for task_id in filter(None,declared):
            if not _valid_task_id(task_id):
                raise ValueError(f"invalid task id {task_id!r}")
        assert_task_claims(root,keys)
        data={"status":"running","pid":os.getpid(),"created_time":process_creation_time(os.getpid())}
        write(meta,data)
        rows=snapshot_started_tasks(root,document,jobs,dispatch_id)
    try:
        return _run_jobs(root,document,jobs,max_revisions,None,None,None,foreground=dispatch_id,foreground_rows=rows)
    finally:
        write(meta,{**data,"status":"finished","finished":now()})


def _run_jobs(root,document,jobs,max_revisions,summary_path,generation,retry_task,foreground=None,foreground_rows=None):
    if experiment_profile():
        radeon_definition()
        if any(job.get("session_id") for job in jobs):
            raise ValueError("Radeon experiments cannot import an existing job session_id; start a fresh session")
    # B5: foreground run() is a dispatch too, but the start->dispatch-child
    # path marks its child so the hook executes exactly once per dispatch.
    if os.environ.get("ADMS_DISPATCH_HOOK_DONE")!="1":
        dispatch_before_guard(root,document,jobs)
    schema_data=None
    if isinstance(document,dict) and "$schema" in document:
        try:schema_data=load_jobs_schema(root,document["$schema"])
        except ValueError as exc:raise ValueError(f"jobs.json $schema error: {exc}")
    # B9+B1: lint depends_on before dependency_batches so a cycle/index error is
    # routed into structured preflight feedback instead of a bare ValueError.
    # A rejected graph becomes one pseudo-batch; run_region forces rejection and
    # never allocates a subagent or launches a worker.
    dependency_issues=_dependency_lint(root,jobs)
    dependency_rejected=bool(dependency_issues)
    if dependency_rejected:
        batches=[list(range(len(jobs)))]
    else:
        try:batches=dependency_batches(root,jobs)
        except ValueError as exc:
            # Defensive fallback: never let a dependency/stage graph error
            # escape as a bare ValueError before structured preflight feedback.
            dependency_issues=[_lint_entry("dependency_graph",1,"depends_on",str(exc),
                "fix the depends_on/stage graph so it is a DAG: remove or reverse the edge named in the error")]
            dependency_rejected=True;batches=[list(range(len(jobs)))]
    # A5: validate the full jobs.json once, before any region preflight.  Array
    # schemas see the whole batch; object schemas see the real document
    # (including $schema and other top-level keys).  Every region receives this
    # same report, and allocation stays gated on its issues.
    schema_check=jobs_schema_check(root,schema_data,jobs,document) if schema_data is not None else None
    # C5: attach persisted task ids after schema validation (the internal
    # _task_id key must never make a strict user schema reject the document).
    dispatch_id=pathlib.Path(summary_path).parent.name if summary_path else foreground
    task_map={"tasks":foreground_rows} if foreground_rows is not None else load_task_map(summary_path)
    task_ids=ensure_run_tasks(root,jobs,task_map,dispatch_id)
    if summary_path and task_map is None:
        write(pathlib.Path(summary_path).parent/"task-map.json",{"version":1,"dispatch":dispatch_id,
            "tasks":[{"index":i,"task_id":task_id} for i,task_id in task_ids.items()]})
    checker_provider="deepseek-official"
    checker_model="deepseek-flash"
    all_outputs=[]
    for job in jobs:
        declared=job.get("outputs")
        if isinstance(declared,list):all_outputs.extend(item for item in declared if isinstance(item,str) and item.strip())
    results=[None]*len(jobs)
    edges=dependency_edges(root,jobs) if not dependency_rejected else {i:set() for i in range(len(jobs))}
    if not dependency_rejected:
        for index,job in enumerate(jobs):
            job["_dependency_outputs"]=[path for dep in _dependency_targets(root,jobs,index)
                                        for path in jobs[dep].get("outputs") or []]
    state_dir=pathlib.Path(summary_path).parent/"task-results" if summary_path else None
    selected=set(edges)
    if retry_task is not None:
        selected={index for index,task_id in task_ids.items() if task_id==retry_task}
        for index in selected:
            jobs[index]["_run_now"]=True
    reused=set()
    if state_dir:
        state_dir.mkdir(parents=True,exist_ok=True)
        for batch in batches:
            for index in batch:
                saved=state_dir/f"{index}.json"
                if (retry_task is not None and index in selected) or not saved.is_file() or not edges[index]<=reused:
                    continue
                result=read(saved)
                if reusable_result(root,jobs[index],result):
                    results[index]=result
                    reused.add(index)
                    if result.get("task_id"):
                        event(root,"approved_task_reused",dispatch=dispatch_id,task_id=result["task_id"])
    skipped=set(edges)-selected-reused
    for index in skipped:
        results[index]={"loop_status":"not_selected","task_id":task_ids[index]}
    # B5: task.after is scoped to the batch, not to a check_id region.  A set
    # guarantees exactly one hook execution per task even when several regions
    # (or the blocked downstream layer) settle in the same run.
    task_hooks_done=set()
    def settle_task_hooks(indices):
        for index in indices:
            if index in task_hooks_done:continue
            result=results[index]
            if not isinstance(result,dict):continue
            task_hooks_done.add(index)
            task_after_hook(root,document,jobs[index],index,result)
            if result.get("loop_status")=="approved" and result.get("approved_artifacts"):
                approved=result["approved_artifacts"]
                if artifact_snapshot(root,[item["path"] for item in approved])!=approved:
                    result["loop_status"]="artifact_changed_after_review"
            # C5/C6: persist the settle, snapshot the outputs and fire the callback.
            try:settle_task_record(root,index,jobs[index],result)
            except Exception as exc:progress(root,f"check-agent-{jobs[index].get('check_id',1)}",
                                            "task_settle_record_failed",task_index=index,error=str(exc))
            if result.get("loop_status")=="approved" and result.get("approved_artifacts"):
                approved=result["approved_artifacts"]
                if artifact_snapshot(root,[item["path"] for item in approved])!=approved:
                    result["loop_status"]="artifact_changed_after_review"
                    update_task_settle(root,jobs[index]["_task_id"],result,result["loop_status"],result.get("snapshot"))
            if state_dir:
                write(state_dir/f"{index}.json",result)
                if result.get("loop_status")=="approved":
                    (state_dir/f"{index}.awaiting-review.json").unlink(missing_ok=True)
    # Reuse the token-accounting identity when the same dispatch resumes.
    run_id=dispatch_id if summary_path else uuid.uuid4().hex
    max_concurrency=resolve_max_concurrency(document,jobs)
    max_total_tokens=resolve_max_total_tokens(document,jobs)
    context=RunContext(root,run_id,dispatch_id,DshConcurrency(max_concurrency),
                       TokenBudget(root,max_total_tokens,run_id,dispatch_id))
    def run_and_review(index,job,name,check_id):
        job=dict(job);job["_task_index"]=index
        job["_input_snapshot"]=task_input_snapshot(root,job)
        if state_dir:
            job["_review_checkpoint"]=str(state_dir/f"{index}.awaiting-review.json")
        pending=load_pending_review(root,job)
        if pending:
            job["_review_resume"]=pending
            result=pending["worker"]
            event(root,"worker_output_reused_for_review",dispatch=dispatch_id,task_id=job["_task_id"])
        else:
            result=run_one(root,job,name)
        if result.get("status")!="completed":
            result["loop_status"]="queued" if result.get("status")=="queued" else "worker_"+result.get("status","failed")
            write(pathlib.Path(result["execution"])/"result.json",result)
            progress(root,name,"task_failed",status=result["loop_status"],execution=result["execution"])
            return result
        if not pending:
            save_pending_review(root,job,result)
        result=review_loop(root,job,result,checker_provider,checker_model,max_revisions,
                           all_outputs=all_outputs,document=document)
        result["input_snapshot"]=job["_input_snapshot"]
        if result.get("loop_status")=="approved" and task_input_snapshot(root,job)!=job["_input_snapshot"]:
            result.update(loop_status="input_changed_during_task",approved_artifacts=[])
        if result.get("execution"):
            write(pathlib.Path(result["execution"])/"result.json",result)
        return result
    def run_region(check_id,members,completed):
        # A10: preflight this region, and only after it passes allocate
        # subagent-N under the shared lock.  A rejected region never consumes a
        # number.  Other regions may already be running while this one checks.
        # C5: a paused task never receives a new attempt (run-now overrides once).
        paused=[]
        for index,job in list(members):
            if job.get("_task_id") and not job.get("_run_now") and task_is_paused(root,job["_task_id"]):
                results[index]={"workspace":None,"check_id":check_id,"task":job.get("task"),
                                "task_id":job.get("_task_id"),"loop_status":"paused"}
                progress(root,f"check-agent-{check_id}","task_settled",status="paused",task_index=index)
                paused.append(index)
        for index in paused:completed.put(("task",index))
        if paused:
            event(root,"paused_tasks_skipped",run_id=run_id,dispatch=dispatch_id,
                  task_ids=[jobs[index].get("_task_id") for index in paused])
            members=[pair for pair in members if pair[0] not in paused]
            if not members:return
        group=[job for _,job in members]
        kwargs={}
        try:parameters=inspect.signature(preflight_region).parameters
        except (TypeError,ValueError):parameters={}
        if schema_check is not None:
            # Prefer the one full-batch report computed above; the fallback
            # keeps third-party/legacy preflight signatures working.
            if "schema_result" in parameters:kwargs["schema_result"]=schema_check
            elif "schema" in parameters:kwargs["schema"]=schema_check["schema"]
        if "batch" in parameters:kwargs["batch"]=jobs
        if isinstance(document,dict) and "document" in parameters:kwargs["document"]=document
        try:precheck=preflight_region(root,group,check_id,**kwargs)
        except Exception as exc:
            feedback=""
            if dependency_rejected:
                pseudo={"issues":[_lint_text(entry) for entry in dependency_issues],
                        "guidance":("Fix the structural lint issues before dispatch:\n"+
                                    "\n".join(f"- [{entry['code']}] task {entry['task']}: {entry['fix']}"
                                              for entry in dependency_issues))}
                feedback=_preflight_feedback(pseudo)
            for index,job in members:
                results[index]={"workspace":None,"check_id":check_id,"task":job.get("task"),"loop_status":"preflight_failed",
                                "error":str(exc),"feedback":feedback,"lint_issues":dependency_issues}
                progress(root,f"check-agent-{check_id}","task_settled",status="preflight_failed",task_index=index)
                completed.put(("task",index))
            return
        if dependency_rejected:
            # B9: even if a third-party preflight accepts the group, a bad
            # dependency graph must never be dispatched.  Merge the exact lint
            # issue/fix text into the review feedback.
            verdict=precheck.get("verdict")
            if not isinstance(verdict,dict):
                verdict={};precheck["verdict"]=verdict
            issues=verdict.get("issues")
            if not isinstance(issues,list):issues=[];verdict["issues"]=issues
            lint_entries=verdict.get("lint_issues")
            if not isinstance(lint_entries,list):lint_entries=[];verdict["lint_issues"]=lint_entries
            for entry in dependency_issues:
                text=_lint_text(entry)
                if text not in issues:issues.append(text)
                if entry not in lint_entries:lint_entries.append(entry)
            verdict["approved"]=False
            verdict["guidance"]=("Fix the structural lint issues before dispatch:\n"+
                                 "\n".join(f"- [{entry['code']}] task {entry['task']}: {entry['fix']}"
                                           for entry in lint_entries))
            precheck["valid"]=True
            precheck["feedback"]=_preflight_feedback(verdict)
        event(root,"assignment_review",checker=f"check-agent-{check_id}",execution=precheck["execution"],verdict=precheck["verdict"])
        if not precheck.get("valid") or not precheck["verdict"]["approved"]:
            status="preflight_rejected" if precheck.get("valid") else "preflight_failed"
            verdict=precheck["verdict"]
            for index,job in members:
                results[index]={"workspace":None,"check_id":check_id,"task":job.get("task"),"loop_status":status,
                                "review":{"execution":precheck["execution"],"verdict":verdict},
                                "feedback":precheck.get("feedback") or "",
                                "lint_issues":verdict.get("lint_issues",[])}
                progress(root,f"check-agent-{check_id}","task_settled",status=status,checker=f"check-agent-{check_id}",
                         task_index=index)
                completed.put(("task",index))
            return
        with project_lock(root):
            s=read(state_path(root));assigned=[]
            used_workspaces=set()
            if state_dir and state_dir.is_dir():
                for assign_file in state_dir.glob("*.assignment.json"):
                    try:
                        ws_val=read(assign_file).get("workspace")
                        if isinstance(ws_val,str) and ws_val:used_workspaces.add(ws_val)
                    except (OSError,ValueError):pass
            for index,job in members:
                assignment=state_dir/f"{index}.assignment.json" if state_dir else None
                if assignment and assignment.is_file():
                    name=read(assignment)["workspace"]
                    used_workspaces.add(name)
                else:
                    requested_ws=job.get("workspace")
                    ws_match=(re.fullmatch(r"subagent-(\d+)",requested_ws.strip())
                              if isinstance(requested_ws,str) else None)
                    if ws_match and requested_ws.strip() not in used_workspaces:
                        name=requested_ws.strip()
                        req_num=int(ws_match.group(1))
                        if req_num>=int(s.get("next_subagent",1)):
                            s["next_subagent"]=req_num+1
                    else:
                        name="subagent-"+str(s["next_subagent"])
                        s["next_subagent"]+=1
                    used_workspaces.add(name)
                    write(state_path(root),s)
                    if assignment:
                        write(assignment,{"workspace":name,"task_id":job["_task_id"]})
                (root/name).mkdir(exist_ok=True)
                assigned.append((index,job,name))
            event(root,"dispatched",check_id=check_id,
                  assignments=[{"workspace":name,"check_id":check_id,"job":job} for _,job,name in assigned])
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(assigned)) as pool:
            pending={pool.submit(run_and_review,index,job,name,check_id):(index,name) for index,job,name in assigned}
            for future in concurrent.futures.as_completed(pending):
                index,name=pending[future]
                try:results[index]=future.result()
                except BudgetPaused as exc:
                    results[index]={"status":"paused","loop_status":"budget_paused","workspace":str(root/name),
                                    "execution":getattr(exc,"execution",None),"error":str(exc)}
                except Exception as exc:
                    results[index]={"status":"failed","loop_status":"orchestration_error","workspace":str(root/name),"error":str(exc)}
                    progress(root,name,"task_failed",status="orchestration_error",error=str(exc))
                progress(root,name,"task_settled",status=results[index].get("loop_status"))
                completed.put(("task",index))
    with _run_context_scope(context):
        event(root,"dispatch_run_started",run_id=run_id,dispatch=dispatch_id,tasks=len(jobs),
              batches=[[index+1 for index in batch] for batch in batches],
              max_concurrency=max_concurrency,max_total_tokens=max_total_tokens)
        append_unified_event(root,{"event":"dispatch_run_started","status":"running","run_id":run_id,
            "dispatch":dispatch_id,"stage":None,"attempt":0,"workspace":"main","role":"scheduler",
            "tasks":len(jobs),"batches":[[index+1 for index in batch] for batch in batches],
            "max_concurrency":max_concurrency,"max_total_tokens":max_total_tokens})
        completed=Queue()
        settled=reused|skipped
        waiting=selected-settled
        inflight=set()
        def region_finished(future,members):
            completed.put(("region",(future,members)))
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1,len(jobs))) as pool:
            while waiting or inflight:
                groups={}
                for index in sorted(waiting):
                    if not edges[index]<=settled:
                        continue
                    failed=sorted(dep+1 for dep in edges[index] if not dependency_passed(root,results[dep]))
                    if failed:
                        results[index]={"workspace":None,"check_id":jobs[index].get("check_id",1),
                                        "task":jobs[index].get("task"),"loop_status":"blocked_by_dependency",
                                        "blocked_by":failed}
                        settle_task_hooks([index])
                        settled.add(index)
                        waiting.remove(index)
                        event(root,"dependency_task_blocked",dispatch=dispatch_id,task_index=index+1,blocked_by=failed)
                    else:
                        groups.setdefault(jobs[index].get("check_id",1),[]).append((index,jobs[index]))
                for check_id,members in groups.items():
                    indices=[index for index,_ in members]
                    waiting.difference_update(indices)
                    inflight.update(indices)
                    event(root,"dependency_tasks_ready",dispatch=dispatch_id,task_indices=[i+1 for i in indices])
                    future=pool.submit(run_region,check_id,members,completed)
                    future.add_done_callback(lambda f,members=members:region_finished(f,members))
                if not inflight:
                    continue
                kind,value=completed.get()
                if kind=="task":
                    settle_task_hooks([value])
                    settled.add(value)
                    inflight.discard(value)
                else:
                    future,members=value
                    error=future.exception()
                    if error:
                        for index,job in members:
                            if index not in inflight:
                                continue
                            results[index]={"status":"failed","loop_status":"orchestration_error",
                                            "workspace":None,"error":str(error)}
                            settle_task_hooks([index])
                            settled.add(index)
                            inflight.remove(index)
        append_unified_event(root,{"event":"dispatch_run_finished","status":"finished","run_id":run_id,
            "dispatch":dispatch_id,"stage":None,"attempt":0,"workspace":"main","role":"scheduler",
            "consumed_tokens":events_token_total(root,run_id)})
    event(root,"dispatch_finished",results=results)
    counts={}
    for x in results:
        status=(x or {}).get("loop_status","unknown");counts[status]=counts.get(status,0)+1
    # C3: observe reports which approved tasks lack a checker stamp; enforce
    # keeps such tasks out of the final delivery list.
    gate=verification_gate_report(root,results,jobs)
    delivered_indices={item["task"] for item in gate["delivered"]}
    summary={"created":now(),"generation":generation,"retry_task":retry_task,
             "total":len(results),"counts":counts,
             "schema_checked":schema_check is not None,
             "dependency_rejected":dependency_rejected,
             "dependency_lint_issues":dependency_issues,
             "batches":[[index+1 for index in batch] for batch in batches],
             "max_concurrency":max_concurrency,"max_total_tokens":context.budget.effective_limit(),
             "used_tokens":context.budget.used(),
             "reused_tasks":[task_ids[index] for index in sorted(reused)],
             "tasks":[{"workspace":(x or {}).get("workspace"),"status":(x or {}).get("loop_status","unknown"),
                       "execution":(x or {}).get("execution"),
                       "task_id":(x or {}).get("task_id") or jobs[index].get("_task_id"),
                       "kind":normalize_kind(jobs[index].get("kind")),
                       "snapshot":(x or {}).get("snapshot"),
                       "review_approved":_result_review_approved(x),
                       "verified_by":((x or {}).get("verified_by") if (x or {}).get("verified_by") in VERIFICATION_STAMPS else "none"),
                       "delivered":(index+1) in delivered_indices,
                       "executed":(x or {}).get("executed",[]),
                       "approved_artifacts":(x or {}).get("approved_artifacts",[]),
                       "stage":jobs[index].get("stage"),"depends_on":jobs[index].get("depends_on"),
                       "blocked_by":(x or {}).get("blocked_by",[]),"reused":index in reused,
                       **({"plan_notes":(x or {}).get("hub_plan_notes") or [],
                           "repair_route":(x or {}).get("hub_repair_route"),
                           "review_rounds":(x or {}).get("checker_calls",0),
                           "review_reason":((x or {}).get("review") or {}).get("verdict",{}).get("reason"),
                           "error":(x or {}).get("error")} if jobs[index].get("hub_review") else {})}
                      for index,x in enumerate(results)],
             "gate":gate,"delivery":gate["delivered"]}
    if summary_path:write(summary_path,summary)
    event(root,"verification_gate",mode=gate["mode"],
          delivered=[item["task"] for item in gate["delivered"]],
          excluded=[item["task"] for item in gate["excluded"]],
          missing_checker=[item["task"] for item in gate["missing_checker"]])
    if gate["mode"]=="observe" and gate["missing_checker"]:
        print(json.dumps({"verification_gate":gate},ensure_ascii=False),file=sys.stderr)
    print(json.dumps(results,ensure_ascii=False,indent=2))
    approved_all=all((results[index] or {}).get("loop_status")=="approved" for index in selected)
    enforce_blocked=gate["mode"]=="enforce" and bool(gate["excluded"])
    return 0 if approved_all and not enforce_blocked else 1

def main():
    # A3: keep non-ASCII output (Chinese task text) UTF-8 in child Python processes.
    os.environ.setdefault("PYTHONIOENCODING","utf-8")
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--experiment",action="store_true",help="pin all model calls to Radeon Cloud DeepSeek Flash")
    sp=p.add_subparsers(dest="command",required=True)
    a=sp.add_parser("init");a.add_argument("project");a.add_argument("--owner",required=True,help="stable central agent identity, e.g. codex")
    a=sp.add_parser("takeover");a.add_argument("project");a.add_argument("--agent",required=True)
    a=sp.add_parser("run");a.add_argument("project");a.add_argument("jobs",type=pathlib.Path);a.add_argument("--max-revisions",type=int,default=3)
    a=sp.add_parser("start");a.add_argument("project");a.add_argument("jobs",type=pathlib.Path,nargs="?")
    a.add_argument("--max-revisions",type=int,default=3)
    control=a.add_mutually_exclusive_group()
    control.add_argument("--resume-dispatch",metavar="DISPATCH_ID",help="continue unfinished tasks using the original task map")
    control.add_argument("--resume-task",dest="resume_task",metavar="TASK_ID",help="resume a paused task object (optionally also dispatch the given jobs file)")
    control.add_argument("--pause",dest="pause_task",metavar="TASK_ID",help="pause an existing task: no new attempts are dispatched")
    control.add_argument("--retry-task","--run-now",dest="run_now_task",metavar="TASK_ID",
                         help="retry one task in its saved dispatch, using approved dependencies")
    a=sp.add_parser("dispatch-child");a.add_argument("project");a.add_argument("jobs",type=pathlib.Path);a.add_argument("meta",type=pathlib.Path);a.add_argument("--max-revisions",type=int,default=3)
    a.add_argument("--generation")
    a=sp.add_parser("dispatches");a.add_argument("project")
    a=sp.add_parser("status");a.add_argument("project")
    a=sp.add_parser("checkpoint");a.add_argument("project");a.add_argument("file",type=pathlib.Path,nargs="?")
    a.add_argument("--label",help="optional bookmark label stored on the checkpoint entry")
    a.add_argument("--rollback",dest="checkpoint_rollback",metavar="TASK_ID",
                   help="restore that task's outputs from its latest snapshot instead of saving a checkpoint")
    a=sp.add_parser("archive-read",help="read the current checkpoint or one exact archived decision source")
    a.add_argument("project")
    mode=a.add_mutually_exclusive_group()
    mode.add_argument("--decision",help="decision ID in the current checkpoint")
    mode.add_argument("--session",help="exact DSH session ID belonging to the project")
    a.add_argument("--source",type=int,help="source number, starting at 1")
    lookup=a.add_mutually_exclusive_group()
    lookup.add_argument("--seq",type=int,help="event sequence within --session")
    lookup.add_argument("--find",help="keyword to locate original events within --session")
    a=sp.add_parser("rollback");a.add_argument("project");a.add_argument("task_id")
    a.add_argument("--snapshot",help="explicit snapshot.json path (default: latest snapshot for the task)")
    a=sp.add_parser("artifacts");a.add_argument("project");a.add_argument("task_id")
    a=sp.add_parser("entries");a.add_argument("project");a.add_argument("--limit",type=int,default=50)
    a.add_argument("--type",dest="entry_type",choices=ENTRY_TYPES)
    a=sp.add_parser("create-check");a.add_argument("project");a.add_argument("--region",required=True);a.add_argument("--agent")
    a=sp.add_parser("resume");a.add_argument("project");a.add_argument("--agent",required=True)
    a=sp.add_parser("plan-challenge",help="request one advisory planning challenge via Bailian")
    a.add_argument("project");a.add_argument("brief",type=pathlib.Path)
    a.add_argument("--peer",required=True,choices=PLANNING_PEERS,help="explicit DSH planning peer")
    a.add_argument("--wait",action="store_true",help="wait for the answer in the foreground")
    a.add_argument("--timeout",type=float,metavar="SECONDS",help="optional time limit on the peer process")
    for command in ("plan-status","plan-cancel","plan-child"):
        a=sp.add_parser(command)
        a.add_argument("project");a.add_argument("planning_id")
    a=sp.add_parser("review");a.add_argument("project");a.add_argument("request");a.add_argument("--provider",default="deepseek-official");a.add_argument("--model",default="deepseek-flash");a.add_argument("--check-id",type=int,default=1)
    a=sp.add_parser("final-review");a.add_argument("project");a.add_argument("artifacts",nargs="+");a.add_argument("--check-id",type=int,default=1)
    a.add_argument("--quorum-checkers",type=int,default=None,choices=(2,3),
                   help="C10: additional parallel checkers for risk=high final artifacts (default: env ADMS_FINAL_QUORUM or 2)")
    a=sp.add_parser("verify-review");a.add_argument("project");a.add_argument("record",type=pathlib.Path)
    a=sp.add_parser("new-key");a.add_argument("project",nargs="?");a.add_argument("--key-id",help="explicit new key id (default: timestamp + random suffix); old key files are kept so old records still verify")
    a=sp.add_parser("usage");a.add_argument("project")
    sp.add_parser("env")
    a=sp.add_parser("note");a.add_argument("project");a.add_argument("text")
    a=sp.add_parser("memory",help="C12: cross-task stable facts, separate from the handoff checkpoint")
    a.add_argument("project")
    memory=a.add_subparsers(dest="memory_action",required=True)
    b=memory.add_parser("add");b.add_argument("key");b.add_argument("text")
    b=memory.add_parser("get");b.add_argument("key")
    b=memory.add_parser("list")
    a=p.parse_args()
    if a.command=="new-key":
        try:
            if a.project:_assert_key_store_outside(root_path(a.project))
            created=new_key(a.key_id)
        except (ValueError,OSError,RuntimeError) as exc:
            print(json.dumps({"error":str(exc)},ensure_ascii=False),file=sys.stderr);return 1
        print(json.dumps({**created,"key_store":str(key_store_dir()),
                          "note":"subsequent final-review records use this key; old records remain verifiable with their recorded key_id",
                          "threat_model":THREAT_MODEL},ensure_ascii=False,indent=2));return 0
    if a.command=="env":
        print(json.dumps(local_tools.inventory(),ensure_ascii=False,indent=2));return 0
    root=root_path(a.project)
    profile_file=root/"main"/"experiment-profile.json"
    if a.experiment or (profile_file.is_file() and read(profile_file).get("provider")==EXPERIMENT_PROFILE):
        os.environ["ADMS_EXPERIMENT_PROFILE"]=EXPERIMENT_PROFILE
    if a.command=="init":
        init(root,a.owner)
        if a.experiment:write(profile_file,{"provider":EXPERIMENT_PROFILE,"model":RADEON_ROUTE[1]})
    elif a.command=="takeover":takeover(root,a.agent)
    elif a.command=="run":
        if a.max_revisions<0:p.error("--max-revisions must be non-negative")
        try:return run(root,a.jobs,a.max_revisions)
        except ValueError as exc:
            print(json.dumps({"error":str(exc)},ensure_ascii=False),file=sys.stderr);return 1
    elif a.command=="start":
        if a.max_revisions<0:p.error("--max-revisions must be non-negative")
        try:
            if a.pause_task:
                if a.jobs:raise ValueError("--pause controls an existing task and does not take a jobs file")
                print(json.dumps(pause_task(root,a.pause_task),ensure_ascii=False,indent=2))
            elif a.run_now_task:
                if a.jobs:raise ValueError("--retry-task uses the original dispatch and does not take a jobs file")
                start_task_run_now(root,a.run_now_task,a.max_revisions)
            elif a.resume_dispatch:
                if a.jobs:raise ValueError("--resume-dispatch uses its saved jobs file")
                resume_dispatch(root,a.resume_dispatch)
            elif a.resume_task:
                index=None
                if a.jobs:
                    _,jobs=load_jobs_document(a.jobs)
                    index=next((position for position,job in enumerate(jobs)
                                if _job_declared_task_id(job)==a.resume_task),None)
                    if index is None:
                        raise ValueError(f"--resume-task {a.resume_task!r}: no job in {a.jobs} declares that id; "
                                         "add a matching \"id\" field or omit the jobs file to resume without dispatching")
                record=resume_task(root,a.resume_task)
                if a.jobs:
                    info=start_dispatch(root,a.jobs,a.max_revisions,task_ids={index:a.resume_task})
                    print(json.dumps({"task":record,"dispatch":info},ensure_ascii=False,indent=2))
                else:
                    print(json.dumps(record,ensure_ascii=False,indent=2))
            else:
                if a.jobs is None:
                    raise ValueError("start requires a jobs file unless --pause, --resume-task or --run-now is used")
                start_dispatch(root,a.jobs,a.max_revisions)
        except ValueError as exc:
            print(json.dumps({"error":str(exc)},ensure_ascii=False),file=sys.stderr);return 1
    elif a.command=="dispatch-child":return dispatch_child(root,a.jobs,a.meta,a.max_revisions,a.generation)
    elif a.command=="dispatches":inspect_dispatch(root)
    elif a.command=="status":
        dispatches,events=dispatch_status(root)
        print(json.dumps({"state":read(state_path(root)),"dispatches":dispatches,
                          "recent_events":[_compact_event(item) for item in events[-10:]],
                          "recorded_dispatch_summaries":recorded_summaries(root)},ensure_ascii=False,indent=2))
    elif a.command=="checkpoint":
        if a.checkpoint_rollback:
            try:result=rollback_task(root,a.checkpoint_rollback,None)
            except (ValueError,OSError) as exc:
                print(json.dumps({"error":str(exc),"task_id":a.checkpoint_rollback},ensure_ascii=False),
                      file=sys.stderr);return 1
            print(json.dumps(result,ensure_ascii=False,indent=2))
            return 0 if result.get("ok") else 1
        if a.file is None:
            print(json.dumps({"error":"checkpoint requires a file unless --rollback TASK_ID is used"},
                             ensure_ascii=False),file=sys.stderr);return 1
        try:checkpoint(root,a.file,a.label)
        except (ValueError,OSError) as exc:
            print(json.dumps({"error":str(exc)},ensure_ascii=False),file=sys.stderr);return 1
    elif a.command=="rollback":
        try:result=rollback_task(root,a.task_id,a.snapshot)
        except (ValueError,OSError) as exc:
            print(json.dumps({"error":str(exc),"task_id":a.task_id},ensure_ascii=False),file=sys.stderr);return 1
        print(json.dumps(result,ensure_ascii=False,indent=2))
        return 0 if result.get("ok") else 1
    elif a.command=="archive-read":
        try:
            if a.session is not None:
                if a.source is not None or (a.seq is None and a.find is None):
                    raise ValueError("--session requires --seq or --find and cannot be combined with --source")
                result=read_archive_session(root,a.session,seq=a.seq,find=a.find)
            else:
                if a.seq is not None or a.find is not None:
                    raise ValueError("--seq and --find require --session")
                result=read_archive(root,a.decision,a.source)
        except (ValueError,OSError,subprocess.TimeoutExpired) as exc:
            print(json.dumps({"error":str(exc)},ensure_ascii=False),file=sys.stderr)
            return 1
        print(json.dumps(result,ensure_ascii=False,indent=2))
    elif a.command=="artifacts":
        view=artifacts_view(root,a.task_id)
        print(json.dumps(view,ensure_ascii=False,indent=2))
        return 0 if view.get("found") else 1
    elif a.command=="entries":
        print(json.dumps(read_entries(root,limit=max(1,a.limit),entry_type=a.entry_type),
                         ensure_ascii=False,indent=2))
    elif a.command=="create-check":create_check(root,a.region,a.agent)
    elif a.command=="final-review":
        try:return final_review(root,a.artifacts,a.check_id,quorum_checkers=a.quorum_checkers)
        except ValueError as exc:
            print(json.dumps({"error":str(exc)},ensure_ascii=False),file=sys.stderr);return 1
    elif a.command=="verify-review":return verify_final_review(root,a.record)
    elif a.command=="usage":return subprocess.run([str(NODE),str(pathlib.Path(__file__).with_name("usage.js")),str(root),str(HOME)]).returncode
    elif a.command=="resume":resume(root,a.agent)
    elif a.command=="plan-challenge":
        try:return plan_challenge(root,a.brief,a.peer,wait=a.wait,timeout_seconds=a.timeout)
        except (ValueError,OSError) as exc:
            print(json.dumps({"error":str(exc)},ensure_ascii=False),file=sys.stderr);return 1
    elif a.command in ("plan-status","plan-cancel","plan-child"):
        try:
            if a.command=="plan-child":return planning_child(root,a.planning_id)
            print(json.dumps(planning_status(root,a.planning_id,cancel=a.command=="plan-cancel"),
                             ensure_ascii=False,indent=2))
        except (ValueError,OSError) as exc:
            print(json.dumps({"error":str(exc)},ensure_ascii=False),file=sys.stderr);return 1
    elif a.command=="review":
        if a.check_id<1:p.error("--check-id must be positive")
        review=check(root,a.request,a.provider,a.model,a.check_id);event(root,"manual_review",checker=f"check-agent-{a.check_id}",execution=review["execution"],verdict=review["verdict"]);print(json.dumps(review,ensure_ascii=False,indent=2));return 0 if review["verdict"]["approved"] else 1
    elif a.command=="note":event(root,"note",text=a.text);print("已记录交接说明")
    elif a.command=="memory":
        try:
            if a.memory_action=="add":
                result=memory_add(root,a.key,a.text)
            elif a.memory_action=="get":
                result=memory_get(root,a.key)
            else:
                result=memory_list(root)
        except NeverWriteError as exc:
            print(json.dumps({"error":str(exc),"rejected":True,"patterns":exc.patterns,
                              "hint":"store secrets in environment variables or an OS key store; "
                                     "never in main/memory/ or the handoff checkpoint"},
                             ensure_ascii=False),file=sys.stderr);return 1
        except (ValueError,OSError) as exc:
            print(json.dumps({"error":str(exc),"key":getattr(a,"key",None)},ensure_ascii=False),
                  file=sys.stderr);return 1
        print(json.dumps(result,ensure_ascii=False,indent=2))
        return 1 if (a.memory_action=="get" and not result.get("found")) else 0
    return 0
if __name__=="__main__":sys.exit(main())
