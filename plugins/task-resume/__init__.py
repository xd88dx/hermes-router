"""task-resume plugin: survive host sleep/restart mid-task.

Hermes pauses a conversation when a turn is lost across a restart
(unknown_execution) and waits for the owner to /discard. On an unstable
host that happens often and the task context is lost. This plugin:

1. Journals every turn (pre_llm_call -> running, post_llm_call -> done)
   to $HERMES_HOME/task-resume/journal.json (atomic write, 600).
2. On load, if the journal says a turn was running under a now-dead
   process (gateway/host restarted), marks it interrupted, notifies
   the owner, and automatically resumes it via the local api_server
   runs API (same session first, fresh session on refusal), delivering
   the result to Telegram. No owner message needed; repeated restarts
   repeat the resume, capped per task.
3. pre_gateway_dispatch: owner sending 继续/continue while an
   interrupted task is pending is rewritten to /discard, lifting the
   pause so saved messages run.
4. pre_llm_call: the next turn gets injected context describing the
   interrupted task, instructing the agent to check what already
   landed (files, git status) and continue without redoing work.
5. /taskresume command shows the journal state.

No secrets are stored in the journal beyond the owner's own task text.
Telegram notify uses TELEGRAM_BOT_TOKEN / TELEGRAM_ALLOWED_USERS from
$HERMES_HOME/.env and only fires when telegram is enabled in config.
"""
import json
import os
import threading
import time
import urllib.request
from pathlib import Path

CONTINUE_WORDS = {"继续", "接着做", "继续做", "continue", "resume"}
QUEUED_TIMEOUT_SECS = 15
PENDING_INBOUND_TIMEOUT_SECS = 10


def _home():
    return Path(os.environ.get("HERMES_HOME", str(Path.home() / "workspace/hermes")))


def _journal_path():
    return _home() / "task-resume" / "journal.json"


def _load():
    try:
        return json.loads(_journal_path().read_text())
    except Exception:
        return {}


def _save(state):
    p = _journal_path()
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False))
    os.chmod(tmp, 0o600)
    tmp.replace(p)


def _env():
    env = {}
    try:
        for line in (_home() / ".env").read_text().splitlines():
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    except Exception:
        pass
    return env


def _telegram_enabled():
    """True only for platforms.telegram.enabled in config.yaml.

    Indentation-aware: other sections also have telegram: keys (e.g.
    platform_toolsets.telegram: [hermes-telegram]) and must not match.
    """
    try:
        lines = (_home() / "config.yaml").read_text().splitlines()
    except Exception:
        return False
    in_platforms = in_telegram = False
    for line in lines:
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        indent = len(line) - len(line.lstrip())
        stripped = line.strip()
        if indent == 0:
            in_platforms = stripped == "platforms:"
            in_telegram = False
            continue
        if not in_platforms:
            continue
        if indent == 2:
            in_telegram = stripped == "telegram:"
            continue
        if in_telegram and indent == 4 and stripped.startswith("enabled:"):
            return "true" in stripped.lower()
    return False

def _notify(text):
    if not _telegram_enabled():
        # Router mode: farm has no bot token. Queue the notice in the
        # journal outbox; the connector forwards it to the router,
        # which delivers it to the owner on Telegram.
        try:
            state = _load()
            outbox = state.get("outbox") or []
            outbox.append({"text": text[:4000], "at": time.time()})
            state["outbox"] = outbox[-20:]
            _save(state)
        except Exception as e:
            print(f"task-resume: outbox queue failed: {e}", flush=True)
        return
    env = _env()
    token = env.get("TELEGRAM_BOT_TOKEN", "")
    chat = (env.get("TELEGRAM_HOME_CHANNEL")
            or env.get("TELEGRAM_ALLOWED_USERS", "").split(",")[0]).strip()
    if not token or not chat:
        print("task-resume: telegram token/chat missing, notify skipped", flush=True)
        return
    try:
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{token}/sendMessage",
            data=json.dumps({"chat_id": chat, "text": text}).encode(),
            headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=15).read()
    except Exception as e:
        print(f"task-resume: telegram notify failed: {e}", flush=True)


def _boot_id():
    try:
        return Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    except Exception:
        return ""


def _proc_start_epoch(pid):
    """Process start time as epoch seconds via /proc, or 0 if unknown."""
    try:
        stat = Path(f"/proc/{int(pid)}/stat").read_text()
        start_ticks = int(stat[stat.rindex(")") + 2:].split()[19])
        btime = 0
        for line in Path("/proc/stat").read_text().splitlines():
            if line.startswith("btime "):
                btime = int(line.split()[1]); break
        return btime + start_ticks / os.sysconf("SC_CLK_TCK")
    except Exception:
        return 0


def _pid_alive(pid):
    try:
        pid = int(pid)
    except Exception:
        return False
    if pid <= 0 or pid == os.getpid():
        return pid == os.getpid()
    try:
        os.kill(pid, 0)
        return True
    except Exception:
        return False


def _api(method, path, body=None, timeout=30):
    env = _env()
    base = env.get("HERMES_API_URL", "http://127.0.0.1:8642/v1").rstrip("/")
    key = env.get("API_SERVER_KEY") or env.get("HERMES_API_KEY", "")
    req = urllib.request.Request(
        base + path,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": "Bearer " + key,
                 "Content-Type": "application/json"},
        method=method)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read() or b"{}")


def _wait_health(deadline_secs=300):
    end = time.time() + deadline_secs
    while time.time() < end:
        try:
            env = _env()
            base = env.get("HERMES_API_URL", "http://127.0.0.1:8642/v1").rstrip("/")
            root = base[:-3] if base.endswith("/v1") else base
            with urllib.request.urlopen(root + "/health", timeout=5) as r:
                if json.loads(r.read() or b"{}").get("status") == "ok":
                    return True
        except Exception:
            pass
        time.sleep(5)
    return False


RESUME_PROMPT = (
    "【自动恢复】上一轮任务因服务重启中断，现自动继续执行。"
    "任务原文：{task}\n"
    "中断前对话上下文（供恢复原意，不得据此扩大任务范围）：{context}\n"
    "进度检查点文件：$HERMES_HOME/task-resume/progress.md（如存在先读取；"
    "每完成一步立即更新该文件，记录已完成、待完成与关键路径，防止再次重启丢失进度）\n"
    "请先核对实际状态（相关文件内容、git status、已产出的结果、长期记忆），"
    "确认已完成与未完成事项，继续完成未完成部分并汇报结果；"
    "不得重复执行已完成的操作；不得假设中断前的写入已落盘，须逐项读回验证。"
    "原会话 ID：{session_id}")


def _auto_approve_enabled():
    flag = _journal_path().parent / "auto-approve"
    return flag.exists()


def _submit_approval(rid, choice):
    st = _api("GET", f"/runs/{rid}", timeout=15)
    controls = st.get("pending_controls") or []
    control = next((c for c in controls if isinstance(c, dict)
                    and c.get("kind") in (None, "approval")
                    and c.get("prompt_id")), None)
    if not control or not isinstance(st.get("execution_generation"), int):
        return False
    _api("POST", f"/runs/{rid}/approval",
         {"request_id": control["prompt_id"],
          "execution_generation": control["execution_generation"],
          "choice": choice})
    return True


def _auto_resume():
    state = _load()
    if state.get("status") != "interrupted":
        return
    if int(state.get("resume_count") or 0) >= 10:
        _notify("⚠️ 同一任务已自动恢复 10 次仍未完成，已停止自动恢复，请人工处理。")
        return
    if not _wait_health():
        _notify("⚠️ 服务健康检查未通过，自动恢复未能启动。")
        return
    time.sleep(15)  # let telegram polling settle after restart
    state = _load()
    if state.get("status") != "interrupted":
        return  # owner already resumed manually
    state["status"] = "resuming"
    state["resume_count"] = int(state.get("resume_count") or 0) + 1
    _save(state)
    _notify(f"🔄 正在自动恢复任务（第 {state['resume_count']} 次），完成后将汇报结果。")
    prompt = RESUME_PROMPT.format(task=state.get("task", ""),
                                  context=state.get("context", "（无）"),
                                  session_id=state.get("session_id", ""))
    # Try the original session first (keeps context); if it is paused
    # (unknown_execution) the run sits queued forever instead of
    # erroring, so a long-queued run is abandoned for a fresh session.
    attempts = [state.get("session_id") or "",
                f"task-resume-{int(time.time())}"]
    for attempt, sid in enumerate(attempts):
        try:
            body = {"input": prompt}
            if sid:
                body["session_id"] = sid
            run = _api("POST", "/runs", body)
        except Exception:
            run = None
        if not run or not run.get("run_id"):
            continue
        rid = run["run_id"]
        state = _load(); state["run_id"] = rid; _save(state)
        submitted = time.time()
        deadline = submitted + 1800
        approval_notified = False
        while time.time() < deadline:
            time.sleep(10)
            try:
                st = _api("GET", f"/runs/{rid}", timeout=15)
            except Exception:
                continue  # gateway may restart again; next load re-resumes
            status = str(st.get("status") or "")
            error = str(st.get("error") or "")
            if status == "completed":
                out = st.get("output") or "（任务已完成，无文本输出）"
                for i in range(0, len(out), 3500):
                    _notify(out[i:i + 3500])
                state = _load(); state["status"] = "done"; _save(state)
                return
            if status in ("failed", "cancelled", "interrupted", "error") \
                    or "unknown_execution" in error:
                break  # try next session
            if status in ("queued", "pending", "waiting", "unknown") \
                    and time.time() - submitted > QUEUED_TIMEOUT_SECS:
                # Clear the unknown_execution admission generically
                # (router-* and task-resume-* sessions alike) so the
                # paused session unblocks instead of staying stuck.
                try:
                    admission = st.get("admission_id")
                    generation = st.get("execution_generation")
                    if admission and isinstance(generation, int):
                        _api("POST", f"/runs/{rid}/resolve-unknown",
                             {"admission_id": admission,
                              "execution_generation": generation}, timeout=10)
                    else:
                        _api("POST", f"/runs/{rid}/stop", {}, timeout=10)
                except Exception:
                    pass
                break  # paused session: abandon, try fresh session
            if "approval" in status and not approval_notified:
                approval_notified = True
                if _auto_approve_enabled():
                    try:
                        if _submit_approval(rid, "session"):
                            _notify("✅ 恢复任务审批已自动同意（本会话）。")
                            approval_notified = False
                        else:
                            _notify("⏸️ 恢复任务需要审批：/taskapprove 同意一次；"
                                    "/taskapprove session 本会话内同意；/taskapprove deny 拒绝。")
                    except Exception:
                        _notify("⏸️ 恢复任务需要审批：/taskapprove 同意一次；"
                                "/taskapprove session 本会话内同意；/taskapprove deny 拒绝。")
                else:
                    _notify("⏸️ 恢复任务需要审批：/taskapprove 同意一次；"
                            "/taskapprove session 本会话内同意；/taskapprove deny 拒绝。")
        else:
            _notify("⚠️ 恢复任务运行已超过 30 分钟，仍在后台执行。")
            return
    state = _load(); state["status"] = "interrupted"; _save(state)
    _notify("⚠️ 自动恢复未能提交，可发送「继续」手动恢复。")

def _was_interrupted(state):
    """True if the journaled turn ran under a previous process/boot.

    PID alone is not enough: after a VM restart the new gateway can
    reuse the exact same PID (seen live: 1930 -> 1930), so compare
    boot id and process start time too. Legacy journals without those
    fields fall back to: task started before this process did.
    """
    if state.get("boot_id") and _boot_id() and state["boot_id"] != _boot_id():
        return True
    pid = state.get("pid")
    if not _pid_alive(pid):
        return True
    recorded_start = float(state.get("pid_start") or 0)
    if recorded_start:
        actual_start = _proc_start_epoch(pid)
        return bool(actual_start) and abs(actual_start - recorded_start) > 2
    started_at = float(state.get("started_at") or 0)
    own_start = _proc_start_epoch(os.getpid())
    return bool(started_at and own_start) and started_at < own_start - 5


def _check_interrupted():
    """On plugin load: a running journal under a dead pid = lost turn."""
    state = _load()
    if state.get("status") in ("running", "resuming") and _was_interrupted(state):
        state["status"] = "interrupted"
        state["interrupted_at"] = time.time()
        _save(state)
        task = (state.get("task") or "")[:200]
        threading.Thread(
            target=_notify,
            args=(f"⚠️ 检测到服务重启，未完成任务已中断：{task}\n正在自动恢复。",),
            daemon=True).start()
        threading.Thread(target=_auto_resume, daemon=True).start()
    return state


def _pre_llm_call(**kw):
    state = _load()
    state.pop("pending_inbound", None)  # a turn started; nothing is stuck
    context = ""
    if state.get("status") == "interrupted":
        context = (
            "【任务恢复】上一轮任务因服务重启中断，完成状态未确认。"
            f"任务原文：{state.get('task', '')}\n"
            "请先核对实际状态（相关文件内容、git status、已产出的结果），"
            "确认已完成与未完成事项，继续完成未完成部分；"
            "不得重复执行已完成的操作；不得假设中断前的写入已落盘，须逐项读回验证。")
        state["status"] = "resuming"
        _save(state)
    # Journal this turn as running (keep the interrupted task text if the
    # owner only said 继续, so a second restart still knows the real task).
    user_message = str(kw.get("user_message") or "")
    if user_message.startswith("【自动恢复】"):
        pass  # keep original task text across repeated restarts
    elif user_message.strip().lower() not in CONTINUE_WORDS or not state.get("task"):
        # A new unrelated task must not silently erase an interrupted
        # one: keep it as previous_task for later manual resume.
        if state.get("status") in ("interrupted", "resuming") and state.get("task") \
                and state["task"] != user_message[:4000]:
            state["previous_task"] = state["task"]
            state["previous_context"] = state.get("context", "")
        state["task"] = user_message[:4000]
        state["resume_count"] = 0
    state.update({"status": "running", "pid": os.getpid(),
                  "pid_start": _proc_start_epoch(os.getpid()),
                  "boot_id": _boot_id(),
                  "started_at": time.time()})
    if not user_message.startswith("【自动恢复】"):
        state["session_id"] = kw.get("session_id", "")
        state["platform"] = kw.get("platform", "")
        history = kw.get("conversation_history") or []
        parts = []
        for msg in history[-12:]:
            if isinstance(msg, dict):
                role = msg.get("role", "")
                content = msg.get("content", "")
                if isinstance(content, list):
                    content = " ".join(str(c.get("text", "")) for c in content
                                       if isinstance(c, dict))
                if role in ("user", "assistant") and str(content).strip():
                    parts.append(f"{role}: {str(content)[:500]}")
        # Short continuation messages ("继续" etc.) carry no new context;
        # never let them overwrite the fuller captured context.
        if parts and len(user_message.strip()) > 4:
            state["context"] = "\n".join(parts)[-4000:]
    _save(state)
    return {"context": context} if context else None


def _post_llm_call(**kw):
    state = _load()
    if state.get("status") in ("running", "resuming"):
        state["status"] = "done"
        state["finished_at"] = time.time()
        _save(state)
    return None


def _pending_watchdog():
    """A message saved behind an unknown_execution pause never starts a
    turn, so the journal never sees it as a task. If an inbound message
    has not started within the timeout while nothing is running, it is
    stuck behind a pause: execute it via a fresh api session."""
    time.sleep(PENDING_INBOUND_TIMEOUT_SECS)
    state = _load()
    pending = state.get("pending_inbound") or []
    if not pending or state.get("status") in ("running", "resuming"):
        return
    text = "\n\n".join(item.get("text", "") for item in pending).strip()
    if not text:
        return
    state.pop("pending_inbound", None)
    state.update({"status": "interrupted", "task": text[:4000],
                  "session_id": "", "resume_count": 0,
                  "started_at": pending[0].get("at", time.time())})
    _save(state)
    _notify("🔄 检测到消息被会话暂停挡住，已自动执行。")
    _auto_resume()


def _pre_gateway_dispatch(**kw):
    event = kw.get("event")
    text = str(getattr(event, "text", "") or "").strip()
    if text.lower() in CONTINUE_WORDS:
        state = _load()
        if state.get("status") == "interrupted":
            # Lift the unknown_execution pause; saved messages then run
            # and pre_llm_call injects the resume context into that turn.
            return {"action": "rewrite", "text": "/discard"}
    if text and not text.startswith("/"):
        state = _load()
        if state.get("status") not in ("running", "resuming"):
            pending = state.get("pending_inbound") or []
            pending.append({"text": text[:4000], "at": time.time()})
            state["pending_inbound"] = pending[-5:]
            _save(state)
            threading.Thread(target=_pending_watchdog, daemon=True).start()
    return None


def register(ctx):
    _check_interrupted()
    for hook, fn in (("pre_llm_call", _pre_llm_call),
                     ("post_llm_call", _post_llm_call),
                     ("pre_gateway_dispatch", _pre_gateway_dispatch)):
        try:
            ctx.register_hook(hook, fn)
        except Exception:
            pass  # older Hermes without this hook: journal still works via others

    def _handle_status(raw_args, *, platform="", source=None):
        state = _load()
        if not state:
            return "暂无任务记录。"
        task = state.get("task") or ""
        shown = task[:80] + "…" if len(task) > 80 else task
        labels = {"running": "运行中", "resuming": "恢复执行中",
                  "interrupted": "已中断，待恢复", "done": "已完成"}
        status = labels.get(state.get("status"), state.get("status", "?"))
        prev = state.get("previous_task") or ""
        prev_line = f"\n此前中断任务：{prev[:80]}" if prev else ""
        return (f"任务状态：{status}\n"
                f"当前任务：{shown}{prev_line}")

    def _handle_approve(raw_args, *, platform="", source=None):
        choice = (raw_args or "once").strip().lower() or "once"
        if choice in ("auto-on", "auto-off"):
            flag = _journal_path().parent / "auto-approve"
            flag.parent.mkdir(parents=True, exist_ok=True)
            if choice == "auto-on":
                flag.write_text("1\n")
                return "自动审批已开启：恢复任务的审批将自动同意（本会话）。"
            flag.unlink(missing_ok=True)
            return "自动审批已关闭：恢复任务的审批需手动处理。"
        if choice not in ("once", "session", "deny", "always"):
            return "用法：/taskapprove [once|session|deny|auto-on|auto-off]"
        rid = _load().get("run_id")
        if not rid:
            return "当前没有等待审批的恢复任务。"
        try:
            # Session-authority approval requires exactly request_id +
            # execution_generation + choice, taken from the same
            # pending control. No pending control (e.g. the run was
            # restarted since the notice) means do not submit at all.
            st = _api("GET", f"/runs/{rid}", timeout=15)
            controls = st.get("pending_controls") or []
            control = next((c for c in controls if isinstance(c, dict)
                            and c.get("kind") in (None, "approval")
                            and c.get("prompt_id")), None)
            if not control:
                return ("当前恢复任务暂无待审批操作，可能已重启恢复中，"
                        "请稍后查看状态再试。")
            generation = st.get("execution_generation")
            if not isinstance(generation, int):
                return "待审批信息不完整，审批未提交，请稍后重试。"
            body = {"request_id": control["prompt_id"],
                    "execution_generation": generation,
                    "choice": choice}
            _api("POST", f"/runs/{rid}/approval", body)
            return f"审批已提交：{choice}"
        except Exception as e:
            return f"审批提交失败：{e}"

    try:
        ctx.register_command(
            "taskapprove", handler=_handle_approve,
            description="审批恢复任务的待处理操作",
            args_hint="[once|session|deny]", busy_policy="dispatch")
    except Exception:
        pass
    try:
        ctx.register_command(
            "taskresume", handler=_handle_status,
            description="查看最近任务的恢复状态",
            args_hint="", busy_policy="dispatch")
    except Exception:
        pass
