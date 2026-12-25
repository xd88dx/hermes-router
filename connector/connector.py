#!/usr/bin/env python3
"""Hermes farm connector (stdlib only): outbound WSS to router, calls local Hermes api_server.

Env (.env next to this file, 600):
  ROUTER_HOST, ROUTER_PORT=26511, FARM_ID=A1, FARM_GROUP=A, FARM_KEY=...
  ROUTER_CERT_SHA256=<hex fingerprint pinned>
  HERMES_API_URL=http://127.0.0.1:8642/v1, HERMES_API_KEY=... (or HERMES_ENV=/path/.env to read API_SERVER_KEY)
  HERMES_HOME=/home/hatch/workspace/hermes (memories under $HERMES_HOME/memories)
  REPORT_PORT=18790, ECHO=1 for fake farm testing
Outbound proxy: https_proxy env (CONNECT tunnel) when set.
"""
import base64
import tempfile
import hashlib
import json
import os
import re
import socket
import subprocess
import ssl
import struct
import sys
import threading
import time
import urllib.parse
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

BASE = Path(__file__).resolve().parent
VERSION = "1.4.9"


def load_env():
    env = dict(os.environ)
    p = BASE / ".env"
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env.setdefault(k.strip(), v.strip())
    if "HERMES_API_KEY" not in env and env.get("HERMES_ENV"):
        for line in Path(env["HERMES_ENV"]).read_text().splitlines():
            if line.startswith("API_SERVER_KEY="):
                env["HERMES_API_KEY"] = line.split("=", 1)[1].strip()
    return env


ENV = load_env()
FARM_ID = ENV.get("FARM_ID", "")
FARM_GROUP = ENV.get("FARM_GROUP", "")
MEM_DIR = Path(ENV.get("HERMES_HOME", str(Path.home() / "workspace/hermes"))) / "memories"
STATE_FILE = BASE / "connector-state.json"


def mem_files():
    MEM_DIR.mkdir(parents=True, exist_ok=True)
    out = {}
    for n in ("MEMORY.md", "USER.md"):
        p = MEM_DIR / n
        out[n] = p.read_text() if p.exists() else ""
    return out


def mem_hash(files):
    return hashlib.sha256((files["MEMORY.md"] + "\0" + files["USER.md"]).encode()).hexdigest()


def load_state():
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text())
    return {"memory_version": 0}


def save_state(s):
    STATE_FILE.write_text(json.dumps(s))
    os.chmod(STATE_FILE, 0o600)  # may hold the wake secret during permanent direct


class WSClient:
    """Minimal WebSocket client: text frames, ping/pong, fragmentation reassembly."""

    def __init__(self, host, port):
        self.host, self.port = host, port
        self.sock = None
        self.buf = b""
        self.lock = threading.Lock()
        # Last frame received from the router (any opcode, incl. the
        # router's 20s WS ping). This is the end-to-end liveness signal:
        # a half-open WSS stops delivering frames while the process and
        # its local ports still look healthy.
        self.last_frame_at = 0.0

    def connect(self):
        proxy = ENV.get("https_proxy") or ENV.get("http_proxy") or ""
        if self.host in ("127.0.0.1", "localhost", "::1"):
            proxy = ""
        if proxy:
            u = urllib.parse.urlparse(proxy)
            raw = socket.create_connection((u.hostname, u.port or 3128), timeout=20)
            target = f"{self.host}:{self.port}"
            lines = [f"CONNECT {target} HTTP/1.1", f"Host: {target}", "Proxy-Connection: Keep-Alive"]
            if u.username:
                cred = f"{urllib.parse.unquote(u.username)}:{urllib.parse.unquote(u.password or '')}"
                lines.append("Proxy-Authorization: Basic " + base64.b64encode(cred.encode()).decode())
            raw.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
            buf = b""
            while b"\r\n\r\n" not in buf:
                chunk = raw.recv(4096)
                if not chunk:
                    raise ConnectionError("proxy closed during CONNECT")
                buf += chunk
            head, _, rest = buf.partition(b"\r\n\r\n")
            if b" 200" not in head.split(b"\r\n", 1)[0]:
                raise ConnectionError(f"CONNECT failed: {head.splitlines()[0]!r}")
            self.buf = rest
        else:
            raw = socket.create_connection((self.host, self.port), timeout=20)
            self.buf = b""
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE  # pinned by fingerprint below
        self.sock = ctx.wrap_socket(raw, server_hostname=self.host)
        pin = ENV.get("ROUTER_CERT_SHA256", "").lower().replace(":", "")
        if pin:
            der = self.sock.getpeercert(binary_form=True)
            actual = hashlib.sha256(der).hexdigest()
            if actual != pin:
                raise ConnectionError(f"router cert fingerprint mismatch: {actual}")
        key = base64.b64encode(os.urandom(16)).decode()
        req = (
            f"GET / HTTP/1.1\r\nHost: {self.host}:{self.port}\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
        )
        self.sock.sendall(req.encode())
        buf = self.buf
        while b"\r\n\r\n" not in buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("closed during WS handshake")
            buf += chunk
        head, _, self.buf = buf.partition(b"\r\n\r\n")
        if b" 101" not in head.split(b"\r\n", 1)[0]:
            raise ConnectionError(f"WS handshake failed: {head.splitlines()[0]!r}")
        self.sock.settimeout(None)
        self.last_frame_at = time.time()

    def _read_exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def send_text(self, text):
        data = text.encode()
        mask = os.urandom(4)
        header = bytearray([0x81])
        if len(data) < 126:
            header.append(0x80 | len(data))
        elif len(data) < 65536:
            header.append(0x80 | 126)
            header += struct.pack(">H", len(data))
        else:
            header.append(0x80 | 127)
            header += struct.pack(">Q", len(data))
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        with self.lock:
            self.sock.sendall(bytes(header) + mask + masked)

    def _send_frame(self, opcode, data=b""):
        mask = os.urandom(4)
        header = bytes([0x80 | opcode, 0x80 | len(data)])
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        with self.lock:
            self.sock.sendall(header + mask + masked)

    def recv_text(self):
        payload = b""
        while True:
            h = self._read_exact(2)
            fin, opcode = h[0] & 0x80, h[0] & 0x0F
            masked, length = h[1] & 0x80, h[1] & 0x7F
            if length == 126:
                length = struct.unpack(">H", self._read_exact(2))[0]
            elif length == 127:
                length = struct.unpack(">Q", self._read_exact(8))[0]
            mask = self._read_exact(4) if masked else None
            data = self._read_exact(length) if length else b""
            self.last_frame_at = time.time()
            if mask:
                data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
            if opcode == 0x9:  # ping
                self._send_frame(0xA, data)
                continue
            if opcode == 0x8:
                raise ConnectionError("close frame")
            if opcode in (0x1, 0x2, 0x0):
                payload += data
                if fin:
                    return payload.decode()
            # pong etc ignored

    def close(self):
        try:
            self.sock.close()
        except Exception:
            pass


DIRECT_PLUGIN_CODE = '''
"""router-direct plugin: /router hands the bot back to hermes-router."""
import json
import os
import urllib.request
from pathlib import Path


def _owner_id():
    env = Path(os.environ.get("HERMES_HOME", str(Path.home() / "workspace/hermes"))) / ".env"
    try:
        for line in env.read_text().splitlines():
            if line.startswith("TELEGRAM_ALLOWED_USERS="):
                return line.split("=", 1)[1].strip().split(",")[0].strip()
    except Exception:
        pass
    return ""


def register(ctx):
    def _handle_router(raw_args, *, platform="", source=None):
        if platform and platform != "telegram":
            return "直连模式下在 Telegram 里发 /router 切回。"
        owner = _owner_id()
        uid = str(getattr(source, "user_id", "") or "")
        if owner and uid and uid != owner:
            return "只有主人能切回路由。"
        arg = (raw_args or "").strip().lower()
        if arg in ("sync", "同步"):
            sync = True
        elif arg in ("nosync", "直接", "不步"):
            sync = False
        else:
            choice = ctx.ask_choice("切回路由？", [
                {"value": "sync", "label": "切回并同步经验到同组"},
                {"value": "plain", "label": "直接切回"},
            ])
            if choice is None:
                return "已取消，仍在直连。发 /router sync 可直接同步切回。"
            sync = choice == "sync"
        try:
            req = urllib.request.Request(
                "http://127.0.0.1:18790/direct-return",
                data=json.dumps({"reason": "主人切回", "sync": sync}).encode(),
                headers={"Content-Type": "application/json"})
            urllib.request.urlopen(req, timeout=5).read()
        except Exception as e:
            return f"切回失败：{e}。稍后再发 /router。"
        return "正在切回路由并同步经验…" if sync else "正在切回路由…"

    ctx.register_command(
        "router", handler=_handle_router,
        description="切回 hermes-router 路由模式（可选同步经验到同组）",
        args_hint="[sync]",
        busy_policy="dispatch",
    )
'''


TASK_RESUME_PLUGIN_YAML = 'name: task-resume\nversion: 1.1.20\ndescription: Journal each turn; after a host/gateway restart, notify the owner and auto-resume the interrupted task on 继续\n'
TASK_RESUME_PLUGIN_CODE = '"""task-resume plugin: survive host sleep/restart mid-task.\n\nHermes pauses a conversation when a turn is lost across a restart\n(unknown_execution) and waits for the owner to /discard. On an unstable\nhost that happens often and the task context is lost. This plugin:\n\n1. Journals every turn (pre_llm_call -> running, post_llm_call -> done)\n   to $HERMES_HOME/task-resume/journal.json (atomic write, 600).\n2. On load, if the journal says a turn was running under a now-dead\n   process (gateway/host restarted), marks it interrupted, notifies\n   the owner, and automatically resumes it via the local api_server\n   runs API (same session first, fresh session on refusal), delivering\n   the result to Telegram. No owner message needed; repeated restarts\n   repeat the resume, capped per task.\n3. pre_gateway_dispatch: owner sending 继续/continue while an\n   interrupted task is pending is rewritten to /discard, lifting the\n   pause so saved messages run.\n4. pre_llm_call: the next turn gets injected context describing the\n   interrupted task, instructing the agent to check what already\n   landed (files, git status) and continue without redoing work.\n5. /taskresume command shows the journal state.\n\nNo secrets are stored in the journal beyond the owner\'s own task text.\nTelegram notify uses TELEGRAM_BOT_TOKEN / TELEGRAM_ALLOWED_USERS from\n$HERMES_HOME/.env and only fires when telegram is enabled in config.\n"""\nimport json\nimport os\nimport threading\nimport time\nimport urllib.request\nfrom pathlib import Path\n\nCONTINUE_WORDS = {"继续", "接着做", "继续做", "continue", "resume"}\nQUEUED_TIMEOUT_SECS = 15\nPENDING_INBOUND_TIMEOUT_SECS = 10\n\n\ndef _home():\n    return Path(os.environ.get("HERMES_HOME", str(Path.home() / "workspace/hermes")))\n\n\ndef _journal_path():\n    return _home() / "task-resume" / "journal.json"\n\n\ndef _load():\n    try:\n        return json.loads(_journal_path().read_text())\n    except Exception:\n        return {}\n\n\ndef _save(state):\n    p = _journal_path()\n    p.parent.mkdir(parents=True, exist_ok=True)\n    tmp = p.with_suffix(".tmp")\n    tmp.write_text(json.dumps(state, ensure_ascii=False))\n    os.chmod(tmp, 0o600)\n    tmp.replace(p)\n\n\ndef _env():\n    env = {}\n    try:\n        for line in (_home() / ".env").read_text().splitlines():\n            if "=" in line and not line.startswith("#"):\n                k, v = line.split("=", 1)\n                env[k.strip()] = v.strip()\n    except Exception:\n        pass\n    return env\n\n\ndef _telegram_enabled():\n    """True only for platforms.telegram.enabled in config.yaml.\n\n    Indentation-aware: other sections also have telegram: keys (e.g.\n    platform_toolsets.telegram: [hermes-telegram]) and must not match.\n    """\n    try:\n        lines = (_home() / "config.yaml").read_text().splitlines()\n    except Exception:\n        return False\n    in_platforms = in_telegram = False\n    for line in lines:\n        if not line.strip() or line.lstrip().startswith("#"):\n            continue\n        indent = len(line) - len(line.lstrip())\n        stripped = line.strip()\n        if indent == 0:\n            in_platforms = stripped == "platforms:"\n            in_telegram = False\n            continue\n        if not in_platforms:\n            continue\n        if indent == 2:\n            in_telegram = stripped == "telegram:"\n            continue\n        if in_telegram and indent == 4 and stripped.startswith("enabled:"):\n            return "true" in stripped.lower()\n    return False\n\ndef _notify(text):\n    if not _telegram_enabled():\n        # Router mode: farm has no bot token. Queue the notice in the\n        # journal outbox; the connector forwards it to the router,\n        # which delivers it to the owner on Telegram.\n        try:\n            state = _load()\n            outbox = state.get("outbox") or []\n            outbox.append({"text": text[:4000], "at": time.time()})\n            state["outbox"] = outbox[-20:]\n            _save(state)\n        except Exception as e:\n            print(f"task-resume: outbox queue failed: {e}", flush=True)\n        return\n    env = _env()\n    token = env.get("TELEGRAM_BOT_TOKEN", "")\n    chat = (env.get("TELEGRAM_HOME_CHANNEL")\n            or env.get("TELEGRAM_ALLOWED_USERS", "").split(",")[0]).strip()\n    if not token or not chat:\n        print("task-resume: telegram token/chat missing, notify skipped", flush=True)\n        return\n    try:\n        req = urllib.request.Request(\n            f"https://api.telegram.org/bot{token}/sendMessage",\n            data=json.dumps({"chat_id": chat, "text": text}).encode(),\n            headers={"Content-Type": "application/json"})\n        urllib.request.urlopen(req, timeout=15).read()\n    except Exception as e:\n        print(f"task-resume: telegram notify failed: {e}", flush=True)\n\n\ndef _boot_id():\n    try:\n        return Path("/proc/sys/kernel/random/boot_id").read_text().strip()\n    except Exception:\n        return ""\n\n\ndef _proc_start_epoch(pid):\n    """Process start time as epoch seconds via /proc, or 0 if unknown."""\n    try:\n        stat = Path(f"/proc/{int(pid)}/stat").read_text()\n        start_ticks = int(stat[stat.rindex(")") + 2:].split()[19])\n        btime = 0\n        for line in Path("/proc/stat").read_text().splitlines():\n            if line.startswith("btime "):\n                btime = int(line.split()[1]); break\n        return btime + start_ticks / os.sysconf("SC_CLK_TCK")\n    except Exception:\n        return 0\n\n\ndef _pid_alive(pid):\n    try:\n        pid = int(pid)\n    except Exception:\n        return False\n    if pid <= 0 or pid == os.getpid():\n        return pid == os.getpid()\n    try:\n        os.kill(pid, 0)\n        return True\n    except Exception:\n        return False\n\n\ndef _api(method, path, body=None, timeout=30):\n    env = _env()\n    base = env.get("HERMES_API_URL", "http://127.0.0.1:8642/v1").rstrip("/")\n    key = env.get("API_SERVER_KEY") or env.get("HERMES_API_KEY", "")\n    req = urllib.request.Request(\n        base + path,\n        data=json.dumps(body).encode() if body is not None else None,\n        headers={"Authorization": "Bearer " + key,\n                 "Content-Type": "application/json"},\n        method=method)\n    with urllib.request.urlopen(req, timeout=timeout) as r:\n        return json.loads(r.read() or b"{}")\n\n\ndef _wait_health(deadline_secs=300):\n    end = time.time() + deadline_secs\n    while time.time() < end:\n        try:\n            env = _env()\n            base = env.get("HERMES_API_URL", "http://127.0.0.1:8642/v1").rstrip("/")\n            root = base[:-3] if base.endswith("/v1") else base\n            with urllib.request.urlopen(root + "/health", timeout=5) as r:\n                if json.loads(r.read() or b"{}").get("status") == "ok":\n                    return True\n        except Exception:\n            pass\n        time.sleep(5)\n    return False\n\n\nRESUME_PROMPT = (\n    "【自动恢复】上一轮任务因服务重启中断，现自动继续执行。"\n    "任务原文：{task}\\n"\n    "中断前对话上下文（供恢复原意，不得据此扩大任务范围）：{context}\\n"\n    "进度检查点文件：$HERMES_HOME/task-resume/progress.md（如存在先读取；"\n    "每完成一步立即更新该文件，记录已完成、待完成与关键路径，防止再次重启丢失进度）\\n"\n    "请先核对实际状态（相关文件内容、git status、已产出的结果、长期记忆），"\n    "确认已完成与未完成事项，继续完成未完成部分并汇报结果；"\n    "不得重复执行已完成的操作；不得假设中断前的写入已落盘，须逐项读回验证。"\n    "原会话 ID：{session_id}")\n\n\ndef _auto_approve_enabled():\n    flag = _journal_path().parent / "auto-approve"\n    return flag.exists()\n\n\ndef _submit_approval(rid, choice):\n    st = _api("GET", f"/runs/{rid}", timeout=15)\n    controls = st.get("pending_controls") or []\n    control = next((c for c in controls if isinstance(c, dict)\n                    and c.get("kind") in (None, "approval")\n                    and c.get("prompt_id")), None)\n    if not control or not isinstance(st.get("execution_generation"), int):\n        return False\n    _api("POST", f"/runs/{rid}/approval",\n         {"request_id": control["prompt_id"],\n          "execution_generation": control["execution_generation"],\n          "choice": choice})\n    return True\n\n\ndef _auto_resume():\n    state = _load()\n    if state.get("status") != "interrupted":\n        return\n    if int(state.get("resume_count") or 0) >= 10:\n        _notify("⚠️ 同一任务已自动恢复 10 次仍未完成，已停止自动恢复，请人工处理。")\n        return\n    if not _wait_health():\n        _notify("⚠️ 服务健康检查未通过，自动恢复未能启动。")\n        return\n    time.sleep(15)  # let telegram polling settle after restart\n    state = _load()\n    if state.get("status") != "interrupted":\n        return  # owner already resumed manually\n    state["status"] = "resuming"\n    state["resume_count"] = int(state.get("resume_count") or 0) + 1\n    _save(state)\n    _notify(f"🔄 正在自动恢复任务（第 {state[\'resume_count\']} 次），完成后将汇报结果。")\n    prompt = RESUME_PROMPT.format(task=state.get("task", ""),\n                                  context=state.get("context", "（无）"),\n                                  session_id=state.get("session_id", ""))\n    # Try the original session first (keeps context); if it is paused\n    # (unknown_execution) the run sits queued forever instead of\n    # erroring, so a long-queued run is abandoned for a fresh session.\n    attempts = [state.get("session_id") or "",\n                f"task-resume-{int(time.time())}"]\n    for attempt, sid in enumerate(attempts):\n        try:\n            body = {"input": prompt}\n            if sid:\n                body["session_id"] = sid\n            run = _api("POST", "/runs", body)\n        except Exception:\n            run = None\n        if not run or not run.get("run_id"):\n            continue\n        rid = run["run_id"]\n        state = _load(); state["run_id"] = rid; _save(state)\n        submitted = time.time()\n        deadline = submitted + 1800\n        approval_notified = False\n        while time.time() < deadline:\n            time.sleep(10)\n            try:\n                st = _api("GET", f"/runs/{rid}", timeout=15)\n            except Exception:\n                continue  # gateway may restart again; next load re-resumes\n            status = str(st.get("status") or "")\n            error = str(st.get("error") or "")\n            if status == "completed":\n                out = st.get("output") or "（任务已完成，无文本输出）"\n                for i in range(0, len(out), 3500):\n                    _notify(out[i:i + 3500])\n                state = _load(); state["status"] = "done"; _save(state)\n                return\n            if status in ("failed", "cancelled", "interrupted", "error") \\\n                    or "unknown_execution" in error:\n                break  # try next session\n            if status in ("queued", "pending", "waiting", "unknown") \\\n                    and time.time() - submitted > QUEUED_TIMEOUT_SECS:\n                # Clear the unknown_execution admission generically\n                # (router-* and task-resume-* sessions alike) so the\n                # paused session unblocks instead of staying stuck.\n                try:\n                    admission = st.get("admission_id")\n                    generation = st.get("execution_generation")\n                    if admission and isinstance(generation, int):\n                        _api("POST", f"/runs/{rid}/resolve-unknown",\n                             {"admission_id": admission,\n                              "execution_generation": generation}, timeout=10)\n                    else:\n                        _api("POST", f"/runs/{rid}/stop", {}, timeout=10)\n                except Exception:\n                    pass\n                break  # paused session: abandon, try fresh session\n            if "approval" in status and not approval_notified:\n                approval_notified = True\n                if _auto_approve_enabled():\n                    try:\n                        if _submit_approval(rid, "session"):\n                            _notify("✅ 恢复任务审批已自动同意（本会话）。")\n                            approval_notified = False\n                        else:\n                            _notify("⏸️ 恢复任务需要审批：/taskapprove 同意一次；"\n                                    "/taskapprove session 本会话内同意；/taskapprove deny 拒绝。")\n                    except Exception:\n                        _notify("⏸️ 恢复任务需要审批：/taskapprove 同意一次；"\n                                "/taskapprove session 本会话内同意；/taskapprove deny 拒绝。")\n                else:\n                    _notify("⏸️ 恢复任务需要审批：/taskapprove 同意一次；"\n                            "/taskapprove session 本会话内同意；/taskapprove deny 拒绝。")\n        else:\n            _notify("⚠️ 恢复任务运行已超过 30 分钟，仍在后台执行。")\n            return\n    state = _load(); state["status"] = "interrupted"; _save(state)\n    _notify("⚠️ 自动恢复未能提交，可发送「继续」手动恢复。")\n\ndef _was_interrupted(state):\n    """True if the journaled turn ran under a previous process/boot.\n\n    PID alone is not enough: after a VM restart the new gateway can\n    reuse the exact same PID (seen live: 1930 -> 1930), so compare\n    boot id and process start time too. Legacy journals without those\n    fields fall back to: task started before this process did.\n    """\n    if state.get("boot_id") and _boot_id() and state["boot_id"] != _boot_id():\n        return True\n    pid = state.get("pid")\n    if not _pid_alive(pid):\n        return True\n    recorded_start = float(state.get("pid_start") or 0)\n    if recorded_start:\n        actual_start = _proc_start_epoch(pid)\n        return bool(actual_start) and abs(actual_start - recorded_start) > 2\n    started_at = float(state.get("started_at") or 0)\n    own_start = _proc_start_epoch(os.getpid())\n    return bool(started_at and own_start) and started_at < own_start - 5\n\n\ndef _check_interrupted():\n    """On plugin load: a running journal under a dead pid = lost turn."""\n    state = _load()\n    if state.get("status") in ("running", "resuming") and _was_interrupted(state):\n        state["status"] = "interrupted"\n        state["interrupted_at"] = time.time()\n        _save(state)\n        task = (state.get("task") or "")[:200]\n        threading.Thread(\n            target=_notify,\n            args=(f"⚠️ 检测到服务重启，未完成任务已中断：{task}\\n正在自动恢复。",),\n            daemon=True).start()\n        threading.Thread(target=_auto_resume, daemon=True).start()\n    return state\n\n\ndef _pre_llm_call(**kw):\n    state = _load()\n    state.pop("pending_inbound", None)  # a turn started; nothing is stuck\n    context = ""\n    if state.get("status") == "interrupted":\n        context = (\n            "【任务恢复】上一轮任务因服务重启中断，完成状态未确认。"\n            f"任务原文：{state.get(\'task\', \'\')}\\n"\n            "请先核对实际状态（相关文件内容、git status、已产出的结果），"\n            "确认已完成与未完成事项，继续完成未完成部分；"\n            "不得重复执行已完成的操作；不得假设中断前的写入已落盘，须逐项读回验证。")\n        state["status"] = "resuming"\n        _save(state)\n    # Journal this turn as running (keep the interrupted task text if the\n    # owner only said 继续, so a second restart still knows the real task).\n    user_message = str(kw.get("user_message") or "")\n    if user_message.startswith("【自动恢复】"):\n        pass  # keep original task text across repeated restarts\n    elif user_message.strip().lower() not in CONTINUE_WORDS or not state.get("task"):\n        # A new unrelated task must not silently erase an interrupted\n        # one: keep it as previous_task for later manual resume.\n        if state.get("status") in ("interrupted", "resuming") and state.get("task") \\\n                and state["task"] != user_message[:4000]:\n            state["previous_task"] = state["task"]\n            state["previous_context"] = state.get("context", "")\n        state["task"] = user_message[:4000]\n        state["resume_count"] = 0\n    state.update({"status": "running", "pid": os.getpid(),\n                  "pid_start": _proc_start_epoch(os.getpid()),\n                  "boot_id": _boot_id(),\n                  "started_at": time.time()})\n    if not user_message.startswith("【自动恢复】"):\n        state["session_id"] = kw.get("session_id", "")\n        state["platform"] = kw.get("platform", "")\n        history = kw.get("conversation_history") or []\n        parts = []\n        for msg in history[-12:]:\n            if isinstance(msg, dict):\n                role = msg.get("role", "")\n                content = msg.get("content", "")\n                if isinstance(content, list):\n                    content = " ".join(str(c.get("text", "")) for c in content\n                                       if isinstance(c, dict))\n                if role in ("user", "assistant") and str(content).strip():\n                    parts.append(f"{role}: {str(content)[:500]}")\n        # Short continuation messages ("继续" etc.) carry no new context;\n        # never let them overwrite the fuller captured context.\n        if parts and len(user_message.strip()) > 4:\n            state["context"] = "\\n".join(parts)[-4000:]\n    _save(state)\n    return {"context": context} if context else None\n\n\ndef _post_llm_call(**kw):\n    state = _load()\n    if state.get("status") in ("running", "resuming"):\n        state["status"] = "done"\n        state["finished_at"] = time.time()\n        _save(state)\n    return None\n\n\ndef _pending_watchdog():\n    """A message saved behind an unknown_execution pause never starts a\n    turn, so the journal never sees it as a task. If an inbound message\n    has not started within the timeout while nothing is running, it is\n    stuck behind a pause: execute it via a fresh api session."""\n    time.sleep(PENDING_INBOUND_TIMEOUT_SECS)\n    state = _load()\n    pending = state.get("pending_inbound") or []\n    if not pending or state.get("status") in ("running", "resuming"):\n        return\n    text = "\\n\\n".join(item.get("text", "") for item in pending).strip()\n    if not text:\n        return\n    state.pop("pending_inbound", None)\n    state.update({"status": "interrupted", "task": text[:4000],\n                  "session_id": "", "resume_count": 0,\n                  "started_at": pending[0].get("at", time.time())})\n    _save(state)\n    _notify("🔄 检测到消息被会话暂停挡住，已自动执行。")\n    _auto_resume()\n\n\ndef _pre_gateway_dispatch(**kw):\n    event = kw.get("event")\n    text = str(getattr(event, "text", "") or "").strip()\n    if text.lower() in CONTINUE_WORDS:\n        state = _load()\n        if state.get("status") == "interrupted":\n            # Lift the unknown_execution pause; saved messages then run\n            # and pre_llm_call injects the resume context into that turn.\n            return {"action": "rewrite", "text": "/discard"}\n    if text and not text.startswith("/"):\n        state = _load()\n        if state.get("status") not in ("running", "resuming"):\n            pending = state.get("pending_inbound") or []\n            pending.append({"text": text[:4000], "at": time.time()})\n            state["pending_inbound"] = pending[-5:]\n            _save(state)\n            threading.Thread(target=_pending_watchdog, daemon=True).start()\n    return None\n\n\ndef register(ctx):\n    _check_interrupted()\n    for hook, fn in (("pre_llm_call", _pre_llm_call),\n                     ("post_llm_call", _post_llm_call),\n                     ("pre_gateway_dispatch", _pre_gateway_dispatch)):\n        try:\n            ctx.register_hook(hook, fn)\n        except Exception:\n            pass  # older Hermes without this hook: journal still works via others\n\n    def _handle_status(raw_args, *, platform="", source=None):\n        state = _load()\n        if not state:\n            return "暂无任务记录。"\n        task = state.get("task") or ""\n        shown = task[:80] + "…" if len(task) > 80 else task\n        labels = {"running": "运行中", "resuming": "恢复执行中",\n                  "interrupted": "已中断，待恢复", "done": "已完成"}\n        status = labels.get(state.get("status"), state.get("status", "?"))\n        prev = state.get("previous_task") or ""\n        prev_line = f"\\n此前中断任务：{prev[:80]}" if prev else ""\n        return (f"任务状态：{status}\\n"\n                f"当前任务：{shown}{prev_line}")\n\n    def _handle_approve(raw_args, *, platform="", source=None):\n        choice = (raw_args or "once").strip().lower() or "once"\n        if choice in ("auto-on", "auto-off"):\n            flag = _journal_path().parent / "auto-approve"\n            flag.parent.mkdir(parents=True, exist_ok=True)\n            if choice == "auto-on":\n                flag.write_text("1\\n")\n                return "自动审批已开启：恢复任务的审批将自动同意（本会话）。"\n            flag.unlink(missing_ok=True)\n            return "自动审批已关闭：恢复任务的审批需手动处理。"\n        if choice not in ("once", "session", "deny", "always"):\n            return "用法：/taskapprove [once|session|deny|auto-on|auto-off]"\n        rid = _load().get("run_id")\n        if not rid:\n            return "当前没有等待审批的恢复任务。"\n        try:\n            # Session-authority approval requires exactly request_id +\n            # execution_generation + choice, taken from the same\n            # pending control. No pending control (e.g. the run was\n            # restarted since the notice) means do not submit at all.\n            st = _api("GET", f"/runs/{rid}", timeout=15)\n            controls = st.get("pending_controls") or []\n            control = next((c for c in controls if isinstance(c, dict)\n                            and c.get("kind") in (None, "approval")\n                            and c.get("prompt_id")), None)\n            if not control:\n                return ("当前恢复任务暂无待审批操作，可能已重启恢复中，"\n                        "请稍后查看状态再试。")\n            generation = st.get("execution_generation")\n            if not isinstance(generation, int):\n                return "待审批信息不完整，审批未提交，请稍后重试。"\n            body = {"request_id": control["prompt_id"],\n                    "execution_generation": generation,\n                    "choice": choice}\n            _api("POST", f"/runs/{rid}/approval", body)\n            return f"审批已提交：{choice}"\n        except Exception as e:\n            return f"审批提交失败：{e}"\n\n    try:\n        ctx.register_command(\n            "taskapprove", handler=_handle_approve,\n            description="审批恢复任务的待处理操作",\n            args_hint="[once|session|deny]", busy_policy="dispatch")\n    except Exception:\n        pass\n    try:\n        ctx.register_command(\n            "taskresume", handler=_handle_status,\n            description="查看最近任务的恢复状态",\n            args_hint="", busy_policy="dispatch")\n    except Exception:\n        pass\n'


class Connector:
    def __init__(self):
        self.ws = None
        self.connected = False
        self.busy = False
        self.state = load_state()
        self.report_queue = []
        self.current_run = None
        self._whisper = None
        self.started_at = time.time()
        self.run_started = 0
        self.run_last_event = 0
        self.run_last_kind = ""
        self.direct_session = None
        self.direct_timer = None
        self.direct_lock = threading.Lock()
        self.connected_since = 0.0
        self.last_heartbeat_at = 0.0
        self.disconnects = 0
        self.last_disconnect_at = 0.0
        self.last_error = ""

    def status_payload(self):
        """End-to-end router link state for the local watchdog.

        ok = WSS connected and a router frame (ping every 20s, or any
        message) arrived within 45s. A 45s grace after (re)connect
        covers the wait for the first ping.
        """
        now = time.time()
        last_frame = self.ws.last_frame_at if self.ws else 0.0
        frame_age = int(now - last_frame) if last_frame else None
        grace = bool(self.connected_since) and now - self.connected_since < 45
        ok = bool(self.connected) and (grace or (frame_age is not None and frame_age <= 45))
        return {"ok": ok, "connected": bool(self.connected), "version": VERSION,
                "connected_since": int(self.connected_since) or None,
                "last_router_frame_secs_ago": frame_age,
                "last_heartbeat_secs_ago": int(now - self.last_heartbeat_at) if self.last_heartbeat_at else None,
                "disconnects": self.disconnects,
                "last_disconnect_at": int(self.last_disconnect_at) or None,
                "last_error": self.last_error}

    def send(self, typ, payload):
        self.ws.send_text(json.dumps({"type": typ, "id": str(uuid.uuid4()), "ts": time.time(), "payload": payload}))

    def push_memory(self, base_version=None, force=False):
        files = mem_files()
        self.send("memory_push", {"base_version": self.state.get("memory_version", 0) if base_version is None else base_version,
                                  "force": force, "hash": mem_hash(files), "files": files})

    def apply_memory(self, snap):
        files = mem_files()
        if mem_hash(files) != snap["hash"]:
            backup = MEM_DIR / f"backup-{int(time.time())}"
            backup.mkdir(exist_ok=True)
            for n, c in files.items():
                (backup / n).write_text(c)
            for n, c in snap["files"].items():
                (MEM_DIR / n).write_text(c)
            print(f"memory synced to v{snap['version']}", flush=True)
        self.state["memory_version"] = snap["version"]
        save_state(self.state)

    def _api(self, method, path, body=None, timeout=30):
        base = ENV.get("HERMES_API_URL", "http://127.0.0.1:8642/v1")
        req = urllib.request.Request(base + path, method=method,
            data=json.dumps(body).encode() if body is not None else None,
            headers={"Authorization": "Bearer " + ENV.get("HERMES_API_KEY", ""),
                     "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.load(r)

    def transcribe(self, voice):
        """Voice -> text via local faster-whisper (connector venv)."""
        try:
            from faster_whisper import WhisperModel
        except ImportError:
            raise RuntimeError("语音转文字未安装（faster-whisper），请主人发文字或联系糯糯装 STT")
        if self._whisper is None:
            self._whisper = WhisperModel(ENV.get("WHISPER_MODEL", "base"), device="cpu", compute_type="int8")
        import subprocess, wave
        import numpy as np
        data = base64.b64decode(voice["data"])
        with tempfile.NamedTemporaryFile(suffix=".ogg", delete=False) as f:
            f.write(data); src = f.name
        wav = src + ".wav"
        try:
            subprocess.run(["ffmpeg", "-y", "-i", src, "-ar", "16000", "-ac", "1", wav],
                           check=True, capture_output=True, timeout=120)
            w = wave.open(wav)
            audio = np.frombuffer(w.readframes(w.getnframes()), dtype=np.int16).astype(np.float32) / 32768
            segments, _info = self._whisper.transcribe(audio, language=ENV.get("WHISPER_LANG", "zh"))
            return "".join(s.text for s in segments).strip()
        finally:
            for path in (src, wav):
                try: os.unlink(path)
                except OSError: pass

    def call_hermes(self, context, text, images=None, session_id=None, model=None):
        if ENV.get("ECHO") == "1":
            suffix = f" [图片x{len(images)}]" if images else ""
            return f"echo({FARM_ID}): {text}{suffix}"
        # Runs API: approval.request events surface here so the router can ask
        # the owner on TG even if they have switched to another farm.
        user_content = text
        if images:
            parts = [{"type": "text", "text": text or "请看这张图片"}]
            for img in images:
                parts.append({"type": "image_url",
                              "image_url": {"url": f"data:{img.get('mime','image/jpeg')};base64,{img['data']}"}})
            user_content = parts
        messages = context + [{"role": "user", "content": user_content}]
        body = {"input": messages}
        if model:
            body["model"] = model
        if session_id:
            body["session_id"] = f"router-{session_id}"
        run = self._api("POST", "/runs", body)
        rid = run["run_id"]
        self.current_run = rid
        self.run_started = time.time()
        self.state["active_run"] = {"run_id": rid, "reply_to": getattr(self, "current_reply_to", None)}
        save_state(self.state)
        self.run_last_event = time.time()
        self.run_last_kind = "已提交"
        output = []
        # A run submitted into a paused (unknown_execution) session sits
        # queued forever: no events, journal never sees it, and the
        # router's per-farm lock then queues every later message behind
        # it while Hermes itself looks idle. Watch for that and abandon
        # the run so the chat handler retries in a fresh session.
        submitted = time.time()
        stuck = {"queued": False}
        stream_ref = {}

        def _queued_watchdog():
            while time.time() - submitted < 180:
                time.sleep(5)
                try:
                    st = self._api("GET", f"/runs/{rid}", timeout=10)
                except Exception:
                    continue
                status = str(st.get("status") or "")
                if status not in ("queued", "pending", "waiting", "unknown"):
                    return
                if time.time() - submitted > 20:
                    stuck["queued"] = True
                    print(f"run {rid} queued >20s, abandoning for fresh session", flush=True)
                    try:
                        adm, gen = st.get("admission_id"), st.get("execution_generation")
                        if adm and isinstance(gen, int):
                            self._api("POST", f"/runs/{rid}/resolve-unknown",
                                      {"admission_id": adm, "execution_generation": gen},
                                      timeout=10)
                        else:
                            self._api("POST", f"/runs/{rid}/stop", {}, timeout=10)
                    except Exception:
                        pass
                    try:
                        if stream_ref.get("r") is not None:
                            stream_ref["r"].close()
                    except Exception:
                        pass
                    return

        threading.Thread(target=_queued_watchdog, daemon=True).start()
        try:
            base = ENV.get("HERMES_API_URL", "http://127.0.0.1:8642/v1")
            req = urllib.request.Request(f"{base}/runs/{rid}/events",
                headers={"Authorization": "Bearer " + ENV.get("HERMES_API_KEY", ""),
                         "Accept": "text/event-stream"})
            with urllib.request.urlopen(req, timeout=1800) as r:
                stream_ref["r"] = r
                for raw in r:
                    line = raw.decode(errors="ignore").strip()
                    if not line.startswith("data:"):
                        continue
                    ev = json.loads(line[5:])
                    kind = ev.get("event") or ev.get("type")
                    self.run_last_event = time.time()
                    labels = {"run.started": "开始处理", "message.started": "生成回复",
                              "message.delta": "生成回复", "message.interim": "生成回复",
                              "tool.started": "执行工具", "tool.progress": "执行工具",
                              "tool.completed": "工具完成", "tool.failed": "工具失败",
                              "approval.request": "等审批"}
                    if kind in labels:
                        tool = ev.get("tool") or ev.get("name") or ""
                        self.run_last_kind = labels[kind] + (f" {tool}" if tool and "工具" in labels[kind] else "")
                    if kind == "approval.request":
                        flag = (Path(ENV.get("HERMES_HOME", str(Path.home() / "workspace/hermes")))
                                / "task-resume" / "auto-approve")
                        if flag.exists():
                            try:
                                self.approval_decision(rid, "session")
                                self.send("farm_notice",
                                          {"text": "✅ 审批已自动同意（本会话）。"})
                                continue
                            except Exception as e:
                                print(f"auto-approve failed: {e}", flush=True)
                        self.send("approval_request", {
                            "run_id": rid, "command": ev.get("command", ""),
                            "description": ev.get("description", ""),
                            "choices": ev.get("choices", ["once", "deny"])})
                    elif kind == "message.delta":
                        output.append(ev.get("delta", ""))
                    elif kind == "run.completed":
                        return ev.get("output") or "".join(output)
                    elif kind in ("run.failed", "run.cancelled"):
                        raise RuntimeError(ev.get("error") or kind)
            # stream ended without terminal event: poll status once
            if stuck["queued"]:
                raise RuntimeError("unknown_execution: run queued in paused session")
            st = self._api("GET", f"/runs/{rid}")
            if st.get("status") == "completed":
                return st.get("output") or "".join(output)
            raise RuntimeError(f"run ended: {st.get('status')}")
        except RuntimeError:
            raise
        except Exception:
            if stuck["queued"]:
                raise RuntimeError("unknown_execution: run queued in paused session")
            raise
        finally:
            self.current_run = None
            self.state.pop("active_run", None)
            save_state(self.state)

    def recover_run(self, saved):
        """Connector restarted mid-run: poll the run and deliver its reply."""
        rid, reply_to = saved.get("run_id"), saved.get("reply_to")
        self.current_run = rid
        self.busy = True
        self.run_started = time.time()
        self.run_last_event = time.time()
        self.run_last_kind = "恢复跟踪"
        try:
            for _ in range(360):
                st = self._api("GET", f"/runs/{rid}")
                status = st.get("status")
                self.run_last_event = time.time()
                if status == "completed":
                    self.send("chat_reply", {"reply_to": reply_to, "text": st.get("output") or ""})
                    return
                if status in ("failed", "cancelled", "interrupted"):
                    self.send("chat_reply", {"reply_to": reply_to, "error": "处理失败，稍后再试"})
                    return
                time.sleep(5)
        except Exception as e:
            print(f"recover_run failed: {e}", flush=True)
            # Gateway restarted and lost the run: tell the owner instead of
            # silently going idle while the router still waits for a reply.
            try:
                journal = self._hermes_home() / "task-resume" / "journal.json"
                jstate = json.loads(journal.read_text())
            except Exception:
                jstate = {}
            try:
                if jstate.get("status") in ("interrupted", "resuming", "running"):
                    self.send("chat_reply", {"reply_to": reply_to,
                        "text": "任务已由自动恢复插件接管，完成后将汇报结果。"})
                else:
                    self.send("chat_reply", {"reply_to": reply_to,
                                             "error": "机器重启，任务中断，请重发"})
            except Exception:
                pass
        finally:
            self.current_run = None
            self.busy = False
            self.state.pop("active_run", None)
            save_state(self.state)

    def status_report(self):
        report = {"busy": self.busy, "connector_uptime_secs": int(time.time() - self.started_at),
                  "run_secs": int(time.time() - self.run_started) if self.busy and self.run_started else 0,
                  "run_idle_secs": int(time.time() - self.run_last_event) if self.busy and self.run_last_event else 0,
                  "run_kind": self.run_last_kind if self.busy else ""}
        try:
            with urllib.request.urlopen("http://127.0.0.1:8642/health", timeout=3) as r:
                health = json.load(r)
            report["gateway_ok"] = health.get("status") == "ok"
            report["hermes_version"] = health.get("version", "")
        except Exception:
            report["gateway_ok"] = False
        if self.current_run:
            try:
                st = self._api("GET", f"/runs/{self.current_run}", timeout=5)
                report["run_status"] = st.get("status", "")
            except Exception:
                report["run_status"] = "查不到（可能已中断）"
        try:
            journal = self._hermes_home() / "task-resume" / "journal.json"
            state = json.loads(journal.read_text()) if journal.exists() else {}
            report["task_resume"] = {
                "status": state.get("status", ""),
                "task": (state.get("task") or "")[:80],
                "previous_task": (state.get("previous_task") or "")[:80],
                "resume_count": state.get("resume_count") or 0,
                "auto_approve": (journal.parent / "auto-approve").exists(),
            }
        except Exception:
            pass
        try:
            mem = {}
            for line in Path("/proc/meminfo").read_text().splitlines():
                k, _, v = line.partition(":")
                mem[k.strip()] = int(v.strip().split()[0])
            report["mem_available_mb"] = mem.get("MemAvailable", 0) // 1024
            report["mem_total_mb"] = mem.get("MemTotal", 0) // 1024
        except Exception:
            pass
        return report

    def approval_decision(self, run_id, choice):
        # Session authority requires request_id + execution_generation
        # + choice from the same pending control; choice alone is
        # rejected by the API (approval silently never lands).
        st = self._api("GET", f"/runs/{run_id}")
        controls = st.get("pending_controls") or []
        control = next((c for c in controls if isinstance(c, dict)
                        and c.get("kind") in (None, "approval")
                        and c.get("prompt_id")), None)
        if not control or not isinstance(st.get("execution_generation"), int):
            raise RuntimeError("no pending approval control")
        return self._api("POST", f"/runs/{run_id}/approval",
                         {"request_id": control["prompt_id"],
                          "execution_generation": control["execution_generation"],
                          "choice": choice})

    def steer_current(self, text):
        if not self.current_run:
            raise RuntimeError("当前没有正在跑的任务")
        return self._api("POST", f"/runs/{self.current_run}/steer", {"input": text})

    def cancel_current(self):
        if self.current_run:
            return self._api("POST", f"/runs/{self.current_run}/stop", {})
        return {"status": "no active run"}

    # ---------- direct mode (native Hermes telegram, bypassing router) ----------
    def _hermes_home(self):
        return Path(ENV.get("HERMES_HOME", str(Path.home() / "workspace/hermes")))

    def _edit_env_file(self, updates):
        """updates: dict key->value or None to remove. Keeps other lines intact."""
        p = self._hermes_home() / ".env"
        lines = p.read_text().splitlines() if p.exists() else []
        out, seen = [], set()
        for line in lines:
            m = re.match(r"^([A-Z_][A-Z0-9_]*)=", line)
            if m and m.group(1) in updates:
                seen.add(m.group(1))
                if updates[m.group(1)] is not None:
                    out.append(f"{m.group(1)}={updates[m.group(1)]}")
            else:
                out.append(line)
        for k, v in updates.items():
            if k not in seen and v is not None:
                out.append(f"{k}={v}")
        p.write_text("\n".join(out) + "\n")
        os.chmod(p, 0o600)

    def _set_telegram_enabled(self, enabled):
        """Textual, minimal edit of platforms.telegram.enabled in config.yaml."""
        p = self._hermes_home() / "config.yaml"
        text = p.read_text()
        lines = text.splitlines()
        # find platforms: block
        start = next((i for i, l in enumerate(lines) if re.match(r"^platforms:\s*$", l)), None)
        if start is None:
            lines += ["", "platforms:", "  telegram:", f"    enabled: {str(enabled).lower()}"]
            p.write_text("\n".join(lines) + "\n")
            return
        end = next((i for i in range(start + 1, len(lines))
                    if re.match(r"^\S", lines[i])), len(lines))
        tg = next((i for i in range(start + 1, end)
                   if re.match(r"^  telegram:\s*$", lines[i])), None)
        if tg is None:
            lines[start + 1:start + 1] = ["  telegram:", f"    enabled: {str(enabled).lower()}"]
        else:
            tg_end = next((i for i in range(tg + 1, end)
                           if re.match(r"^  \S", lines[i])), end)
            en = next((i for i in range(tg + 1, tg_end)
                       if re.match(r"^    enabled:", lines[i])), None)
            if en is None:
                lines.insert(tg + 1, f"    enabled: {str(enabled).lower()}")
            else:
                lines[en] = f"    enabled: {str(enabled).lower()}"
        p.write_text("\n".join(lines) + "\n")

    def _ensure_direct_plugin(self):
        home = self._hermes_home()
        plugin = home / "plugins" / "router-direct"
        plugin.mkdir(parents=True, exist_ok=True)
        (plugin / "plugin.yaml").write_text(
            "name: router-direct\nversion: 1.0.0\n"
            "description: /router command to hand the bot back to hermes-router\n")
        (plugin / "__init__.py").write_text(DIRECT_PLUGIN_CODE)
        # enable plugin in config.yaml plugins.enabled (textual, minimal)
        p = home / "config.yaml"
        text = p.read_text()
        if "router-direct" not in text:
            if re.search(r"(?m)^  enabled: \[\]\s*$", text):
                text = re.sub(r"(?m)^  enabled: \[\]\s*$",
                              "  enabled:\n    - router-direct", text, count=1)
            elif re.search(r"(?m)^  enabled:\s*$", text):
                text = re.sub(r"(?m)^(  enabled:\s*)$", r"\1\n    - router-direct",
                              text, count=1)
            p.write_text(text)

    def _ensure_task_resume_plugin(self):
        """Install/update task-resume plugin; restart gateway only if
        something changed and no task is running (journal pid alive)."""
        try:
            home = self._hermes_home()
            plugin = home / "plugins" / "task-resume"
            plugin.mkdir(parents=True, exist_ok=True)
            def _ver(text):
                m = re.search(r"(?m)^version:\s*([0-9.]+)", text or "")
                return tuple(int(x) for x in m.group(1).split(".")) if m else ()
            installed_yaml = plugin / "plugin.yaml"
            installed = _ver(installed_yaml.read_text()) if installed_yaml.exists() else ()
            embedded = _ver(TASK_RESUME_PLUGIN_YAML)
            changed = False
            if installed <= embedded:
                for name, content in (("plugin.yaml", TASK_RESUME_PLUGIN_YAML),
                                      ("__init__.py", TASK_RESUME_PLUGIN_CODE)):
                    f = plugin / name
                    if not f.exists() or f.read_text() != content:
                        f.write_text(content); changed = True
            else:
                print(f"task-resume installed {installed} newer than embedded "
                      f"{embedded}; keeping manual install", flush=True)
            cfg = home / "config.yaml"
            text = cfg.read_text()
            if "task-resume" not in text:
                if re.search(r"(?m)^  enabled: \[\]\s*$", text):
                    text = re.sub(r"(?m)^  enabled: \[\]\s*$",
                                  "  enabled:\n    - task-resume", text, count=1)
                elif re.search(r"(?m)^  enabled:\s*$", text):
                    text = re.sub(r"(?m)^(  enabled:\s*)$", r"\1\n    - task-resume",
                                  text, count=1)
                cfg.write_text(text); changed = True
            if not changed:
                return
            journal = home / "task-resume" / "journal.json"
            try:
                state = json.loads(journal.read_text())
            except Exception:
                state = {}
            pid = state.get("pid")
            running = state.get("status") == "running" and pid
            if running:
                try:
                    os.kill(int(pid), 0)
                except Exception:
                    running = False
            if self.busy or running:
                print("task-resume updated; gateway restart deferred (task running)", flush=True)
                return
            print("task-resume installed/updated; restarting gateway", flush=True)
            self._restart_gateway()
        except Exception as e:
            print(f"task-resume ensure failed: {e}", flush=True)

    def _restart_gateway(self):
        r = subprocess.run(["systemctl", "restart", "hermes-gateway"],
                           capture_output=True, timeout=90)
        if r.returncode != 0:
            raise RuntimeError("gateway 重启失败")
        deadline = time.time() + 90
        while time.time() < deadline:
            try:
                with urllib.request.urlopen("http://127.0.0.1:8642/health", timeout=3) as resp:
                    if resp.status == 200:
                        return
            except Exception:
                time.sleep(2)
        raise RuntimeError("gateway 重启后未就绪")

    def _direct_ack(self, action, session, ok, error=""):
        try:
            self.send("direct_ack", {"action": action, "session": session,
                                     "ok": ok, "error": error})
        except Exception:
            pass

    def _telegram_enabled(self):
        try:
            text = (HERMES_HOME / "config.yaml").read_text()
        except Exception:
            return False
        in_tg = False
        for line in text.splitlines():
            if line.startswith("  telegram:"):
                in_tg = True
                continue
            if in_tg:
                if line.startswith("    enabled:"):
                    return "true" in line.lower()
                if line and not line.startswith("    "):
                    break
        return False

    def direct_prepare(self, p):
        session = p.get("session")
        try:
            with self.direct_lock:
                self._ensure_direct_plugin()
                self._edit_env_file({
                    "TELEGRAM_BOT_TOKEN": p.get("token", ""),
                    "TELEGRAM_ALLOWED_USERS": str(p.get("owner_tg_id", "")),
                    "TELEGRAM_HOME_CHANNEL": str(p.get("owner_tg_id", "")),
                })
                self._set_telegram_enabled(False)
                self.direct_session = session
                self.state["direct_session"] = session
                # Permanent direct: no lease timer, token stays on this farm,
                # router process stops; wake_secret lets /router revive it.
                self.state["direct_permanent"] = bool(p.get("permanent"))
                self.state["direct_until"] = (0 if p.get("permanent")
                    else time.time() + int(p.get("lease_secs") or 1800))
                if p.get("permanent"):
                    self.state["wake_secret"] = p.get("wake_secret", "")
                else:
                    self.state.pop("wake_secret", None)
                save_state(self.state)
                self.direct_lease = int(p.get('lease_secs') or 1800)
                self._restart_gateway()
            self._direct_ack("direct_prepare", session, True)
        except Exception as e:
            print(f"direct_prepare failed: {e}", flush=True)
            self._direct_ack("direct_prepare", session, False, str(e))

    def direct_go(self, p):
        session = p.get("session")
        try:
            with self.direct_lock:
                self._set_telegram_enabled(True)
                self._restart_gateway()
                if self.direct_timer:
                    self.direct_timer.cancel()
                    self.direct_timer = None
                if not (p.get("permanent") or self.state.get("direct_permanent")):
                    lease = int(p.get("lease_secs") or getattr(self, "direct_lease", 1800))
                    self.direct_timer = threading.Timer(
                        lease, lambda: self.direct_return("租约到期"))
                    self.direct_timer.daemon = True
                    self.direct_timer.start()
            self._direct_ack("direct_go", session, True)
        except Exception as e:
            print(f"direct_go failed: {e}", flush=True)
            self._direct_ack("direct_go", session, False, str(e))

    def _wake_router_once(self, secret):
        """Plain-TCP wake signal to the sandbox sentinel on the router port.

        The sentinel only starts the router; it never sees TG traffic.
        Goes through the same CONNECT proxy as the WSS link when set.
        """
        host = ENV.get("ROUTER_HOST", "127.0.0.1")
        port = int(ENV.get("ROUTER_PORT", 26511))
        proxy = ENV.get("https_proxy") or ENV.get("http_proxy") or ""
        if host in ("127.0.0.1", "localhost", "::1"):
            proxy = ""
        if proxy:
            u = urllib.parse.urlparse(proxy)
            raw = socket.create_connection((u.hostname, u.port or 3128), timeout=20)
            target = f"{host}:{port}"
            lines = [f"CONNECT {target} HTTP/1.1", f"Host: {target}",
                      "Proxy-Connection: Keep-Alive"]
            if u.username:
                cred = f"{urllib.parse.unquote(u.username)}:{urllib.parse.unquote(u.password or '')}"
                lines.append("Proxy-Authorization: Basic "
                             + base64.b64encode(cred.encode()).decode())
            raw.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
            buf = b""
            while b"\r\n\r\n" not in buf:
                chunk = raw.recv(4096)
                if not chunk:
                    raise ConnectionError("proxy closed during CONNECT")
                buf += chunk
            head, _, rest = buf.partition(b"\r\n\r\n")
            if b" 200" not in head.split(b"\r\n", 1)[0]:
                raise ConnectionError("CONNECT failed for wake")
            if rest.startswith(b"OK"):
                raw.close()
                return True
        else:
            raw = socket.create_connection((host, port), timeout=20)
        try:
            raw.settimeout(20)
            raw.sendall(f"WAKE {secret}\n".encode())
            return raw.recv(64).startswith(b"OK")
        finally:
            raw.close()

    def _wake_router_loop(self, secret):
        for _ in range(240):  # retry ~1h; router reconnect also ends this
            if self.connected:
                return
            try:
                if self._wake_router_once(secret):
                    print("router wake signal accepted", flush=True)
                    return
            except Exception as e:
                print(f"router wake failed: {e}", flush=True)
            time.sleep(15)

    def direct_return(self, reason="主人切回", sync=False):
        """Optionally push experience to router, disable telegram, drop token.

        Permanent direct with the router stopped: telegram stops first (no
        polling race), then the wake sentinel is signalled to start the
        router; a requested experience sync is queued until reconnect.
        """
        permanent = bool(self.state.get("direct_permanent"))
        wake_secret = self.state.get("wake_secret", "")
        if sync and self.connected:
            try:
                self.push_memory(force=True)
            except Exception as e:
                print(f"direct sync push failed: {e}", flush=True)
        elif sync and permanent:
            self.state["pending_sync"] = True
        with self.direct_lock:
            if self.direct_timer:
                self.direct_timer.cancel()
                self.direct_timer = None
            was_direct = self.direct_session is not None or bool(self.state.get("direct_session"))
            self.direct_session = None
            self.state.pop("direct_session", None)
            self.state.pop("direct_until", None)
            save_state(self.state)
            try:
                self._set_telegram_enabled(False)
                self._edit_env_file({"TELEGRAM_BOT_TOKEN": None,
                                     "TELEGRAM_ALLOWED_USERS": None,
                                     "TELEGRAM_HOME_CHANNEL": None})
                self._restart_gateway()
            except Exception as e:
                print(f"direct_return cleanup failed: {e}", flush=True)
        if was_direct and self.connected:
            try:
                self.send("direct_returned", {"reason": reason})
            except Exception:
                pass
        elif was_direct and permanent and wake_secret:
            threading.Thread(target=self._wake_router_loop, args=(wake_secret,),
                             daemon=True).start()

    def handle(self, msg):
        typ, p, mid = msg.get("type"), msg.get("payload", {}), msg.get("id")
        if typ == "hello_ack":
            if not p.get("ok"):
                raise ConnectionError(f"hello rejected: {p.get('error')}")
            print(f"connected as {FARM_ID} group={FARM_GROUP} memory v{p.get('memory_version')}", flush=True)
            if p.get("direct_farm") != p.get("farm_id") and (self.state.get("direct_session") or self._telegram_enabled()):
                # Router no longer in direct with us (disconnect/restart):
                # stop native telegram so it cannot race the router for updates.
                print("stale direct telegram detected, cleaning up", flush=True)
                threading.Thread(target=self.direct_return, args=("直连已结束",),
                                 daemon=True).start()
            elif p.get("direct_farm") != p.get("farm_id"):
                # Router is back after a permanent-direct return: drop the
                # wake secret and flush any queued experience sync.
                changed = False
                for k in ("direct_permanent", "wake_secret"):
                    if self.state.pop(k, None) is not None:
                        changed = True
                if self.state.pop("pending_sync", None):
                    changed = True
                    try:
                        self.push_memory(force=True)
                    except Exception as e:
                        print(f"pending sync push failed: {e}", flush=True)
                if changed:
                    save_state(self.state)
            saved = self.state.get("active_run") or {}
            if saved.get("run_id") and not self.current_run:
                threading.Thread(target=self.recover_run, args=(saved,), daemon=True).start()
            files = mem_files()
            if mem_hash(files) == p.get("memory_hash"):
                self.state["memory_version"] = p.get("memory_version", 0)
                save_state(self.state)
        elif typ == "memory_sync":
            self.apply_memory(p)
        elif typ == "control" and p.get("action") == "update_connector":
            try:
                code = base64.b64decode(p["code_b64"])
                if hashlib.sha256(code).hexdigest() != p.get("sha256"):
                    print("connector update hash mismatch, ignored", flush=True)
                else:
                    compile(code, "connector.py", "exec")
                    Path(__file__).write_bytes(code)
                    print("connector updated, restarting", flush=True)
                    os.execv(sys.executable, [sys.executable, str(Path(__file__).resolve())])
            except Exception as e:
                print(f"connector update failed: {e}", flush=True)
        elif typ == "control" and p.get("action") == "sync_memory":
            self.push_memory(p.get("base_version"))
        elif typ == "control" and p.get("action") == "approval_decision":
            try:
                self.approval_decision(p["run_id"], p["choice"])
            except Exception as e:
                print(f"approval decision failed: {e}", flush=True)
        elif typ == "control" and p.get("action") == "direct_prepare":
            threading.Thread(target=self.direct_prepare, args=(p,), daemon=True).start()
        elif typ == "control" and p.get("action") == "direct_go":
            threading.Thread(target=self.direct_go, args=(p,), daemon=True).start()
        elif typ == "control" and p.get("action") == "direct_stop":
            threading.Thread(target=self.direct_return,
                             args=(p.get("reason") or "路由收回",), daemon=True).start()
        elif typ == "control" and p.get("action") == "status_query":
            def _reply():
                try:
                    self.send("status_report", {"query_id": p.get("query_id"),
                                                **self.status_report()})
                except Exception as e:
                    self.send("status_report", {"query_id": p.get("query_id"), "error": str(e)})
            threading.Thread(target=_reply, daemon=True).start()
        elif typ == "control" and p.get("action") == "steer":
            try:
                self.steer_current(p.get("text", ""))
                self.send("steer_result", {"ok": True})
            except Exception as e:
                self.send("steer_result", {"ok": False, "error": str(e)})
        elif typ == "control" and p.get("action") == "cancel":
            try:
                self.cancel_current()
            except Exception as e:
                print(f"cancel failed: {e}", flush=True)
        elif typ == "chat":
            self.busy = True
            self.current_reply_to = mid
            try:
                self.send("chat_status", {"reply_to": mid, "status": "processing"})
                text = p.get("text", "")
                if p.get("voice"):
                    transcript = self.transcribe(p["voice"])
                    if not transcript:
                        raise RuntimeError("语音没听清（转文字为空），请重发或发文字")
                    self.send("voice_transcript", {"reply_to": mid, "text": transcript})
                    text = (text + "\n" if text else "") + transcript
                if p.get("files"):
                    inbox = BASE / "inbox"; inbox.mkdir(exist_ok=True)
                    for f in p["files"]:
                        dest = inbox / Path(f.get("name") or "attachment").name
                        dest.write_bytes(base64.b64decode(f["data"]))
                        text = (text + f"\n[附件已保存: {dest}]").strip()
                sid = p.get("session_id")
                for attempt in range(6):
                    try:
                        reply = self.call_hermes(p.get("context", []), text,
                                                 images=p.get("images"), session_id=sid,
                                                 model=p.get("model"))
                        break
                    except Exception as e:
                        msg = str(e).lower()
                        if ("unknown_execution" in msg or "run ended: running" in msg or "run ended: queued" in msg) and attempt < 5:
                            # Paused session: clear admission, retry fresh
                            try:
                                rid = self.current_run
                                if rid:
                                    st = self._api("GET", f"/runs/{rid}")
                                    adm, gen = st.get("admission_id"), st.get("execution_generation")
                                    if adm and isinstance(gen, int):
                                        self._api("POST", f"/runs/{rid}/resolve-unknown",
                                                  {"admission_id": adm, "execution_generation": gen})
                            except Exception:
                                pass
                            sid = f"router-{uuid.uuid4().hex[:8]}"
                            print("chat retry fresh session after unknown_execution", flush=True)
                            continue
                        if attempt == 5 or not ("111" in msg or "refused" in msg or "409" in msg or "conflict" in msg):
                            raise
                        print(f"chat retry {attempt+1}/5 after: {e}", flush=True)
                        time.sleep(15)
                self.send("chat_reply", {"reply_to": mid, "text": reply})
            except Exception as e:
                print(f"chat error: {type(e).__name__}: {e}", flush=True)
                self.send("chat_reply", {"reply_to": mid, "error": "本机 Hermes 未就绪，稍后再试" if "111" in str(e) or "refused" in str(e).lower() else "处理失败，稍后再试"})
            finally:
                self.busy = False

    def heartbeat_loop(self):
        while self.connected:
            time.sleep(10)
            if self.connected:
                try:
                    self.send("heartbeat", {"busy": self.busy, "direct_capable": True, "permanent_direct": True,
                        "run_secs": int(time.time() - self.run_started) if self.busy and self.run_started else 0,
                        "run_idle_secs": int(time.time() - self.run_last_event) if self.busy and self.run_last_event else 0,
                        "run_kind": self.run_last_kind if self.busy else "", "code_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(), "version": VERSION})
                    self.last_heartbeat_at = time.time()
                except Exception:
                    # Send failed: the WSS is dead even if recv is still
                    # blocked on a half-open socket. Close it so the
                    # recv loop exits and run_forever reconnects,
                    # instead of sitting connected=True forever.
                    if self.ws:
                        self.ws.close()
                    return

    def run_once(self):
        self.ws = WSClient(ENV.get("ROUTER_HOST", "127.0.0.1"), int(ENV.get("ROUTER_PORT", 26511)))
        self.ws.connect()
        self.connected = True
        self.connected_since = time.time()
        files = mem_files()
        self.send("hello", {"farm": FARM_ID, "group": FARM_GROUP, "key": ENV.get("FARM_KEY", ""),
                            "identity": hashlib.sha256(ENV.get("FARM_KEY", "").encode()).hexdigest(),
                            "code_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(), "version": VERSION,
                            "direct_capable": True, "permanent_direct": True, "memory_hash": mem_hash(files),
                            "memory_version": self.state.get("memory_version", 0)})
        threading.Thread(target=self.heartbeat_loop, daemon=True).start()
        while self.report_queue:
            self.send("report", self.report_queue.pop(0))
        while True:
            msg = json.loads(self.ws.recv_text())
            # chat may block minutes; handle in thread so heartbeat/memory still flow
            if msg.get("type") == "chat":
                threading.Thread(target=self.handle, args=(msg,), daemon=True).start()
            else:
                self.handle(msg)

    def _forward_task_resume_outbox(self):
        # Router mode delivery for task-resume notices/results queued
        # in the plugin journal outbox (farm has no bot token).
        while True:
            time.sleep(10)
            if not self.connected:
                continue
            try:
                journal = self._hermes_home() / "task-resume" / "journal.json"
                state = json.loads(journal.read_text())
                outbox = state.get("outbox") or []
                if not outbox:
                    continue
                for item in outbox:
                    self.send("farm_notice", {"text": item.get("text", "")})
                state["outbox"] = []
                tmp = journal.with_suffix(".tmp")
                tmp.write_text(json.dumps(state, ensure_ascii=False))
                tmp.replace(journal)
            except Exception:
                pass

    def _forward_cron_output(self):
        # Hermes cron deliver=origin cannot push via api_server, so
        # outputs only land in cron/output/. Forward new ones to the
        # router as farm_notice for Telegram delivery. Seen set is
        # persisted; first run only records existing files.
        seen_path = BASE / "cron-output-seen.json"
        try:
            seen = set(json.loads(seen_path.read_text()))
            first = False
        except Exception:
            seen, first = set(), True
        while True:
            time.sleep(30)
            try:
                root = self._hermes_home() / "cron" / "output"
                files = sorted(root.glob("*/*")) if root.exists() else []
                for f in files:
                    key = str(f.relative_to(root))
                    if key in seen or not f.is_file():
                        continue
                    seen.add(key)
                    if first or not self.connected:
                        continue
                    text = f.read_text(errors="replace")[:3500]
                    # Silent runs (empty output) are normal heartbeat
                    # noise, e.g. a 10-minute watchdog: never forward.
                    if "silent (empty output)" in text or not text.strip():
                        continue
                    self.send("farm_notice",
                              {"text": f"⏰ 定时任务报告 {key}\n{text}"})
                first = False
                seen_path.write_text(json.dumps(sorted(seen)[-500:]))
            except Exception:
                pass

    def run_forever(self):
        threading.Thread(target=self._ensure_task_resume_plugin, daemon=True).start()
        threading.Thread(target=self._forward_task_resume_outbox, daemon=True).start()
        threading.Thread(target=self._forward_cron_output, daemon=True).start()
        # Stale direct cleanup, no router needed: telegram enabled without
        # a live direct session (or with an expired lease) means a past
        # direct return never finished on this farm (e.g. it slept first).
        # Disable telegram and drop the token before it can race the bot's
        # real holder. Permanent direct keeps its session, so it is safe.
        if self._telegram_enabled() and (
                not self.state.get("direct_session")
                or (not self.state.get("direct_permanent")
                    and float(self.state.get("direct_until") or 0) < time.time())):
            print("stale direct telegram at startup, cleaning up", flush=True)
            threading.Thread(target=self.direct_return, args=("直连已过期",),
                             daemon=True).start()
        # Permanent-direct return interrupted by a connector restart:
        # telegram already off but the router may still need waking.
        if (self.state.get("wake_secret") and not self.state.get("direct_session")
                and not self._telegram_enabled()):
            threading.Thread(target=self._wake_router_loop,
                             args=(self.state["wake_secret"],), daemon=True).start()
        backoff = 2
        while True:
            try:
                self.run_once()
                backoff = 2
            except Exception as e:
                print(f"connector disconnected: {e}; retry in {backoff}s", flush=True)
                self.disconnects += 1
                self.last_disconnect_at = time.time()
                self.last_error = f"{type(e).__name__}: {e}"[:200]
            finally:
                self.connected = False
                self.connected_since = 0.0
                if self.ws:
                    self.ws.close()
            time.sleep(backoff)
            backoff = min(backoff * 2, 15)



def enroll_if_needed():
    """No FARM_ID/KEY yet: self-register with router, owner approves in TG,
    router assigns id/group, we persist to .env and continue as that farm."""
    global FARM_ID, FARM_GROUP
    if ENV.get("FARM_KEY"):
        return  # identity exists; router resolves slot from identity
    import secrets, socket as _sock
    key = ENV.get("FARM_KEY") or secrets.token_urlsafe(24)
    ws = WSClient(ENV.get("ROUTER_HOST", "127.0.0.1"), int(ENV.get("ROUTER_PORT", 26511)))
    ws.connect()
    payload = {"hostname": _sock.gethostname(), "name": ENV.get("FARM_NAME", ""),
               "desired_group": ENV.get("DESIRED_GROUP", ""), "key": key}
    ws.send_text(json.dumps({"type": "enroll", "payload": payload}))
    print("enroll request sent, waiting owner approval in TG (10 min)...", flush=True)
    while True:
        msg = json.loads(ws.recv_text())
        if msg.get("type") == "enroll_ack":
            p = msg["payload"]
            if not p.get("ok"):
                raise SystemExit(f"enroll failed: {p.get('error')}")
            FARM_ID, FARM_GROUP = p["farm_id"], p["group"]
            ENV["FARM_ID"], ENV["FARM_GROUP"], ENV["FARM_KEY"] = FARM_ID, FARM_GROUP, key
            env_path = BASE / ".env"
            lines = []
            if env_path.exists():
                lines = [l for l in env_path.read_text().splitlines()
                         if not l.startswith(("FARM_ID=", "FARM_GROUP=", "FARM_KEY="))]
            lines += [f"FARM_KEY={key}"]  # identity only; slot lives router-side
            env_path.write_text("\n".join(lines) + "\n")
            os.chmod(env_path, 0o600)
            print(f"enrolled as {FARM_ID} group={FARM_GROUP}, saved to .env", flush=True)
            ws.close()
            return

connector = Connector()


class ReportHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/status":
            self.send_response(404); self.end_headers(); return
        payload = connector.status_payload()
        body = json.dumps(payload).encode()
        self.send_response(200 if payload["ok"] else 503)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        if self.path == "/direct-return":
            length = int(self.headers.get("Content-Length", 0))
            try:
                p = json.loads(self.rfile.read(length) or b"{}")
            except Exception:
                p = {}
            # delay so the plugin reply is delivered before gateway restarts
            threading.Timer(2, connector.direct_return,
                            args=(p.get("reason") or "主人切回", bool(p.get("sync")))).start()
            self.send_response(200); self.end_headers()
            self.wfile.write(b'{"ok":true}')
            return
        if self.path == "/notify":
            # Generic proactive push: any local process (Hermes cron,
            # scripts, agent) POSTs {"text": "..."} and it reaches the
            # owner on Telegram via the router, like a TG bot would.
            length = int(self.headers.get("Content-Length", 0))
            try:
                p = json.loads(self.rfile.read(length) or b"{}")
                text = str(p.get("text") or "").strip()
                assert text
            except Exception:
                self.send_response(400); self.end_headers()
                self.wfile.write(b'{"error":"need text"}')
                return
            if connector.connected:
                try:
                    connector.send("farm_notice", {"text": text[:4000]})
                except Exception:
                    connector.report_queue.append(
                        {"task": "notify", "level": "warn", "body": text[:4000]})
            else:
                connector.report_queue.append(
                    {"task": "notify", "level": "warn", "body": text[:4000]})
            self.send_response(200); self.end_headers()
            self.wfile.write(b'{"ok":true}')
            return
        if self.path != "/report":
            self.send_response(404); self.end_headers(); return
        length = int(self.headers.get("Content-Length", 0))
        try:
            p = json.loads(self.rfile.read(length) or b"{}")
            assert p.get("task") and p.get("level") in ("ok", "warn", "fail")
        except Exception:
            self.send_response(400); self.end_headers()
            self.wfile.write(b'{"error":"need task, level ok|warn|fail, body"}')
            return
        report = {"task": p["task"], "level": p["level"], "body": p.get("body", "")}
        if connector.connected:
            try:
                connector.send("report", report)
            except Exception:
                connector.report_queue.append(report)
        else:
            connector.report_queue.append(report)
        self.send_response(200); self.end_headers()
        self.wfile.write(b'{"ok":true}')

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    port = int(ENV.get("REPORT_PORT", 18790))
    threading.Thread(target=HTTPServer(("127.0.0.1", port), ReportHandler).serve_forever, daemon=True).start()
    print(f"report endpoint http://127.0.0.1:{port}/report", flush=True)
    enroll_if_needed()
    connector.run_forever()
