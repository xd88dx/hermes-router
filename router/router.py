#!/usr/bin/env python3
"""Hermes multi-farm router: single TG bot -> WSS -> farm connectors -> Hermes api_server.

Trial skeleton (接法一). Secrets only via .env (600): TG_BOT_TOKEN, FARM_KEY_<ID>.
Config in config.json (no secrets). State in data/router.db (SQLite).
Central group memory in data/memory/<GROUP>/{MEMORY.md,USER.md} + version.
"""
import asyncio
import base64
import hashlib
import json
import os
import sqlite3
import ssl
import time
import urllib.request
import uuid
from pathlib import Path

import websockets

BASE = Path(__file__).resolve().parent
DATA = BASE / "data"
DATA.mkdir(parents=True, exist_ok=True)
CONFIG = json.loads((BASE / "config.json").read_text()) if (BASE / "config.json").exists() else {}
FARMS = CONFIG.get("farms", {"A1": {"group": "A"}, "B1": {"group": "B"}})
FARMS_FILE = Path(__file__).resolve().parent / "data" / "farms.json"
FARMS_FILE.parent.mkdir(parents=True, exist_ok=True)
if FARMS_FILE.exists():
    try:
        FARMS.update(json.loads(FARMS_FILE.read_text()))
    except Exception:
        pass
ENROLL_PENDING = {}
GROUPS_FILE = Path(__file__).resolve().parent / "data" / "groups.json"
GROUPS = ["muse"]
if GROUPS_FILE.exists():
    try:
        GROUPS = json.loads(GROUPS_FILE.read_text()) or ["muse"]
    except Exception:
        pass
for _c in FARMS.values():
    if _c.get("group") not in GROUPS:
        GROUPS.append(_c["group"])


def save_groups():
    GROUPS_FILE.write_text(json.dumps(GROUPS, ensure_ascii=False))
    os.chmod(GROUPS_FILE, 0o600)
IDENT_FILE = Path(__file__).resolve().parent / "data" / "identities.json"
IDENTITIES = {}
if IDENT_FILE.exists():
    try:
        IDENTITIES = json.loads(IDENT_FILE.read_text())
    except Exception:
        IDENTITIES = {}


def save_identities():
    IDENT_FILE.write_text(json.dumps(IDENTITIES, ensure_ascii=False, indent=1))
    os.chmod(IDENT_FILE, 0o600)


def save_farms():
    enrolled = {k: v for k, v in FARMS.items() if v.get("enrolled")}
    FARMS_FILE.write_text(json.dumps(enrolled, ensure_ascii=False, indent=1))
    os.chmod(FARMS_FILE, 0o600)


def next_farm_id(group):
    used = {fid.split("-")[-1] for fid, c in FARMS.items() if c.get("group") == group}
    for ch in "ABCDEFGHIJKLMNOPQRSTUVWXYZ":
        if ch not in used:
            return f"{group}-{ch}"
    return None
OWNER_TG_ID = CONFIG.get("owner_tg_id")
PORT = int(CONFIG.get("port", 26511))
CHAT_TIMEOUT = int(CONFIG.get("chat_timeout_secs", 1800))


def pretty_group(group):
    return group[:1].upper() + group[1:] if group else group


def display_name(fid):
    cfg = FARMS.get(fid, {})
    name = cfg.get("name", "")
    letter = fid.split("-", 1)[-1] if "-" in fid else fid
    pretty = f"{pretty_group(cfg.get('group', ''))}-{letter}" if cfg.get("group") else fid
    return f"{pretty}-{name}" if name else pretty


def load_env():
    env = {}
    p = BASE / ".env"
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    env.update({k: v for k, v in os.environ.items() if k in env or k.startswith("FARM_KEY_") or k == "TG_BOT_TOKEN"})
    return env


ENV = load_env()
DB = sqlite3.connect(DATA / "router.db", check_same_thread=False)
DB.row_factory = sqlite3.Row
DB.executescript(
    """
    CREATE TABLE IF NOT EXISTS sessions(id TEXT PRIMARY KEY, grp TEXT, name TEXT, created REAL, updated REAL);
    CREATE TABLE IF NOT EXISTS messages(id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT, role TEXT, content TEXT, farm TEXT, ts REAL);
    CREATE TABLE IF NOT EXISTS reports(id INTEGER PRIMARY KEY AUTOINCREMENT, farm TEXT, task TEXT, level TEXT, body TEXT, ts REAL, read INTEGER DEFAULT 0, tg_message_id INTEGER);
    CREATE TABLE IF NOT EXISTS queue(id TEXT PRIMARY KEY, farm TEXT, payload TEXT, ts REAL, status TEXT DEFAULT 'pending');
    CREATE TABLE IF NOT EXISTS state(key TEXT PRIMARY KEY, value TEXT);
    CREATE TABLE IF NOT EXISTS tg_map(tg_message_id INTEGER PRIMARY KEY, farm TEXT, session_id TEXT);
    """
)
DB.commit()
# A row left in 'sent' means the router restarted mid-delivery; make it retryable.
DB.execute("UPDATE queue SET status='pending' WHERE status='sent'")
DB.commit()


def state_get(k, default=None):
    r = DB.execute("SELECT value FROM state WHERE key=?", (k,)).fetchone()
    return r["value"] if r else default


def state_set(k, v):
    DB.execute("INSERT INTO state(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (k, str(v)))
    DB.commit()


# ---------- central group memory ----------
def mem_sync_enabled(group):
    return state_get(f"mem_sync_{group}", "on") != "off"

def mem_dir(group):
    d = DATA / "memory" / group
    d.mkdir(parents=True, exist_ok=True)
    for name in ("MEMORY.md", "USER.md"):
        if not (d / name).exists():
            (d / name).write_text("")
    if not (d / "version").exists():
        (d / "version").write_text("1")
    return d


def mem_snapshot(group):
    d = mem_dir(group)
    files = {n: (d / n).read_text() for n in ("MEMORY.md", "USER.md")}
    h = hashlib.sha256((files["MEMORY.md"] + "\0" + files["USER.md"]).encode()).hexdigest()
    return {"version": int((d / "version").read_text().strip() or 1), "hash": h, "files": files}


def mem_store(group, files):
    d = mem_dir(group)
    snap = mem_snapshot(group)
    hist = d / "history"
    hist.mkdir(exist_ok=True)
    for n, content in snap["files"].items():
        (hist / f"{snap['version']}-{n}").write_text(content)
    for n in ("MEMORY.md", "USER.md"):
        (d / n).write_text(files.get(n, ""))
    (d / "version").write_text(str(snap["version"] + 1))
    return mem_snapshot(group)


# ---------- farm connections ----------
class Farm:
    def __init__(self, fid, group, ws):
        self.id, self.group, self.ws = fid, group, ws
        self.last_seen = time.time()
        self.busy = False  # connector-reported
        self.dispatch_active = 0  # router-side in-flight count (truth)
        self.last_report = None


farms: dict[str, Farm] = {}
pending: dict[str, asyncio.Future] = {}
farm_locks: dict[str, asyncio.Lock] = {}
farm_waiting: dict[str, int] = {}
queue_retry_scheduled: set[str] = set()
QUEUE_RETRY_SECS = 60
approvals: dict[str, dict] = {}  # approval_id -> {farm, run_id}
# Direct mode: bot polling handed to one farm's native Hermes telegram platform.
# Router keeps the WSS control channel; TG data path bypasses the router.
DIRECT = {"farm": None, "until": 0, "session": None, "permanent": False}
direct_waiters: dict[str, asyncio.Future] = {}
TG_POLL_IDLE = None  # asyncio.Event, created in main loop


def direct_load():
    # A wake-return flag means the farm handed the bot back while this
    # process was stopped (permanent direct): resume polling, no direct.
    flag = DATA / "wake-return"
    if flag.exists():
        flag.unlink()
        state_set("direct_farm", ""); state_set("direct_until", 0)
        state_set("direct_permanent", 0)
        return
    fid = state_get("direct_farm", "")
    until = float(state_get("direct_until", 0) or 0)
    permanent = state_get("direct_permanent", "0") == "1"
    if fid in FARMS and (permanent or until > time.time()):
        DIRECT.update({"farm": fid, "until": until, "permanent": permanent,
                       "session": state_get("direct_session", "")})
    elif fid:
        state_set("direct_farm", ""); state_set("direct_until", 0)
        state_set("direct_permanent", 0)


def direct_save():
    state_set("direct_farm", DIRECT["farm"] or "")
    state_set("direct_until", DIRECT["until"])
    state_set("direct_session", DIRECT["session"] or "")
    state_set("direct_permanent", 1 if DIRECT.get("permanent") else 0)


async def direct_rpc(fid, action, payload, timeout=150):
    farm = farms.get(fid)
    if not farm:
        raise RuntimeError("目标不在线")
    session = payload.get("session") or DIRECT.get("session") or uuid.uuid4().hex[:12]
    payload = {**payload, "session": session}
    fut = asyncio.get_running_loop().create_future()
    direct_waiters[session + ":" + action] = fut
    try:
        await send(farm.ws, "control", {"action": action, **payload})
        result = await asyncio.wait_for(fut, timeout=timeout)
        if not result.get("ok"):
            raise RuntimeError(result.get("error") or "目标台拒绝")
        return session, result
    finally:
        direct_waiters.pop(session + ":" + action, None)


async def end_direct(reason, notify=True):
    fid = DIRECT["farm"]
    if not fid:
        return
    DIRECT.update({"farm": None, "until": 0, "session": None, "permanent": False})
    direct_save()
    farm = farms.get(fid)
    if farm:
        try:
            await send(farm.ws, "control", {"action": "direct_stop", "reason": reason})
        except Exception:
            pass
    print(f"direct ended farm={fid} reason={reason}", flush=True)
    asyncio.create_task(tg_set_commands())
    if notify:
        await tg_send(f"✅ 已切回路由（{reason}）。")


async def start_direct(fid, lease_mins=30, permanent=False):
    if DIRECT["farm"]:
        await tg_send(f"已在直连 {display_name(DIRECT['farm'])}，先发 /router 切回或等租约到期。")
        return False
    farm = farms.get(fid)
    if not farm:
        await tg_send(f"{display_name(fid)} 不在线，不能直连。")
        return False
    if not getattr(farm, "direct_capable", False):
        await tg_send(f"{display_name(fid)} 这台还不支持直连，等它更新后再试。")
        return False
    if permanent and not getattr(farm, "permanent_direct", False):
        await tg_send(f"{display_name(fid)} 这台连接器还没更新到永久直连版，等它更新后再试。")
        return False
    lease_mins = max(1, min(240, int(lease_mins)))
    session = uuid.uuid4().hex[:12]
    await tg_send(f"🔌 正在切换直连 {display_name(fid)}，稍等…")
    try:
        # Phase 1: farm prepares config + plugin, telegram still off.
        await direct_rpc(fid, "direct_prepare",
                         {"session": session, "token": TG_TOKEN,
                          "owner_tg_id": OWNER_TG_ID,
                          "lease_secs": 0 if permanent else lease_mins * 60,
                          "permanent": permanent,
                          "wake_secret": ENV.get("WAKE_SECRET", "") if permanent else ""})
        # Phase 2: router stops polling first, then farm starts polling.
        DIRECT.update({"farm": fid, "until": 0 if permanent else time.time() + lease_mins * 60,
                       "session": session, "permanent": permanent})
        direct_save()
        if TG_POLL_IDLE is not None:
            await asyncio.wait_for(TG_POLL_IDLE.wait(), timeout=40)
        await direct_rpc(fid, "direct_go", {"session": session, "permanent": permanent})
    except Exception as e:
        DIRECT.update({"farm": None, "until": 0, "session": None, "permanent": False})
        direct_save()
        farm = farms.get(fid)
        if farm:
            try:
                await send(farm.ws, "control", {"action": "direct_stop", "reason": "rollback"})
            except Exception:
                pass
        await tg_send(f"❌ 直连切换失败，已恢复路由模式。原因：{e}")
        return False
    print(f"direct started farm={fid} lease={lease_mins}m permanent={permanent}", flush=True)
    if permanent:
        await tg_send(f"🔌 已永久直连 {display_name(fid)}，bot 已转交这台。发 /router 切回路由。")
    else:
        await tg_send(f"🔌 已直连 {display_name(fid)}。发 /router 切回，{lease_mins} 分钟后自动切回。")
    return True


async def send(ws, typ, payload, mid=None):
    await ws.send(json.dumps({"type": typ, "id": mid or str(uuid.uuid4()), "ts": time.time(), "payload": payload}))


# ---------- Telegram ----------
TG_TOKEN = ENV.get("TG_BOT_TOKEN", "")


def tg_call(method, params):
    if not TG_TOKEN:
        return None
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{TG_TOKEN}/{method}",
        data=json.dumps(params).encode(),
        headers={"Content-Type": "application/json", "User-Agent": "hermes-router/1.0"},
    )
    with urllib.request.urlopen(req, timeout=35) as r:
        return json.load(r)


def to_markdown_v2(text):
    """Conservative: keep fenced code blocks and inline code, escape the rest."""
    import re as _re
    parts = _re.split(r"(```.*?```|`[^`\n]+`)", text, flags=_re.S)
    out = []
    for part in parts:
        if part.startswith("```") or (part.startswith("`") and part.endswith("`")):
            out.append(part)
        else:
            out.append(_re.sub(r"([_*\[\]()~>#+\-=|{}.!\\])", r"\\\1", part))
    return "".join(out)


async def tg_send(text, reply_to=None, reply_markup=None):
    if not TG_TOKEN or not OWNER_TG_ID:
        print(f"[tg-disabled] {text[:500]}", flush=True)
        return None
    last_id = None
    for i in range(0, len(text), 4000):
        chunk = text[i:i + 4000]
        params = {"chat_id": OWNER_TG_ID, "text": to_markdown_v2(chunk), "parse_mode": "MarkdownV2"}
        if reply_to and i == 0:
            params["reply_to_message_id"] = reply_to
        if reply_markup and i == 0:
            params["reply_markup"] = reply_markup
        try:
            resp = await asyncio.to_thread(tg_call, "sendMessage", params)
            last_id = resp["result"]["message_id"]
        except Exception:
            params = {"chat_id": OWNER_TG_ID, "text": chunk}
            if reply_to and i == 0:
                params["reply_to_message_id"] = reply_to
            if reply_markup and i == 0:
                params["reply_markup"] = reply_markup
            try:
                resp = await asyncio.to_thread(tg_call, "sendMessage", params)
                last_id = resp["result"]["message_id"]
            except Exception as e:
                print(f"tg_send failed: {e}", flush=True)
    return last_id



async def tg_set_commands():
    """Reset bot command menu to router's (Hermes overwrites it in direct mode)."""
    if not TG_TOKEN:
        return
    cmds = [
        ("menu", "主菜单"), ("list", "全部机器与状态"),
        ("direct", "直连一台机器"), ("memory", "中央记忆"),
        ("ok", "当前状态"), ("new", "开新会话线"),
        ("discard", "丢弃当前会话"), ("sessions", "会话线列表"),
        ("cancel", "取消当前任务"), ("reports", "未读汇报"),
        ("broadcast", "群发全部"), ("help", "帮助"),
    ]
    for g in GROUPS:
        if g.isascii() and g.replace("_", "").isalnum():
            cmds.insert(2, (g, f"切换 {pretty_group(g)} 组机器"))
    payload = [{"command": c, "description": d} for c, d in cmds]
    # Hermes direct mode sets menus on all three scopes; reset every scope,
    # otherwise the private-chat scope keeps showing Hermes native commands.
    for scope in (None, {"type": "all_private_chats"}, {"type": "all_group_chats"}):
        params = {"commands": payload}
        if scope:
            params["scope"] = scope
        try:
            await asyncio.to_thread(tg_call, "setMyCommands", params)
        except Exception as e:
            print(f"setMyCommands failed: {e}", flush=True)

async def tg_download(file_id):
    """Download a TG file, return (base64, mime)."""
    import base64 as _b64
    resp = await asyncio.to_thread(tg_call, "getFile", {"file_id": file_id})
    path = resp["result"]["file_path"]
    def _fetch():
        req = urllib.request.Request(f"https://api.telegram.org/file/bot{TG_TOKEN}/{path}",
                                     headers={"User-Agent": "hermes-router/1.0"})
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.read(), r.headers.get_content_type()
    data, mime = await asyncio.to_thread(_fetch)
    if len(data) > 8 * 1024 * 1024:
        raise ValueError("文件超过 8MB")
    return _b64.b64encode(data).decode(), mime


async def tg_typing_loop(stop: asyncio.Event):
    while not stop.is_set():
        if TG_TOKEN and OWNER_TG_ID:
            try:
                await asyncio.to_thread(tg_call, "sendChatAction", {"chat_id": OWNER_TG_ID, "action": "typing"})
            except Exception:
                pass
        try:
            await asyncio.wait_for(stop.wait(), timeout=4)
        except asyncio.TimeoutError:
            pass


# ---------- sessions ----------
def current_farm():
    fid = state_get("current_farm", next(iter(FARMS), None))
    return fid if fid in FARMS else next(iter(FARMS), None)


def current_session(group):
    sid = state_get(f"session:{group}")
    if sid and DB.execute("SELECT 1 FROM sessions WHERE id=?", (sid,)).fetchone():
        return sid
    return new_session(group, "default")


def new_session(group, name):
    sid = uuid.uuid4().hex[:8]
    now = time.time()
    DB.execute("INSERT INTO sessions VALUES(?,?,?,?,?)", (sid, group, name or sid, now, now))
    DB.commit()
    state_set(f"session:{group}", sid)
    return sid


def session_context(sid, rounds=20):
    rows = DB.execute(
        "SELECT role,content FROM messages WHERE session_id=? ORDER BY id DESC LIMIT ?",
        (sid, rounds * 2),
    ).fetchall()
    return [{"role": r["role"], "content": r["content"]} for r in reversed(rows)]


def record(sid, role, content, farm=None):
    DB.execute("INSERT INTO messages(session_id,role,content,farm,ts) VALUES(?,?,?,?,?)",
               (sid, role, content, farm, time.time()))
    DB.execute("UPDATE sessions SET updated=? WHERE id=?", (time.time(), sid))
    DB.commit()


# ---------- chat dispatch ----------
async def dispatch_chat(farm_id, text, session_id=None, images=None, voice=None, on_queued=None, queue_offline=True, files=None):
    """Serial per farm, parallel across farms. Queues when farm offline."""
    group = FARMS[farm_id]["group"]
    sid = session_id or current_session(group)
    record(sid, "user", text or "[图片/语音]", farm_id)
    roster_lines = []
    for fid, cfg in FARMS.items():
        roster_lines.append(f"- {display_name(fid)}（{pretty_group(cfg['group'])} 组，{'在线' if fid in farms else '离线'}）")
    identity = {
        "role": "system",
        "content": (
            f"你是 {display_name(farm_id)}，属于 {pretty_group(group)} 组，通过单 bot 路由与主人对话；"
            f"同组共享会话线与长期记忆，跨组隔离。全部成员名单：\n" + "\n".join(roster_lines) +
            "\n主人问你叫什么、组里有谁、其他组有谁时，按名单回答；不要假装不知道。"
        ),
    }
    payload = {"farm": farm_id, "session_id": sid, "group": group,
               "context": [identity] + session_context(sid)[:-1], "text": text}
    model = state_get(f"model:{farm_id}") or state_get("model:global")
    if model:
        payload["model"] = model
    if images:
        payload["images"] = images
    if voice:
        payload["voice"] = voice
    if files:
        payload["files"] = files
    lock = farm_locks.setdefault(farm_id, asyncio.Lock())
    if lock.locked() and farms.get(farm_id) is not None and on_queued:
        farm_waiting[farm_id] = farm_waiting.get(farm_id, 0) + 1
        try:
            await on_queued(farm_waiting[farm_id])
        finally:
            pass
    async with lock:
        if farm_waiting.get(farm_id):
            farm_waiting[farm_id] -= 1
        return await _dispatch_locked(farm_id, payload, sid, queue_offline)


async def _dispatch_locked(farm_id, payload, sid, queue_offline=True):
    group = FARMS[farm_id]["group"]
    farm = farms.get(farm_id)
    if farm is None and not queue_offline:
        return f"[{display_name(farm_id)}] 离线，跳过本轮发言。", sid, True
    if farm is None:
        qid = str(uuid.uuid4())
        DB.execute("INSERT INTO queue(id,farm,payload,ts) VALUES(?,?,?,?)",
                   (qid, farm_id, json.dumps(payload), time.time()))
        DB.commit()
        return f"[{display_name(farm_id)}] 离线，消息已入队，上线后自动送达。", sid, True
    mid = str(uuid.uuid4())
    fut = asyncio.get_running_loop().create_future()
    pending[mid] = fut
    farm.dispatch_active += 1
    try:
        await send(farm.ws, "chat", payload, mid)
        reply = await asyncio.wait_for(fut, timeout=CHAT_TIMEOUT)
    except asyncio.TimeoutError:
        return f"[{display_name(farm_id)}] 处理超时（{CHAT_TIMEOUT}s），任务状态未知，未自动重发。", sid, False
    except Exception as e:
        return f"[{display_name(farm_id)}] 发送失败：{e}", sid, False
    finally:
        farm.dispatch_active = max(0, farm.dispatch_active - 1)
        pending.pop(mid, None)
    if reply.get("error"):
        err = reply["error"]
        if "未就绪" in err or "409" in err or "conflict" in err.lower():
            await asyncio.sleep(20)
            farm2 = farms.get(farm_id)
            if farm2 is not None:
                new_sid = new_session(group)
                payload["session_id"] = new_sid
                mid2 = str(uuid.uuid4())
                fut2 = asyncio.get_running_loop().create_future()
                pending[mid2] = fut2
                try:
                    await send(farm2.ws, "chat", payload, mid2)
                    reply2 = await asyncio.wait_for(fut2, timeout=CHAT_TIMEOUT)
                    if not reply2.get("error"):
                        record(new_sid, "assistant", reply2.get("text", ""), farm_id)
                        return f"[{display_name(farm_id)}] {reply2.get('text','')}", new_sid, False
                except Exception:
                    pass
                finally:
                    pending.pop(mid2, None)
        return f"[{display_name(farm_id)}] ❌ {err}", sid, False
    record(sid, "assistant", reply.get("text", ""), farm_id)
    # ask connector to push memory after each turn
    try:
        await send(farm.ws, "control", {"action": "sync_memory"})
    except Exception:
        pass
    return f"[{display_name(farm_id)}] {reply.get('text','')}", sid, False


def schedule_queue_retry(farm_id):
    """Retry a queued message later (e.g. farm online but its Hermes not ready yet)."""
    if farm_id in queue_retry_scheduled:
        return
    queue_retry_scheduled.add(farm_id)

    async def _retry():
        await asyncio.sleep(QUEUE_RETRY_SECS)
        # Clear before flushing so a failure inside can schedule the next retry.
        queue_retry_scheduled.discard(farm_id)
        farm = farms.get(farm_id)
        if farm is not None:
            await flush_queue(farm)

    asyncio.create_task(_retry())


async def flush_queue(farm: Farm):
    # Same per-farm lock as live dispatch: queued and live messages never
    # run on one farm at once, and duplicate flushes cannot double-deliver.
    async with farm_locks.setdefault(farm.id, asyncio.Lock()):
        rows = DB.execute("SELECT * FROM queue WHERE farm=? AND status='pending' ORDER BY ts", (farm.id,)).fetchall()
        for row in rows:
            payload = json.loads(row["payload"])
            DB.execute("UPDATE queue SET status='sent' WHERE id=?", (row["id"],))
            DB.commit()
            mid = str(uuid.uuid4())
            fut = asyncio.get_running_loop().create_future()
            pending[mid] = fut
            farm.busy = True
            try:
                await send(farm.ws, "chat", payload, mid)
                reply = await asyncio.wait_for(fut, timeout=CHAT_TIMEOUT)
            except asyncio.TimeoutError:
                # The task may still be running on the farm; keep the row for
                # the next reconnect instead of auto-retrying into a duplicate.
                DB.execute("UPDATE queue SET status='pending' WHERE id=?", (row["id"],))
                DB.commit()
                await tg_send(f"[{display_name(farm.id)}] 离线队列送达超时，已保留，下次上线再送。")
                return
            except Exception as e:
                DB.execute("UPDATE queue SET status='pending' WHERE id=?", (row["id"],))
                DB.commit()
                print(f"queue flush failed for {farm.id}: {e}; retry scheduled", flush=True)
                schedule_queue_retry(farm.id)
                return
            finally:
                farm.busy = False
                pending.pop(mid, None)
            if reply.get("error"):
                # Farm is connected but its Hermes is not ready yet: keep the
                # row and retry until it answers, preserving queue order.
                DB.execute("UPDATE queue SET status='pending' WHERE id=?", (row["id"],))
                DB.commit()
                schedule_queue_retry(farm.id)
                return
            text = reply.get("text", "")
            record(payload["session_id"], "assistant", text, farm.id)
            await tg_send(f"[{display_name(farm.id)}] （离线队列送达）{text}")
            DB.execute("UPDATE queue SET status='done' WHERE id=?", (row["id"],))
            DB.commit()


# ---------- reports ----------
LEVEL_ICON = {"ok": "✅", "warn": "⚠️", "fail": "❌"}


async def handle_report(farm: Farm, p):
    farm.last_report = time.time()
    cur = DB.execute("INSERT INTO reports(farm,task,level,body,ts) VALUES(?,?,?,?,?)",
                     (farm.id, p.get("task", "?"), p.get("level", "ok"), p.get("body", ""), time.time()))
    DB.commit()
    rid = cur.lastrowid
    if p.get("level") in ("warn", "fail"):
        msg_id = await tg_send(f"[{display_name(farm.id)} · {p.get('task','?')}] {LEVEL_ICON.get(p.get('level'),'')} {p.get('body','')}")
        if msg_id:
            DB.execute("UPDATE reports SET tg_message_id=?, read=1 WHERE id=?", (msg_id, rid))
            DB.execute("INSERT OR REPLACE INTO tg_map VALUES(?,?,?)",
                       (msg_id, farm.id, current_session(farm.group)))
            DB.commit()


# ---------- WSS handler ----------
async def handler(ws):
    farm = None
    try:
        raw = await asyncio.wait_for(ws.recv(), timeout=15)
        msg = json.loads(raw)
        if msg.get("type") == "enroll":
            p = msg["payload"]
            ident = hashlib.sha256(p.get("key", "").encode()).hexdigest()
            if ident in IDENTITIES:
                fid = IDENTITIES[ident]
                await send(ws, "enroll_ack", {"ok": True, "farm_id": fid, "group": FARMS[fid]["group"]})
                await ws.close()
                return
            eid = uuid.uuid4().hex[:8]
            fut = asyncio.get_running_loop().create_future()
            ENROLL_PENDING[eid] = {"fut": fut, "payload": p}
            row = [{"text": f"✅ 加入 {pretty_group(g)} 组", "callback_data": f"enroll:{eid}:{g}"} for g in GROUPS]
            row.append({"text": "❌ 拒绝", "callback_data": f"enroll:{eid}:deny"})
            await tg_send(
                f"🆕 新机器申请加入路由：主机 {p.get('hostname','?')}，自报名字 {p.get('name') or '（未填）'}，"
                f"期望组 {p.get('desired_group') or '（未填）'}。10 分钟内点按钮批准，路由自动分配编号。",
                reply_markup={"inline_keyboard": [row]})
            try:
                result = await asyncio.wait_for(fut, timeout=CHAT_TIMEOUT)
            except asyncio.TimeoutError:
                result = {"ok": False, "error": "enroll timeout"}
            ENROLL_PENDING.pop(eid, None)
            await send(ws, "enroll_ack", result)
            await ws.close()
            return
        assert msg.get("type") == "hello", "first message must be hello"
        p = msg["payload"]
        fid, group, key = p.get("farm"), p.get("group"), p.get("key", "")
        identity = p.get("identity") or (hashlib.sha256(key.encode()).hexdigest() if key else "")
        if identity and identity in IDENTITIES:
            fid = IDENTITIES[identity]  # router-side mapping wins; connector id is only a cache
            group = FARMS.get(fid, {}).get("group", group)
        expected = ENV.get(f"FARM_KEY_{fid}", "")
        enrolled_hash = FARMS.get(fid, {}).get("key_sha256", "")
        key_ok = (expected and key == expected) or (
            enrolled_hash and hashlib.sha256(key.encode()).hexdigest() == enrolled_hash)
        if fid not in FARMS or not key_ok:
            await send(ws, "hello_ack", {"ok": False, "error": "auth failed"})
            await ws.close(code=4401)
            print(f"rejected connector farm={fid} (auth)", flush=True)
            return
        if FARMS[fid]["group"] != group:
            await send(ws, "hello_ack", {"ok": False, "error": "group mismatch"})
            await ws.close(code=4403)
            await tg_send(f"⚠️ {display_name(fid)} 组别不一致，已拒绝接入。")
            return
        if identity and IDENTITIES.get(identity) != fid:
            IDENTITIES[identity] = fid
            save_identities()
        farm = Farm(fid, group, ws)
        farm.direct_capable = bool(p.get("direct_capable"))
        farm.permanent_direct = bool(p.get("permanent_direct"))
        farms[fid] = farm
        snap = mem_snapshot(group)
        await send(ws, "hello_ack", {"ok": True, "farm_id": fid, "direct_farm": DIRECT["farm"],
                                     "memory_version": snap["version"], "memory_hash": snap["hash"]})
        print(f"farm online: {fid} group={group}", flush=True)
        conn_version = int(p.get("memory_version") or 0)
        if mem_sync_enabled(group) and p.get("memory_hash") != snap["hash"]:
            if state_get("seed_from") == fid:
                await send(ws, "control", {"action": "sync_memory", "base_version": snap["version"]})
            elif conn_version == snap["version"] or (conn_version == 0 and not any(snap["files"].values())):
                # local edits on top of current central version (or first seed into empty central)
                await send(ws, "control", {"action": "sync_memory", "base_version": snap["version"]})
            else:
                await send(ws, "memory_sync", snap)
        asyncio.create_task(flush_queue(farm))
        latest = BASE / "connector-latest.py"
        if latest.exists():
            code = latest.read_bytes()
            digest = hashlib.sha256(code).hexdigest()
            if p.get("code_sha256") != digest:
                print(f"pushing connector update to {fid}", flush=True)
                await send(ws, "control", {"action": "update_connector",
                                           "code_b64": base64.b64encode(code).decode(),
                                           "sha256": digest})
        async for raw in ws:
            msg = json.loads(raw)
            typ, p, mid = msg.get("type"), msg.get("payload", {}), msg.get("id")
            farm.last_seen = time.time()
            if typ == "heartbeat":
                farm.busy = bool(p.get("busy")); farm.version = p.get("version")
                farm.direct_capable = bool(p.get("direct_capable"))
                farm.permanent_direct = bool(p.get("permanent_direct"))
                farm.run_secs = int(p.get("run_secs") or 0)
                farm.run_idle_secs = int(p.get("run_idle_secs") or 0)
                farm.run_kind = p.get("run_kind") or "" 
            elif typ == "direct_ack":
                fut = direct_waiters.get(str(p.get("session")) + ":" + str(p.get("action")))
                if fut and not fut.done():
                    fut.set_result(p)
            elif typ == "direct_returned":
                if DIRECT["farm"] == farm.id:
                    asyncio.create_task(end_direct(p.get("reason") or "主人切回"))
            elif typ == "chat_reply":
                fut = pending.get(p.get("reply_to"))
                if fut and not fut.done():
                    fut.set_result(p)
            elif typ == "farm_notice":
                msg_id = await tg_send(f"[{display_name(farm.id)}] {p.get('text', '')}")
                if msg_id:
                    # Replying to this notice temporarily routes to this
                    # farm (current farm unchanged) via tg_map lookup.
                    DB.execute("INSERT OR REPLACE INTO tg_map VALUES(?,?,?)",
                               (msg_id, farm.id, current_session(farm.group)))
                    DB.commit()
            elif typ == "chat_status":
                pass
            elif typ == "status_report":
                fut = status_waiters.get(p.get("query_id"))
                if fut and not fut.done():
                    fut.set_result(p)
            elif typ == "steer_result":
                if p.get("ok"):
                    await tg_send(f"[{display_name(farm.id)}] 已插话给当前任务。")
                else:
                    await tg_send(f"[{display_name(farm.id)}] 插话失败：{p.get('error','')}。可改发排队。")
            elif typ == "voice_transcript":
                await tg_send(f"[{display_name(farm.id)}] 🎤 语音转文字：{p.get('text','')}")
            elif typ == "approval_request":
                aid = uuid.uuid4().hex[:8]
                approvals[aid] = {"farm": farm.id, "run_id": p.get("run_id")}
                choices = p.get("choices") or ["once", "deny"]
                labels = {"once": "✅ 批准一次", "session": "✅ 本会话批准",
                          "permanent": "✅ 永久批准", "deny": "❌ 拒绝"}
                row = [{"text": labels.get(c, c), "callback_data": f"appr:{aid}:{c}"} for c in choices]
                await tg_send(
                    f"[{display_name(farm.id)}] ⚠️ 需要审批（5 分钟内有效，不批自动拒绝）：\n"
                    f"{p.get('description','')}\n{p.get('command','')}",
                    reply_markup={"inline_keyboard": [row]})
            elif typ == "report":
                await handle_report(farm, p)
            elif typ == "memory_push":
                if not mem_sync_enabled(farm.group):
                    continue
                snap = mem_snapshot(farm.group)
                if p.get("hash") == snap["hash"]:
                    pass
                elif not any((p.get("files") or {}).values()):
                    # empty local memory never conflicts; just sync central down
                    await send(ws, "memory_sync", snap)
                elif state_get("seed_from") == farm.id:
                    state_set("seed_from", "")
                    new = mem_store(farm.group, p.get("files", {}))
                    print(f"memory seeded group={farm.group} v{new['version']} from {farm.id}", flush=True)
                    for other in list(farms.values()):
                        if other.group == farm.group:
                            try: await send(other.ws, "memory_sync", new)
                            except Exception: pass
                    await tg_send(f"✅ {pretty_group(farm.group)} 组记忆已以 {display_name(farm.id)} 为准同步全组。")
                elif p.get("force") or p.get("base_version") == snap["version"]:
                    # force = owner explicitly chose sync on direct return
                    new = mem_store(farm.group, p.get("files", {}))
                    for other in list(farms.values()):
                        if other.group == farm.group:
                            try: await send(other.ws, "memory_sync", new)
                            except Exception: pass
                    print(f"memory updated group={farm.group} v{new['version']} from {farm.id}", flush=True)
                    if p.get("force"):
                        await tg_send(f"✅ {display_name(farm.id)} 的经验已同步到 {pretty_group(farm.group)} 组（记忆 v{new['version']}）。")
                else:
                    conflict = mem_dir(farm.group) / f"conflict-{farm.id}-{int(time.time())}.json"
                    conflict.write_text(json.dumps(p, ensure_ascii=False))
                    await tg_send(f"⚠️ {pretty_group(farm.group)} 组记忆冲突，两份都已保留，请裁决。")
                    await send(ws, "memory_sync", snap)
    except Exception as e:
        print(f"connector handler error farm={farm.id if farm else '?'}: {e}", flush=True)
    finally:
        if farm and farms.get(farm.id) is farm:
            del farms[farm.id]
            print(f"farm offline: {farm.id}", flush=True)
            if DIRECT["farm"] == farm.id:
                # Direct mode: conversation runs on the farm's native telegram;
                # a connector disconnect must not steal it back. Lease expiry
                # (farm-side timer) or /router on the farm ends direct.
                asyncio.create_task(tg_send(
                    f"⚠️ {display_name(farm.id)} 连接器掉线，但仍保持直连，"
                    "继续直接跟它聊；租约到期或它发 /router 会切回。"))
            elif getattr(farm, "dispatch_active", 0) > 0:
                asyncio.create_task(tg_send(
                    f"⚠️ {display_name(farm.id)} 断线，正在跑的任务可能中断，"
                    "等它重新上线确认。"))



ROOM_TASK = None
async def run_room(farm_ids, topic, rounds=2):
    """Meeting room: farms take turns, each sees the full transcript so far."""
    transcript = [f"主人话题：{topic}"]
    names = "、".join(display_name(f) for f in farm_ids)
    await tg_send(f"🏠 会话室开启 · {names} · {rounds} 轮\n话题：{topic}")
    for rnd in range(1, rounds + 1):
        for fid in farm_ids:
            prompt = (
                f"你在会话室里和 {names} 一起讨论。以下是目前的完整记录：\n"
                + "\n".join(transcript)
                + f"\n\n现在轮到你（{display_name(fid)}）发言，第 {rnd}/{rounds} 轮。"
                  "回应其他人的观点，推进讨论，不要重复已经说过的，简洁有观点。"
            )
            reply, _sid, queued = await dispatch_chat(fid, prompt, queue_offline=False)
            body = reply.split("] ", 1)[-1] if "] " in reply else reply
            transcript.append(f"{display_name(fid)}：{body}")
            await tg_send(reply)
    await tg_send("🏠 会话室结束。")

async def run_room_safe(farm_ids, topic):
    global ROOM_TASK
    ROOM_TASK = asyncio.current_task()
    try:
        await run_room(farm_ids, topic)
    except asyncio.CancelledError:
        await tg_send("🏠 会话室已结束。")
    except Exception as e:
        print("room error:", e, flush=True)
        await tg_send(f"🏠 会话室出错。")


def kb(rows):
    return {"inline_keyboard": rows}

async def send_main_menu():
    await tg_send("🤖 Hermes 路由",
        reply_markup=kb([
            [{"text": "🖥 机器", "callback_data": "menu:farm_list"},
             {"text": "👥 组", "callback_data": "menu:groups"}],
            [{"text": "🧠 中央记忆", "callback_data": "menu:memory"},
             {"text": "🤖 模型", "callback_data": "menu:model"}],
            [{"text": "💬 会话", "callback_data": "menu:session"},
             {"text": "📬 汇报", "callback_data": "menu:reports"}],
            [{"text": "📣 群发", "callback_data": "menu:broadcast"},
             {"text": "🏠 会话室", "callback_data": "menu:room"}],
            [{"text": "❓ 帮助", "callback_data": "menu:help"}],
        ]))

async def send_farm_list():
    rows = []
    for fid in sorted(FARMS):
        f = farms.get(fid)
        mark = "● " if fid == current_farm() else ""
        state = "在线" if f else "离线"
        rows.append([{"text": f"{mark}{display_name(fid)}（{state}）", "callback_data": f"menu:farm:{fid}"}])
    rows.append([{"text": "⬅️ 主菜单", "callback_data": "menu:main"}])
    await tg_send("🖥 机器列表", reply_markup=kb(rows))

async def send_farm_detail(fid):
    f = farms.get(fid)
    cfg = FARMS[fid]
    lines = [f"🖥 {display_name(fid)}", "",
             f"组别：{pretty_group(cfg['group'])} 组",
             f"状态：{'忙碌' if farm_busy(f) else '在线' if f else '离线'}",
             f"当前对象：{'是' if fid == current_farm() else '否'}"]
    rows = [
        [{"text": "✅ 切换到这台", "callback_data": f"use:{fid}"},
         {"text": "🔌 直连这台", "callback_data": f"direct:{fid}"}],
        [{"text": "✏️ 改昵称", "callback_data": f"menu:rename:{fid}"},
         {"text": "🔀 交换编号", "callback_data": f"menu:remap:{fid}"}],
        [{"text": "📦 移到别的组", "callback_data": f"menu:move:{fid}"},
         {"text": "🧠 这台的模型", "callback_data": f"menu:farm_model:{fid}"}],
        [{"text": "🗑 删除成员", "callback_data": f"menu:del:{fid}"}],
        [{"text": "⬅️ 机器列表", "callback_data": "menu:farm_list"}],
    ]
    await tg_send("\n".join(lines), reply_markup=kb(rows))

async def send_group_menu():
    rows = []
    for g in GROUPS:
        n = sum(1 for c in FARMS.values() if c["group"] == g)
        rows.append([{"text": f"{pretty_group(g)} 组（{n} 台）", "callback_data": f"menu:group:{g}"}])
    rows.append([{"text": "➕ 添加组", "callback_data": "menu:group_add"}])
    rows.append([{"text": "⬅️ 主菜单", "callback_data": "menu:main"}])
    await tg_send("👥 组列表", reply_markup=kb(rows))

async def send_group_detail(g):
    members = sorted(f for f, c in FARMS.items() if c["group"] == g)
    lines = [f"👥 {pretty_group(g)} 组", "", f"成员：{len(members)} 台"]
    rows = [[{"text": f"{display_name(f)}（{'在线' if f in farms else '离线'}）",
              "callback_data": f"menu:farm:{f}"}] for f in members]
    rows.append([{"text": "🧠 中央记忆", "callback_data": f"menu:memory:{g}"}])
    rows.append([{"text": "✏️ 改组名", "callback_data": f"menu:group_rename:{g}"},
                 {"text": "🗑 删除这个组", "callback_data": f"menu:group_del:{g}"}])
    rows.append([{"text": "⬅️ 组列表", "callback_data": "menu:groups"}])
    await tg_send("\n".join(lines), reply_markup=kb(rows))

# ---------- TG commands ----------
def resolve_farm(token):
    """Accept muse-A / muse-a / @muse-A / muse:A style tokens."""
    t = token.strip().lstrip("@").rstrip(":：").replace(":", "-").replace("/", "-").lower()
    for fid in FARMS:
        if fid.lower() == t or display_name(fid).lower() == t:
            return fid
    # group-name form: muse-晚晚
    for fid, cfg in FARMS.items():
        if cfg.get("name") and f"{cfg['group']}-{cfg['name']}".lower() == t:
            return fid
    return None


def resolve_in_group(group, token):
    """Resolve a/A/晚晚 within one group."""
    tok = token.strip().lstrip("@").rstrip(":：")
    for fid, cfg in FARMS.items():
        if cfg["group"] != group:
            continue
        letter = fid.split("-", 1)[-1]
        if tok.upper() == letter or (cfg.get("name") and tok == cfg["name"]):
            return fid
    return resolve_farm(tok)


def list_text():
    lines = ["🖥 Hermes 名单"]
    groups = {}
    for fid, cfg in FARMS.items():
        groups.setdefault(cfg["group"], []).append(fid)
    for group in sorted(groups):
        lines.append(f"\n【{pretty_group(group)} 组】")
        for fid in sorted(groups[group]):
            f = farms.get(fid)
            mark = "● " if fid == current_farm() else "○ "
            if f:
                if DIRECT["farm"] == fid:
                    status = "直连中"
                elif farm_busy(f) and getattr(f, "run_idle_secs", 0) > 180:
                    status = "疑似卡死"
                elif farm_busy(f):
                    status = f"工作中（{getattr(f, 'run_kind', '') or '处理中'}）"
                else:
                    status = "在线"
                hb = f"{int(time.time()-f.last_seen)}s 前"
                rep = time.strftime("%m-%d %H:%M", time.localtime(f.last_report)) if f.last_report else "无"
                lines.append(f"{mark}{display_name(fid)} · {status} · 心跳 {hb} · 汇报 {rep}")
            else:
                q = DB.execute("SELECT COUNT(*) c FROM queue WHERE farm=? AND status='pending'", (fid,)).fetchone()["c"]
                lines.append(f"{mark}{display_name(fid)} · 离线 · 队列 {q} 条")
    lines.append(f"\n当前对象：{display_name(current_farm())}")
    return "\n".join(lines)


PENDING_INPUT = {}
BUSY_PENDING = {}
status_waiters = {}


def farm_busy(f):
    return bool(f and (f.busy or getattr(f, "dispatch_active", 0) > 0))


def farm_status_text(fid):
    f = farms.get(fid)
    q = DB.execute("SELECT COUNT(*) c FROM queue WHERE farm=? AND status='pending'", (fid,)).fetchone()["c"]
    waiting = farm_waiting.get(fid, 0)
    if f is None:
        return f"🔴 {display_name(fid)} 离线，队列 {q} 条，上线自动送达。"
    hb = int(time.time() - f.last_seen)
    if farm_busy(f) or waiting:
        idle = getattr(f, "run_idle_secs", 0)
        kind = getattr(f, "run_kind", "")
        mins = getattr(f, "run_secs", 0) // 60
        if idle > 180:
            return f"🔴 {display_name(fid)} 疑似卡死或已中断：已跑 {mins} 分钟，{idle} 秒没有任何活动（最后：{kind or '未知'}）。发 /cancel 取消后重发。"
        return f"🟡 {display_name(fid)} 工作中：已跑 {mins} 分钟，{kind or '处理中'}，最近活动 {idle} 秒前，排队 {waiting} 条，心跳 {hb} 秒前。"
    return f"🟢 {display_name(fid)} 正常，可直接对话，心跳 {hb} 秒前。"


def is_cmd(text, *names):
    head = text.split(None, 1)[0].lower() if text.split() else ""
    return head in names

async def handle_tg_text(text, reply_to_msg_id=None, user_msg_id=None, images=None, voice=None, files=None, reply_to_text=None):
    text = text.strip()
    if PENDING_INPUT.get("kind") and not text.startswith("/"):
        kind = PENDING_INPUT.pop("kind")
        if kind == "broadcast":
            await handle_tg_text(f"/broadcast {text}")
            return
        if kind == "rename":
            fid = PENDING_INPUT.pop("fid", "")
            if fid in FARMS:
                FARMS[fid]["name"] = text; save_farms()
                await tg_send(f"✅ 已改名：{display_name(fid)}")
                await send_farm_detail(fid)
            return
        if kind == "group_add":
            g = text.strip().lower()
            if g and g not in GROUPS:
                GROUPS.append(g); save_groups()
                await tg_send(f"✅ 已添加 {pretty_group(g)} 组。")
            await send_group_menu()
            return
        if kind == "group_rename":
            old = PENDING_INPUT.pop("group", "")
            new = text.strip().lower()
            if old in GROUPS and new and new not in GROUPS:
                GROUPS[GROUPS.index(old)] = new; save_groups()
                for cfg in FARMS.values():
                    if cfg["group"] == old: cfg["group"] = new
                save_farms()
                await tg_send(f"✅ 组名已改：{pretty_group(old)} → {pretty_group(new)}")
            await send_group_menu()
            return
        if kind == "model_set":
            await handle_tg_text(f"/model {text}")
            return
        if kind == "memory_edit":
            group = PENDING_INPUT.pop("group", "")
            fname = PENDING_INPUT.pop("file", "MEMORY.md")
            if group in GROUPS and fname in ("MEMORY.md", "USER.md"):
                snap = mem_snapshot(group)
                files = dict(snap["files"])
                files[fname] = text if text.strip() != "清空" else ""
                new_snap = mem_store(group, files)
                for other in list(farms.values()) if mem_sync_enabled(group) else []:
                    if other.group == group:
                        try: await send(other.ws, "memory_sync", new_snap)
                        except Exception: pass
                label = "记忆" if fname == "MEMORY.md" else "用户档案"
                await tg_send(f"✅ {pretty_group(group)} 组{label}已更新，中央记忆 v{new_snap['version']}，已同步在线成员，离线成员上线自动同步。")
            return
        if kind == "session_title":
            await handle_tg_text(f"/title {text}")
            return
        if kind == "farm_model":
            fid = PENDING_INPUT.pop("fid", "")
            if fid in FARMS:
                state_set(f"model:{fid}", "" if text.strip() == "default" else text.strip())
                await tg_send(f"✅ {display_name(fid)} 模型：{text.strip()}")
            return
        if kind == "room_topic":
            members = PENDING_INPUT.pop("members", [])
            if len(members) >= 2:
                asyncio.create_task(run_room_safe(members, text))
            return
    # @<group> <letter> <text>: temporary dispatch
    # to that farm, current farm unchanged (like replying to its msg).
    import re as _re_at
    m_at = _re_at.match(r"@([A-Za-z]+)\s+([A-Za-z])\s+(.+)", text, _re_at.S)
    if m_at and not text.startswith("/"):
        fid_at = resolve_in_group(m_at.group(1).lower(), m_at.group(2))
        if fid_at:
            stop = asyncio.Event()
            task = asyncio.create_task(tg_typing_loop(stop))
            try:
                reply, sid, _ = await dispatch_chat(
                    fid_at, m_at.group(3), current_session(FARMS[fid_at]["group"]))
            finally:
                stop.set(); task.cancel()
            msg_id = await tg_send(reply, reply_to=user_msg_id)
            if msg_id:
                DB.execute("INSERT OR REPLACE INTO tg_map VALUES(?,?,?)", (msg_id, fid_at, sid))
                DB.commit()
            return
    # TG appends @botname to commands in some clients: /muse@xov_hermes_muse_bot -> /muse
    if text.startswith("/"):
        head, sep, rest = text.partition(" ")
        text = head.split("@", 1)[0] + (sep + rest if sep else "")
    if reply_to_msg_id:
        row = DB.execute("SELECT * FROM tg_map WHERE tg_message_id=?", (reply_to_msg_id,)).fetchone()
        if not row and reply_to_text:
            # Notices sent before tg_map recording: parse [Group-Letter-Name]
            import re as _re2
            m = _re2.match(r"\[([^\]]+)\]", reply_to_text.strip())
            if m:
                for _fid in FARMS:
                    if display_name(_fid) == m.group(1).strip():
                        row = {"farm": _fid,
                               "session_id": current_session(FARMS[_fid]["group"])}
                        break
        if row and not text.startswith("/"):
            stop = asyncio.Event()
            task = asyncio.create_task(tg_typing_loop(stop))
            try:
                reply, sid, _ = await dispatch_chat(row["farm"], text, row["session_id"])
            finally:
                stop.set(); task.cancel()
            msg_id = await tg_send(reply)
            if msg_id:
                DB.execute("INSERT OR REPLACE INTO tg_map VALUES(?,?,?)", (msg_id, row["farm"], sid))
                DB.commit()
            return
    group_cmd = None
    for g in {cfg["group"] for cfg in FARMS.values()}:
        if text.lower() == f"/{g}" or text.lower().startswith(f"/{g} "):
            group_cmd = g
            break
    if group_cmd:
        parts = text.split()
        if len(parts) == 1:
            # /muse or /work alone: option buttons to switch
            rows, row = [], []
            for fid, cfg in FARMS.items():
                if cfg["group"] != group_cmd:
                    continue
                letter = fid.split("-", 1)[-1]
                label = f"{letter}-{cfg['name']}" if cfg.get("name") else letter
                mark = "● " if fid == current_farm() else ""
                online = "在线" if fid in farms else "离线"
                row.append({"text": f"{mark}{label}（{online}）", "callback_data": f"use:{fid}"})
                if len(row) == 2:
                    rows.append(row); row = []
            if row:
                rows.append(row)
            await tg_send(f"切换到 {pretty_group(group_cmd)} 组哪台？当前：{display_name(current_farm())}",
                          reply_markup={"inline_keyboard": rows})
        else:
            fid = resolve_in_group(group_cmd, parts[1])
            if fid and FARMS[fid]["group"] == group_cmd:
                state_set("current_farm", fid)
                f = farms.get(fid)
                if f:
                    try:
                        await send(f.ws, "control", {"action": "sync_memory"})
                    except Exception:
                        pass
                await tg_send(f"✅ 已切换到 {display_name(fid)}{'（在线）' if f else '（离线，消息将入队）'}")
            else:
                await tg_send(f"没找到：{parts[1]}。发 /{group_cmd} 看选项。")
    elif is_cmd(text, "/memory"):
        parts = text.split()
        if len(parts) >= 3 and parts[1].lower() == "sync":
            # /memory sync off [group]
            # /memory sync on <group> <letter>  (seed farm required)
            action = parts[2].lower()
            if action == "off":
                group = parts[3].lower() if len(parts) > 3 else GROUPS[0]
                if group not in GROUPS:
                    await tg_send("用法：/memory sync off [组名]")
                else:
                    state_set(f"mem_sync_{group}", "off")
                    await tg_send(f"✅ {pretty_group(group)} 组记忆同步已关闭。")
            elif action == "on":
                if len(parts) < 5:
                    await tg_send("开启同步必须指定种子机器：/memory sync on <组名> <代号>，以该机当前记忆为准同步全组。")
                    return
                group, letter = parts[3].lower(), parts[4]
                fid = resolve_in_group(group, letter) if group in GROUPS else None
                if not fid:
                    await tg_send("用法：/memory sync on <组名> <代号>")
                    return
                state_set("seed_from", fid)
                state_set(f"mem_sync_{group}", "on")
                farm = farms.get(fid)
                if farm:
                    snap = mem_snapshot(group)
                    await send(farm.ws, "control",
                               {"action": "sync_memory", "base_version": snap["version"]})
                    await tg_send(f"✅ {pretty_group(group)} 组记忆同步已开启，以 {display_name(fid)} 为种子同步全组。")
                else:
                    await tg_send(f"✅ {pretty_group(group)} 组记忆同步已开启，种子 {display_name(fid)} 上线后自动同步全组。")
            else:
                await tg_send("用法：/memory sync off [组名]；/memory sync on <组名> <代号>")
            return
        if len(parts) == 1 and len(GROUPS) > 1:
            rows = [[{"text": f"🧠 {pretty_group(g)} 组", "callback_data": f"menu:memory:{g}"}]
                    for g in GROUPS]
            rows.append([{"text": "⬅️ 主菜单", "callback_data": "menu:main"}])
            await tg_send("🧠 中央记忆 · 选组", reply_markup=kb(rows))
            return
        group = parts[1].lower() if len(parts) > 1 else GROUPS[0]
        if group not in GROUPS:
            await tg_send(f"没有 {group} 组。发 /group 看全部。")
        else:
            snap = mem_snapshot(group)
            body = snap["files"]["MEMORY.md"] or "（空）"
            user = snap["files"]["USER.md"] or "（空）"
            await tg_send(
                f"🧠 {pretty_group(group)} 组中央记忆 v{snap['version']}\n\n"
                f"【MEMORY】\n{body}\n\n【USER】\n{user}",
                reply_markup=kb([
                    [{"text": "✏️ 编辑 MEMORY", "callback_data": f"memory_edit:{group}:MEMORY.md"},
                     {"text": "✏️ 编辑 USER", "callback_data": f"memory_edit:{group}:USER.md"}],
                    [{"text": "⬅️ 主菜单", "callback_data": "menu:main"}]]))
    elif is_cmd(text, "/direct"):
        parts = text.split()
        fid, lease, permanent = current_farm(), 30, False
        rest = parts[1:]
        if rest and rest[-1].lower() in ("permanent", "永久"):
            permanent, rest = True, rest[:-1]
        if rest and rest[-1].isdigit():
            lease, rest = int(rest[-1]), rest[:-1]
        if len(rest) >= 2:
            fid = resolve_in_group(rest[0], rest[1])
        elif len(rest) == 1:
            fid = resolve_farm(rest[0])
        if not fid:
            await tg_send("用法：/direct [组名] [代号] [租约分钟|permanent]")
        else:
            asyncio.create_task(start_direct(fid, lease, permanent))
    elif is_cmd(text, "/list"):
        await tg_send(list_text())
    elif is_cmd(text, "/use"):
        parts = text.split()
        fid = None
        if len(parts) >= 3:
            fid = resolve_farm(f"{parts[1]}-{parts[2]}")
        elif len(parts) == 2:
            fid = resolve_farm(parts[1])
        if len(parts) == 1:
            await tg_send(f"当前对象：{display_name(current_farm())}\n{list_text()}")
        elif fid:
            state_set("current_farm", fid)
            f = farms.get(fid)
            if f:
                try:
                    await send(f.ws, "control", {"action": "sync_memory"})
                except Exception:
                    pass
            await tg_send(f"✅ 已切换到 {display_name(fid)}{'（在线）' if f else '（离线，消息将入队）'}")
        else:
            await tg_send(f"没找到这台。发 /list 看全部。")
    elif is_cmd(text, "/new"):
        group = FARMS[current_farm()]["group"]
        name = text[4:].strip() or None
        sid = new_session(group, name)
        await tg_send(f"✅ {pretty_group(group)} 组新会话线：{name or '未命名'}")
    elif is_cmd(text, "/discard", "/reset", "/clear"):
        group = FARMS[current_farm()]["group"]
        sid = new_session(group, None)
        await tg_send(f"✅ 已丢弃当前会话线，{pretty_group(group)} 组开新会话（记忆不变）。")
    elif is_cmd(text, "/retry"):
        group = FARMS[current_farm()]["group"]
        row = DB.execute("SELECT body FROM messages WHERE session_id=? AND role='user' ORDER BY ts DESC LIMIT 1", (current_session(group),)).fetchone()
        if row:
            reply, _, _ = await dispatch_chat(current_farm(), row["body"])
            await tg_send(reply)
        else:
            await tg_send("没有可重试的消息。")
    elif text.strip().lower() == "/ok":
        fid = current_farm()
        f = farms.get(fid)
        if not f:
            await tg_send(farm_status_text(fid))
        else:
            qid = uuid.uuid4().hex[:8]
            fut = asyncio.get_running_loop().create_future()
            status_waiters[qid] = fut
            try:
                await send(f.ws, "control", {"action": "status_query", "query_id": qid})
                rep = await asyncio.wait_for(fut, timeout=8)
                lines = [farm_status_text(fid)]
                if rep.get("gateway_ok") is False:
                    lines.append("⚠️ 它本机 Hermes gateway 健康检查不通。")
                elif rep.get("hermes_version"):
                    lines.append(f"Hermes v{rep['hermes_version']} 健康。")
                if rep.get("run_status"):
                    lines.append(f"当前任务状态：{rep['run_status']}")
                tr = rep.get("task_resume") or {}
                if tr.get("status"):
                    labels = {"running": "运行中", "resuming": "恢复执行中",
                              "interrupted": "已中断，待恢复", "done": "已完成"}
                    lines.append(f"任务恢复状态：{labels.get(tr['status'], tr['status'])}"
                                 f"（已自动恢复 {tr.get('resume_count', 0)} 次，"
                                 f"自动审批{'开' if tr.get('auto_approve') else '关'}）")
                    if tr.get("task"):
                        lines.append(f"当前任务：{tr['task']}")
                    if tr.get("previous_task"):
                        lines.append(f"此前中断任务：{tr['previous_task']}")
                if rep.get("mem_available_mb") is not None:
                    lines.append(f"内存可用 {rep['mem_available_mb']}MB / {rep.get('mem_total_mb', '?')}MB，"
                                 f"连接器已运行 {rep.get('connector_uptime_secs', 0) // 60} 分钟。")
                await tg_send("\n".join(lines))
            except Exception:
                await tg_send(farm_status_text(fid) + "\n（实时查询无应答，以上为心跳数据）")
            finally:
                status_waiters.pop(qid, None)
    elif is_cmd(text, "/status"):
        await tg_send(list_text())
    elif is_cmd(text, "/agents"):
        await tg_send(list_text())
    elif is_cmd(text, "/title"):
        name = text[6:].strip()
        group = FARMS[current_farm()]["group"]
        if name:
            DB.execute("UPDATE sessions SET name=? WHERE id=?", (name, current_session(group))); DB.commit()
            await tg_send(f"✅ 会话线已命名：{name}")
        else:
            await tg_send("用法：/title 名字")
    elif is_cmd(text, "/undo"):
        group = FARMS[current_farm()]["group"]
        DB.execute("DELETE FROM messages WHERE id=(SELECT MAX(id) FROM messages WHERE session_id=?)", (current_session(group),)); DB.commit()
        await tg_send("✅ 已撤销最后一轮。")
    elif is_cmd(text, "/compress", "/pause"):
        await tg_send("这个命令在路由模式下不需要，上下文由路由管理。")
    elif is_cmd(text, "/approve", "/deny"):
        await tg_send("审批点按钮即可。")
    elif is_cmd(text, "/sessions"):
        group = FARMS[current_farm()]["group"]
        rows = DB.execute("SELECT s.*, (SELECT COUNT(*) FROM messages m WHERE m.session_id=s.id) c FROM sessions s WHERE grp=? ORDER BY updated DESC LIMIT 20", (group,)).fetchall()
        cur = current_session(group)
        buttons = []
        for r in rows:
            label = r["name"] if r["name"] and r["name"] != "default" else "默认会话"
            mark = "● " if r["id"] == cur else ""
            when = time.strftime("%m-%d %H:%M", time.localtime(r["updated"]))
            buttons.append([{"text": f"{mark}{label} · {r['c']} 条 · {when}",
                             "callback_data": f"resume:{r['id']}"}])
        buttons.append([{"text": "⬅️ 主菜单", "callback_data": "menu:main"}])
        await tg_send(f"💬 {pretty_group(group)} 组会话线", reply_markup={"inline_keyboard": buttons})
    elif is_cmd(text, "/resume"):
        parts = text.split()
        group = FARMS[current_farm()]["group"]
        if len(parts) > 1 and DB.execute("SELECT 1 FROM sessions WHERE id=? AND grp=?", (parts[1], group)).fetchone():
            state_set(f"session:{group}", parts[1])
            await tg_send(f"✅ 已切回会话线")
        else:
            await tg_send("会话线不存在。用 /sessions 查看。")
    elif is_cmd(text, "/reports"):
        rows = DB.execute("SELECT * FROM reports WHERE read=0 ORDER BY ts DESC LIMIT 30").fetchall()
        if not rows:
            await tg_send("📭 没有未读汇报。")
        else:
            lines = []
            for r in rows:
                lines.append(f"[{display_name(r['farm'])} · {r['task']}] {LEVEL_ICON.get(r['level'],'')} {r['body']}（{time.strftime('%m-%d %H:%M', time.localtime(r['ts']))}）")
            DB.execute("UPDATE reports SET read=1 WHERE read=0")
            DB.commit()
            await tg_send("\n".join(lines))
    elif is_cmd(text, "/queue"):
        rows = DB.execute("SELECT * FROM queue WHERE status='pending' ORDER BY ts").fetchall()
        if not rows:
            await tg_send("📭 离线队列是空的。")
        else:
            lines = ["📭 离线队列"]
            for r in rows:
                lines.append(f"[{display_name(r['farm'])}] {json.loads(r['payload']).get('text','')[:60]}")
            await tg_send("\n".join(lines))
        if text.strip().endswith("clear"):
            DB.execute("UPDATE queue SET status='cancelled' WHERE status='pending'")
            DB.commit()
            await tg_send("✅ 离线队列已清空。")
    elif is_cmd(text, "/cancel", "/stop"):
        if ROOM_TASK and not ROOM_TASK.done():
            ROOM_TASK.cancel()
        parts = text.split()
        fid = resolve_in_group(parts[1], parts[2]) if len(parts) >= 3 else current_farm()
        f = farms.get(fid) if fid else None
        if f:
            await send(f.ws, "control", {"action": "cancel"})
            await tg_send(f"🛑 已请求取消 {display_name(fid)} 当前任务。")
        else:
            await tg_send("这台不在线，没有可取消的任务。")
    elif is_cmd(text, "/rename"):
        parts = text.split()
        if len(parts) >= 4:
            fid = resolve_in_group(parts[1], parts[2])
            if fid:
                FARMS[fid]["name"] = parts[3]
                FARMS[fid].setdefault("enrolled", True)
                save_farms()
                await tg_send(f"✅ 已改名：{display_name(fid)}")
            else:
                await tg_send("没找到这台。用法：/rename [组名] [代号] 新名字")
        else:
            await tg_send("用法：/rename [组名] [代号] 新名字")
    elif is_cmd(text, "/model"):
        parts = text.split()
        if len(parts) == 1:
            lines = [f"🧠 全局模型：{state_get('model:global') or '各台默认'}"]
            for fid in FARMS:
                m = state_get(f"model:{fid}")
                if m:
                    lines.append(f"{display_name(fid)}：{m}")
            lines.append("用法：/model <模型名> 全部统一；/model [组名] [代号] <模型名> 单台；/model default 恢复各台默认")
            await tg_send("\n".join(lines))
        elif parts[1] == "default" and len(parts) == 2:
            state_set("model:global", "")
            for fid in FARMS:
                state_set(f"model:{fid}", "")
            await tg_send("✅ 已恢复各台默认模型。")
        elif len(parts) >= 3:
            fid = resolve_in_group(parts[1], parts[2]) if len(parts) >= 4 else resolve_farm(parts[1])
            model = parts[3] if len(parts) >= 4 else parts[2]
            if fid:
                state_set(f"model:{fid}", "" if model == "default" else model)
                await tg_send(f"✅ {display_name(fid)} 模型：{model}")
            else:
                await tg_send("没找到这台。用法：/model [组名] [代号] <模型名>")
        else:
            state_set("model:global", parts[1])
            # "统一全部" must also clear per-farm overrides, otherwise a farm
            # with an earlier single-farm setting silently keeps its old model.
            for fid in FARMS:
                state_set(f"model:{fid}", "")
            await tg_send(f"✅ 全部模型已统一为 {parts[1]}")
    elif is_cmd(text, "/room"):
        parts = text.split()
        farm_ids, i = [], 1
        while i < len(parts):
            fid = resolve_farm(parts[i])
            if not fid and i + 1 < len(parts):
                fid = resolve_in_group(parts[i], parts[i + 1])
                if fid:
                    i += 1
            if not fid:
                break
            if fid not in farm_ids:
                farm_ids.append(fid)
            i += 1
        topic = " ".join(parts[i:]).strip()
        if len(farm_ids) < 2 or not topic:
            await tg_send("用法：/room [组名] [代号] [组名] [代号] 话题（至少两台）")
        else:
            asyncio.create_task(run_room_safe(farm_ids, topic))
    elif is_cmd(text, "/remap"):
        parts = text.split()
        a = resolve_farm(parts[1]) if len(parts) > 2 else None
        b = resolve_farm(parts[2]) if len(parts) > 2 else None
        if not a or not b:
            await tg_send("用法：/remap [组名]-[代号] [组名]-[代号]")
        else:
            for ident, fid in list(IDENTITIES.items()):
                if fid == a:
                    IDENTITIES[ident] = b
                elif fid == b:
                    IDENTITIES[ident] = a
            FARMS[a], FARMS[b] = FARMS.get(b, {"group": a.split("-")[0]}), FARMS.get(a, {"group": b.split("-")[0]})
            save_identities(); save_farms()
            await tg_send(f"✅ 已交换编号：{display_name(a)} ⇄ {display_name(b)}")
    elif is_cmd(text, "/group"):
        parts = text.split()
        if len(parts) == 1:
            lines = ["👥 组管理", ""]
            for g in GROUPS:
                members = [display_name(f) for f, c in FARMS.items() if c["group"] == g]
                lines.append(f"【{pretty_group(g)} 组】{'、'.join(sorted(members)) if members else '（暂无成员）'}")
            lines += ["", "/group add [组名] — 添加组", "/group del [组名] — 删除空组"]
            await tg_send("\n".join(lines))
        elif len(parts) == 3 and parts[1].lower() == "add":
            g = parts[2].lower()
            if g in GROUPS:
                await tg_send(f"{pretty_group(g)} 组已存在。")
            else:
                GROUPS.append(g); save_groups()
                await tg_send(f"✅ 已添加 {pretty_group(g)} 组。")
        elif len(parts) == 4 and parts[1].lower() == "rename":
            old, new = parts[2].lower(), parts[3].lower()
            if old not in GROUPS:
                await tg_send(f"没有 {pretty_group(old)} 组。")
            elif new in GROUPS:
                await tg_send(f"{pretty_group(new)} 组已存在。")
            else:
                GROUPS[GROUPS.index(old)] = new; save_groups()
                for cfg in FARMS.values():
                    if cfg["group"] == old:
                        cfg["group"] = new
                save_farms()
                await tg_send(f"✅ 组名已改：{pretty_group(old)} → {pretty_group(new)}")
        elif len(parts) == 3 and parts[1].lower() in ("del", "remove"):
            g = parts[2].lower()
            if any(c["group"] == g for c in FARMS.values()):
                await tg_send(f"{pretty_group(g)} 组还有成员，不能删除。")
            elif g in GROUPS:
                GROUPS.remove(g); save_groups()
                await tg_send(f"✅ 已删除 {pretty_group(g)} 组。")
            else:
                await tg_send(f"没有 {pretty_group(g)} 组。")
        else:
            await tg_send("用法：/group 查看 · /group add [组名] 添加 · /group del [组名] 删除空组")
    elif is_cmd(text, "/broadcast"):
        body = text[len("/broadcast"):].strip()
        if not body:
            await tg_send("用法：/broadcast 内容")
            return
        offline = []
        for fid in sorted(FARMS):
            if fid in farms:
                reply, _, _ = await dispatch_chat(fid, body)
                await tg_send(reply)
            else:
                await dispatch_chat(fid, body)  # queue for wake-up delivery
                offline.append(display_name(fid))
        if offline:
            await tg_send(f"📭 离线已入队：{'、'.join(offline)}")
    elif is_cmd(text, "/menu", "/start"):
        await send_main_menu()
    elif is_cmd(text, "/help"):
        await tg_send(
            "🤖 Hermes 路由\n\n"
            "直接发消息，就跟当前机器聊（文字、图片、语音都行）。\n"
            "回复某条消息，自动转给来源机器。\n\n"
            "【常用】\n"
            "/menu — 主菜单，点按钮操作\n"
            "/[组名] — 切换机器 · @[组名]-[代号] 内容 — 临时指定一台\n"
            "/direct [组名] [代号] — 直连一台机器，发 /router 切回\n"
            "/memory — 中央记忆 · /ok — 当前状态\n\n"
            "其余都在菜单里：机器、组、模型、会话、群发、会话室、汇报。")
    elif text.startswith("/"):
        await tg_send("未知命令，发 /help 看说明。")
    else:
        fid = current_farm()
        # inline addressing: "@muse-A 内容" / "muse-A: 内容" / "@muse A 内容", no current switch
        parts = text.split(" ", 2)
        resolved = resolve_farm(parts[0]) if len(parts) >= 2 else None
        if resolved and parts[1].strip():
            fid, text = resolved, text.split(" ", 1)[1].strip()
        elif len(parts) == 3:
            resolved = resolve_farm(f"{parts[0].lstrip('@')}-{parts[1].rstrip(':：')}")
            if resolved and parts[2].strip():
                fid, text = resolved, parts[2].strip()
        if text.startswith("@") and not resolved and not images and not voice:
            await tg_send(f"没找到：{parts[0]}。发 /list 看全部。")
            return
        target = farms.get(fid)
        if target and farm_busy(target) and text and not images and not voice and not files:
            import re as _re
            if len(text) <= 20 and _re.search(r"卡死|卡住|卡了吗|好了吗|好没|什么状态|干嘛呢|在干嘛|进度|还活着|在吗|怎么样了", text):
                await tg_send(farm_status_text(fid), reply_to=user_msg_id)
                return
            bid = uuid.uuid4().hex[:8]
            BUSY_PENDING[bid] = {"fid": fid, "text": text, "user_msg_id": user_msg_id}
            await tg_send(
                farm_status_text(fid) + "\n这条消息怎么处理？",
                reply_to=user_msg_id,
                reply_markup=kb([
                    [{"text": "📥 排队等它做完", "callback_data": f"busyq:{bid}"}],
                    [{"text": "💬 插话给当前任务", "callback_data": f"busys:{bid}"}],
                    [{"text": "🛑 取消当前任务，改做这个", "callback_data": f"busyc:{bid}"}],
                    [{"text": "↩️ 撤销这条，发错了", "callback_data": f"busyd:{bid}"}],
                ]))
            return
        stop = asyncio.Event()
        task = asyncio.create_task(tg_typing_loop(stop))
        started = time.time()
        async def _progress():
            await asyncio.sleep(60)
            while not stop.is_set():
                await tg_send(f"[{display_name(fid)}] 还在处理，已 {int((time.time()-started)//60)} 分钟…",
                              reply_to=user_msg_id)
                await asyncio.sleep(300)
        progress_task = asyncio.create_task(_progress())
        async def _queued(n):
            await tg_send(f"[{display_name(fid)}] 忙碌中，已排队（前面 {n} 条）",
                          reply_to=user_msg_id)
        try:
            reply, sid, _ = await dispatch_chat(fid, text, images=images, voice=voice, on_queued=_queued, files=files)
        finally:
            stop.set(); task.cancel(); progress_task.cancel()
        msg_id = await tg_send(reply, reply_to=user_msg_id)
        if msg_id:
            DB.execute("INSERT OR REPLACE INTO tg_map VALUES(?,?,?)", (msg_id, fid, sid))
            DB.commit()


async def tg_poll_loop():
    if not TG_TOKEN:
        print("TG_BOT_TOKEN not set, telegram disabled", flush=True)
        await asyncio.Event().wait()
        return
    offset = int(state_get("tg_offset", 0))
    global TG_POLL_IDLE
    TG_POLL_IDLE = asyncio.Event()
    TG_POLL_IDLE.set()
    while True:
        if DIRECT["farm"]:
            farm = farms.get(DIRECT["farm"])
            if DIRECT.get("permanent"):
                # Permanent direct: TG polling stays with the farm, but the
                # router keeps running (WSS, updates, memory, status).
                # /router on the farm returns via direct_returned control.
                await asyncio.sleep(2)
                continue
            elif time.time() >= DIRECT["until"]:
                await end_direct("租约到期")
            elif not farm or time.time() - farm.last_seen > 90:
                await end_direct("目标掉线")
            else:
                await asyncio.sleep(2)
                continue
        try:
            TG_POLL_IDLE.clear()
            try:
                resp = await asyncio.to_thread(
                    tg_call, "getUpdates", {"offset": offset, "timeout": 10,
                                            "allowed_updates": ["message", "callback_query"]})
            finally:
                TG_POLL_IDLE.set()
            for upd in resp.get("result", []):
                offset = upd["update_id"] + 1
                state_set("tg_offset", offset)
                cb = upd.get("callback_query")
                if cb:
                    if OWNER_TG_ID and (cb.get("from") or {}).get("id") == OWNER_TG_ID:
                        data = cb.get("data", "")
                        if data.startswith("appr:"):
                            _, aid, choice = data.split(":", 2)
                            info = approvals.pop(aid, None)
                            if info and info["farm"] in farms:
                                await send(farms[info["farm"]].ws, "control",
                                           {"action": "approval_decision",
                                            "run_id": info["run_id"], "choice": choice})
                                await tg_send(f"[{display_name(info['farm'])}] 审批已{'批准' if choice != 'deny' else '拒绝'}")
                            else:
                                await tg_send("这个审批已过期。")
                        elif data.startswith("enroll:"):
                            _, eid, choice = data.split(":", 2)
                            info = ENROLL_PENDING.get(eid)
                            if not info:
                                await tg_send("这个加入申请已过期。")
                            elif choice == "deny":
                                info["fut"].set_result({"ok": False, "error": "denied by owner"})
                                await tg_send("已拒绝该机器加入。")
                            else:
                                fid = next_farm_id(choice)
                                if not fid:
                                    info["fut"].set_result({"ok": False, "error": "group full"})
                                else:
                                    pl = info["payload"]
                                    FARMS[fid] = {"group": choice, "name": pl.get("name", ""),
                                                  "enrolled": True, "hostname": pl.get("hostname", ""),
                                                  "key_sha256": hashlib.sha256(pl.get("key", "").encode()).hexdigest()}
                                    save_farms()
                                    info["fut"].set_result({"ok": True, "farm_id": fid, "group": choice})
                                    await tg_send(f"✅ 已批准加入：{display_name(fid)}")
                        elif data.startswith("menu:"):
                            action = data[5:]
                            if action == "main":
                                await send_main_menu()
                            elif action == "farm_list":
                                await send_farm_list()
                            elif action.startswith("farm:"):
                                await send_farm_detail(action[5:])
                            elif action == "groups":
                                await send_group_menu()
                            elif action.startswith("group:"):
                                await send_group_detail(action[6:])
                            elif action == "group_add":
                                PENDING_INPUT["kind"] = "group_add"
                                await tg_send("➕ 新组名发给我。")
                            elif action.startswith("group_rename:"):
                                PENDING_INPUT["kind"] = "group_rename"
                                PENDING_INPUT["group"] = action[13:]
                                await tg_send("✏️ 新组名发给我。")
                            elif action.startswith("group_del:"):
                                g = action[10:]
                                n = sum(1 for c in FARMS.values() if c["group"] == g)
                                if n:
                                    await tg_send(f"{pretty_group(g)} 组还有 {n} 台成员，先把成员移走或删除成员，再删组。",
                                        reply_markup=kb([[{"text": "⬅️ 返回", "callback_data": f"menu:group:{g}"}]]))
                                elif g in GROUPS:
                                    GROUPS.remove(g); save_groups()
                                    await tg_send(f"✅ 已删除 {pretty_group(g)} 组。")
                                    await send_group_menu()
                            elif action.startswith("farm_model:"):
                                fid = action[11:]
                                PENDING_INPUT["kind"] = "farm_model"
                                PENDING_INPUT["fid"] = fid
                                cur = state_get(f"model:{fid}") or state_get("model:global") or "各台默认"
                                await tg_send(f"🧠 {display_name(fid)} 当前模型：{cur}\n新模型名发给我（发 default 恢复默认）。")
                            elif action.startswith("rename:"):
                                PENDING_INPUT["kind"] = "rename"
                                PENDING_INPUT["fid"] = action[7:]
                                await tg_send("✏️ 新昵称发给我。")
                            elif action.startswith("remap:"):
                                fid = action[6:]
                                rows = [[{"text": f"⇄ {display_name(o)}", "callback_data": f"menu:remap2:{fid}:{o}"}]
                                        for o in sorted(FARMS) if o != fid]
                                rows.append([{"text": "⬅️ 返回", "callback_data": f"menu:farm:{fid}"}])
                                await tg_send(f"🔀 {display_name(fid)} 与哪台交换编号？", reply_markup=kb(rows))
                            elif action.startswith("remap2:"):
                                _, a, b = action.split(":", 2)
                                for ident, fid2 in list(IDENTITIES.items()):
                                    if fid2 == a: IDENTITIES[ident] = b
                                    elif fid2 == b: IDENTITIES[ident] = a
                                FARMS[a], FARMS[b] = FARMS[b], FARMS[a]
                                save_identities(); save_farms()
                                await tg_send(f"✅ 已交换：{display_name(a)} ⇄ {display_name(b)}")
                                await send_farm_list()
                            elif action.startswith("move:"):
                                fid = action[5:]
                                others = [g for g in GROUPS if g != FARMS[fid]["group"]]
                                if not others:
                                    await tg_send("没有别的组。先在组列表里添加组。",
                                        reply_markup=kb([[{"text": "⬅️ 返回", "callback_data": f"menu:farm:{fid}"}]]))
                                else:
                                    rows = [[{"text": f"📦 移到 {pretty_group(g)} 组",
                                              "callback_data": f"menu:move2:{fid}:{g}"}] for g in others]
                                    rows.append([{"text": "⬅️ 返回", "callback_data": f"menu:farm:{fid}"}])
                                    await tg_send(f"📦 {display_name(fid)} 移到哪个组？", reply_markup=kb(rows))
                            elif action.startswith("move2:"):
                                _, fid, g = action.split(":", 2)
                                FARMS[fid]["group"] = g
                                save_farms()
                                await tg_send(f"✅ 已移动：{display_name(fid)}")
                                await send_farm_detail(fid)
                            elif action.startswith("del:"):
                                fid = action[4:]
                                await tg_send(f"确认删除 {display_name(fid)}？",
                                    reply_markup=kb([[{"text": "🗑 确认删除", "callback_data": f"menu:del2:{fid}"},
                                                      {"text": "取消", "callback_data": f"menu:farm:{fid}"}]]))
                            elif action.startswith("del2:"):
                                fid = action[5:]
                                FARMS.pop(fid, None)
                                for ident, fid2 in list(IDENTITIES.items()):
                                    if fid2 == fid: del IDENTITIES[ident]
                                save_identities(); save_farms()
                                await tg_send(f"✅ 已删除成员 {fid}。")
                                await send_farm_list()
                            elif action == "broadcast":
                                PENDING_INPUT["kind"] = "broadcast"
                                await tg_send("📣 群发内容发给我。")
                            elif action == "room":
                                PENDING_INPUT["members"] = []
                                rows = [[{"text": f"{display_name(f)}（{'在线' if f in farms else '离线'}）",
                                          "callback_data": f"menu:room_pick:{f}"}] for f in sorted(FARMS)]
                                rows.append([{"text": "⬅️ 主菜单", "callback_data": "menu:main"}])
                                await tg_send("🏠 会话室 · 选成员（至少两台）", reply_markup=kb(rows))
                            elif action.startswith("room_pick:"):
                                fid = action[10:]
                                members = PENDING_INPUT.setdefault("members", [])
                                if fid in members:
                                    members.remove(fid)
                                else:
                                    members.append(fid)
                                rows = []
                                for f in sorted(FARMS):
                                    mark = "✅ " if f in members else ""
                                    rows.append([{"text": f"{mark}{display_name(f)}（{'在线' if f in farms else '离线'}）",
                                                  "callback_data": f"menu:room_pick:{f}"}])
                                if len(members) >= 2:
                                    rows.append([{"text": "▶️ 开始（发话题）", "callback_data": "menu:room_start"}])
                                rows.append([{"text": "⬅️ 主菜单", "callback_data": "menu:main"}])
                                await tg_send(f"🏠 会话室 · 已选 {len(members)} 台", reply_markup=kb(rows))
                            elif action == "room_start":
                                PENDING_INPUT["kind"] = "room_topic"
                                await tg_send("🏠 话题发给我。")
                            elif action == "model":
                                await tg_send(f"🧠 全局模型：{state_get('model:global') or '各台默认'}",
                                    reply_markup=kb([
                                        [{"text": "✏️ 统一设置模型", "callback_data": "menu:model_set"}],
                                        [{"text": "↩️ 恢复各台默认", "callback_data": "menu:model_default"}],
                                        [{"text": "⬅️ 主菜单", "callback_data": "menu:main"}]]))
                            elif action == "model_set":
                                PENDING_INPUT["kind"] = "model_set"
                                await tg_send("🧠 模型名发给我。")
                            elif action == "model_default":
                                await handle_tg_text("/model default")
                            elif action == "session":
                                await tg_send(f"💬 会话 · 当前对象 {display_name(current_farm())}",
                                    reply_markup=kb([
                                        [{"text": "🆕 开新会话线", "callback_data": "menu:session_new"},
                                         {"text": "🗑 丢弃当前会话", "callback_data": "menu:session_discard"}],
                                        [{"text": "📜 会话线列表", "callback_data": "menu:session_list"},
                                         {"text": "✏️ 给会话命名", "callback_data": "menu:session_title"}],
                                        [{"text": "🔁 重发上一条", "callback_data": "menu:session_retry"},
                                         {"text": "↩️ 撤销最后一轮", "callback_data": "menu:session_undo"}],
                                        [{"text": "🛑 取消当前任务", "callback_data": "menu:session_cancel"},
                                         {"text": "🟢 当前状态", "callback_data": "menu:session_ok"}],
                                        [{"text": "📭 离线队列", "callback_data": "menu:session_queue"},
                                         {"text": "🧹 清空离线队列", "callback_data": "menu:session_queue_clear"}],
                                        [{"text": "⬅️ 主菜单", "callback_data": "menu:main"}]]))
                            elif action == "session_new":
                                await handle_tg_text("/new")
                            elif action == "session_list":
                                await handle_tg_text("/sessions")
                            elif action == "session_cancel":
                                await handle_tg_text("/cancel")
                            elif action == "session_queue":
                                await handle_tg_text("/queue")
                            elif action == "session_discard":
                                await handle_tg_text("/discard")
                            elif action == "session_retry":
                                await handle_tg_text("/retry")
                            elif action == "session_undo":
                                await handle_tg_text("/undo")
                            elif action == "session_ok":
                                await handle_tg_text("/ok")
                            elif action == "session_queue_clear":
                                await handle_tg_text("/queue clear")
                            elif action == "session_title":
                                PENDING_INPUT["kind"] = "session_title"
                                await tg_send("✏️ 会话名字发给我。")
                            elif action == "memory":
                                await handle_tg_text("/memory")
                            elif action.startswith("memory:"):
                                await handle_tg_text(f"/memory {action[7:]}")
                            elif action == "reports":
                                await handle_tg_text("/reports")
                            elif action == "help":
                                await handle_tg_text("/help")
                        elif data.startswith("resume:"):
                            sid = data[7:]
                            row = DB.execute("SELECT grp FROM sessions WHERE id=?", (sid,)).fetchone()
                            if row:
                                state_set(f"session:{row['grp']}", sid)
                                await tg_send(f"✅ 已切回 {pretty_group(row['grp'])} 组会话线")
                        elif data.startswith("memory_edit:"):
                            _, g, fname = data.split(":", 2)
                            PENDING_INPUT["kind"] = "memory_edit"
                            PENDING_INPUT["group"] = g
                            PENDING_INPUT["file"] = fname
                            snap = mem_snapshot(g)
                            label = "记忆" if fname == "MEMORY.md" else "用户档案"
                            await tg_send(f"✏️ 把 {pretty_group(g)} 组{label}的新全文发给我（整段替换，发「清空」则清空）。当前内容：\n\n{snap['files'].get(fname) or '（空）'}")
                        elif data.startswith(("busyq:", "busys:", "busyc:", "busyd:")):
                            kind, bid = data.split(":", 1)
                            item = BUSY_PENDING.pop(bid, None)
                            if not item:
                                await tg_send("这条已处理或已过期。")
                            elif kind == "busyd":
                                await tg_send("↩️ 已撤销这条消息，不会发送。")
                            elif kind == "busyq":
                                async def _queued_dispatch(item=item):
                                    reply, sid, _ = await dispatch_chat(item["fid"], item["text"])
                                    msg_id = await tg_send(reply, reply_to=item["user_msg_id"])
                                    if msg_id:
                                        DB.execute("INSERT OR REPLACE INTO tg_map VALUES(?,?,?)", (msg_id, item["fid"], sid))
                                        DB.commit()
                                asyncio.create_task(_queued_dispatch())
                                await tg_send(f"📥 已排队，{display_name(item['fid'])} 做完当前任务就处理。")
                            elif kind == "busys":
                                f = farms.get(item["fid"])
                                if f and farm_busy(f):
                                    await send(f.ws, "control", {"action": "steer", "text": item["text"]})
                                else:
                                    await tg_send("它已经忙完了，这条请重发。")
                            else:
                                f = farms.get(item["fid"])
                                if f:
                                    await send(f.ws, "control", {"action": "cancel"})
                                async def _replace_dispatch(item=item):
                                    reply, sid, _ = await dispatch_chat(item["fid"], item["text"])
                                    msg_id = await tg_send(reply, reply_to=item["user_msg_id"])
                                    if msg_id:
                                        DB.execute("INSERT OR REPLACE INTO tg_map VALUES(?,?,?)", (msg_id, item["fid"], sid))
                                        DB.commit()
                                asyncio.create_task(_replace_dispatch())
                                await tg_send(f"🛑 已取消 {display_name(item['fid'])} 当前任务，改做这条。")
                        elif data.startswith("direct:") and data[7:] in FARMS:
                            asyncio.create_task(start_direct(data[7:]))
                        elif data.startswith("use:") and data[4:] in FARMS:
                            fid = data[4:]
                            state_set("current_farm", fid)
                            f = farms.get(fid)
                            if f:
                                try:
                                    await send(f.ws, "control", {"action": "sync_memory"})
                                except Exception:
                                    pass
                            await tg_send(f"✅ 已切换到 {display_name(fid)}{'（在线）' if f else '（离线，消息将入队）'}")
                    try:
                        await asyncio.to_thread(tg_call, "answerCallbackQuery",
                                                {"callback_query_id": cb["id"]})
                    except Exception:
                        pass
                    continue
                msg = upd.get("message") or {}
                sender = (msg.get("from") or {}).get("id")
                if OWNER_TG_ID and sender != OWNER_TG_ID:
                    print(f"ignored message from non-owner {sender}", flush=True)
                    continue
                if not OWNER_TG_ID:
                    print(f"owner_tg_id not configured; sender={sender} ignored", flush=True)
                    continue
                if (msg.get("chat") or {}).get("type") != "private":
                    continue  # only private chat; group messages ignored
                text = msg.get("text", "") or msg.get("caption", "")
                reply_to = (msg.get("reply_to_message") or {}).get("message_id")
                reply_to_text = (msg.get("reply_to_message") or {}).get("text", "")
                user_msg_id = msg.get("message_id")
                images, voice, files = None, None, None
                try:
                    if msg.get("photo"):
                        data, mime = await tg_download(msg["photo"][-1]["file_id"])
                        images = [{"data": data, "mime": mime}]
                    elif msg.get("voice") or msg.get("audio"):
                        f = msg.get("voice") or msg.get("audio")
                        data, mime = await tg_download(f["file_id"])
                        voice = {"data": data, "mime": mime}
                    elif msg.get("document") and (msg["document"].get("mime_type") or "").startswith("image/"):
                        data, mime = await tg_download(msg["document"]["file_id"])
                        images = [{"data": data, "mime": mime}]
                    elif msg.get("document") or msg.get("video") or msg.get("animation"):
                        doc = msg.get("document") or msg.get("video") or msg.get("animation")
                        data, mime = await tg_download(doc["file_id"])
                        files = [{"data": data, "mime": doc.get("mime_type") or mime,
                                  "name": doc.get("file_name") or "attachment"}]
                    elif msg.get("sticker"):
                        data, mime = await tg_download(msg["sticker"]["file_id"])
                        images = [{"data": data, "mime": mime}]
                except Exception as e:
                    await tg_send(f"附件下载失败：{e}")
                    continue
                if text or images or voice or files:
                    asyncio.create_task(handle_tg_text(text, reply_to, user_msg_id, images, voice, files, reply_to_text))
        except Exception as e:
            print(f"tg poll error: {e}", flush=True)
            await asyncio.sleep(5)


def ensure_cert():
    cert, key = DATA / "cert.pem", DATA / "key.pem"
    if cert.exists() and key.exists():
        return cert, key
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID
    import datetime
    k = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "hermes-router")])
    cert_obj = (
        x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(k.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(datetime.datetime.now(datetime.timezone.utc))
        .not_valid_after(datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=3650))
        .sign(k, hashes.SHA256())
    )
    key.write_bytes(k.private_bytes(serialization.Encoding.PEM,
                                     serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    key.chmod(0o600)
    cert.write_bytes(cert_obj.public_bytes(serialization.Encoding.PEM))
    return cert, key


def cert_fingerprint():
    cert, _ = ensure_cert()
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes
    obj = x509.load_pem_x509_certificate(cert.read_bytes())
    return obj.fingerprint(hashes.SHA256()).hex()


async def report_loop():
    """ok-summary on schedule + expected-report late detection.
    config: report_summary_times ["21:00"], report_expectations
    [{farm, task, interval_hours}] — warn once per missed window."""
    last_summary_day = None
    late_warned = {}
    while True:
        await asyncio.sleep(60)
        try:
            now = time.localtime()
            today = time.strftime("%Y-%m-%d", now)
            for hhmm in CONFIG.get("report_summary_times", ["21:00"]):
                if time.strftime("%H:%M", now) == hhmm and last_summary_day != (today, hhmm):
                    last_summary_day = (today, hhmm)
                    rows = DB.execute("SELECT * FROM reports WHERE read=0 ORDER BY ts").fetchall()
                    if rows:
                        lines = [f"📋 汇报汇总（{len(rows)} 条未读）："]
                        for r in rows:
                            lines.append(f"[{display_name(r['farm'])} · {r['task']}] "
                                         f"{LEVEL_ICON.get(r['level'],'')} {r['body']}")
                        DB.execute("UPDATE reports SET read=1 WHERE read=0")
                        DB.commit()
                        await tg_send("\n".join(lines))
            for exp in CONFIG.get("report_expectations", []):
                farm_id, task = exp["farm"], exp["task"]
                interval = float(exp.get("interval_hours", 24)) * 3600
                row = DB.execute(
                    "SELECT MAX(ts) m FROM reports WHERE farm=? AND task=?",
                    (farm_id, task)).fetchone()
                last = row["m"] or 0
                if time.time() - last > interval:
                    window = int((time.time() - last) // interval)
                    key = (farm_id, task)
                    if late_warned.get(key) != window:
                        late_warned[key] = window
                        ago = f"{int((time.time()-last)/3600)} 小时前" if last else "从未"
                        await tg_send(f"[{display_name(farm_id)} · {task}] ⚠️ 汇报迟到："
                                      f"预期每 {exp.get('interval_hours',24)} 小时一次，上次 {ago}。")
        except Exception as e:
            print(f"report_loop error: {e}", flush=True)


# ---------- local admin (localhost only, for ops/testing before TG is wired) ----------
async def admin_handler(reader, writer):
    try:
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10)
        lines = head.decode(errors="ignore").split("\r\n")
        method, path = lines[0].split(" ")[:2]
        headers = {}
        for line in lines[1:]:
            if ": " in line:
                k, v = line.split(": ", 1)
                headers[k.lower()] = v
        length = int(headers.get("content-length", 0))
        body = await reader.readexactly(length) if length else b""
        if headers.get("authorization") != "Bearer " + ENV.get("ADMIN_TOKEN", "\0"):
            raise PermissionError("bad admin token")
        if method == "GET" and path == "/status":
            result = {"farms": {fid: {"group": cfg["group"], "online": fid in farms,
                                       "busy": farm_busy(farms.get(fid)) if fid in farms else None,
                                       "dispatch_active": getattr(farms[fid], "dispatch_active", 0) if fid in farms else None,
                                       "waiting": farm_waiting.get(fid, 0),
                                       "version": getattr(farms[fid], "version", None) if fid in farms else None}
                                for fid, cfg in FARMS.items()},
                      "current": current_farm(), "telegram": bool(TG_TOKEN),
                      "direct": {"farm": DIRECT["farm"], "until": DIRECT["until"],
                                 "permanent": bool(DIRECT.get("permanent"))}}
        elif method == "POST" and path == "/dispatch":
            p = json.loads(body or b"{}")
            reply, sid, queued = await dispatch_chat(p["farm"], p["text"], images=p.get("images"), voice=p.get("voice"))
            result = {"reply": reply, "session_id": sid, "queued": queued}
        elif method == "POST" and path == "/seed":
            p = json.loads(body or b"{}")
            fid = p["farm"]
            state_set("seed_from", fid)
            farm = farms.get(fid)
            if farm:
                await send(farm.ws, "control", {"action": "sync_memory", "base_version": mem_snapshot(farm.group)["version"]})
            result = {"ok": True, "seed_from": fid, "online": bool(farm)}
        elif method == "POST" and path == "/direct":
            p = json.loads(body or b"{}")
            ok = await start_direct(p["farm"], int(p.get("lease_mins", 30)),
                                    bool(p.get("permanent")))
            result = {"ok": ok, "direct": {"farm": DIRECT["farm"],
                                           "permanent": bool(DIRECT.get("permanent"))}}
        elif method == "POST" and path == "/tg":
            p = json.loads(body or b"{}")
            await handle_tg_text(p["text"])
            result = {"ok": True}
        else:
            raise ValueError("unknown admin route")
        payload = json.dumps(result, ensure_ascii=False).encode()
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "
                     + str(len(payload)).encode() + b"\r\n\r\n" + payload)
    except Exception as e:
        payload = json.dumps({"error": str(e)}).encode()
        writer.write(b"HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: "
                     + str(len(payload)).encode() + b"\r\n\r\n" + payload)
    finally:
        writer.close()


async def main():
    direct_load()
    cert, key = ensure_cert()
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(cert, key)
    print(f"hermes-router WSS listening on 0.0.0.0:{PORT}", flush=True)
    print(f"cert sha256 fingerprint: {cert_fingerprint()}", flush=True)
    print(f"farms: {FARMS}, telegram: {'on' if TG_TOKEN else 'off'}", flush=True)
    async with websockets.serve(handler, "0.0.0.0", PORT, ssl=ctx, max_size=8 * 1024 * 1024):
        asyncio.create_task(report_loop())
        if ENV.get("ADMIN_TOKEN"):
            await asyncio.start_server(admin_handler, "127.0.0.1", int(CONFIG.get("admin_port", 26512)))
            print(f"admin API on 127.0.0.1:{CONFIG.get('admin_port', 26512)}", flush=True)
        asyncio.create_task(tg_set_commands())
        await tg_poll_loop()


if __name__ == "__main__":
    asyncio.run(main())
