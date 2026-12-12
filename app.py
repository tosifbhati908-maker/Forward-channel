#!/usr/bin/env python3
"""
PulseStream Studio v5 — Forced Forward/Copy Bypass + Netflix Priority + Recent Top + Auto-Leave
- Always attempts direct forward first (even on restricted channels) and automatically falls back to
  MTProto `download_media` + `send_file` re-upload when `noforwards` / `CHAT_FORWARDS_RESTRICTED` blocks forwarding.
- Prioritizes posts matching "netflix" (text/caption/filename) first.
- Lists recently joined channels right at the top.
- Supports pre-saved destination channels + 60s window auto-leave.
"""

import asyncio
import os
import re
import shutil
import sqlite3
import threading
import time
from datetime import datetime
from pathlib import Path
from flask import Flask, jsonify, render_template_string, request

from telethon import TelegramClient, errors
from telethon.tl.functions.channels import GetParticipantRequest, LeaveChannelRequest
from telethon.tl.functions.messages import CheckChatInviteRequest, ForwardMessagesRequest, ImportChatInviteRequest
from telethon.tl.types import (
    Channel,
    ChannelParticipantAdmin,
    ChannelParticipantCreator,
    Chat,
    ChatInviteAlready,
    DocumentAttributeFilename,
)

# ── Configuration ─────────────────────────────────────────────────────────────
API_ID = int(os.environ.get("TG_API_ID", "2040"))
API_HASH = os.environ.get("TG_API_HASH", "b18441a1ff607e10a989891a5462e627")
PORT = int(os.environ.get("PORT", "8080"))

DATA_DIR = Path(os.environ.get("DATA_DIR", "./data")).resolve()
TMP_DL_DIR = DATA_DIR / "tmp_media"
DATA_DIR.mkdir(parents=True, exist_ok=True)
TMP_DL_DIR.mkdir(parents=True, exist_ok=True)

SESSION_PATH = str(DATA_DIR / "cloner_account")
DB_PATH = str(DATA_DIR / "channel_studio_v4.db")

app = Flask(__name__)

# ── Dedicated Background Asyncio Event Loop for Telethon ─────────────────────
tg_loop = asyncio.new_event_loop()


def _run_loop(loop: asyncio.AbstractEventLoop):
    asyncio.set_event_loop(loop)
    loop.run_forever()


threading.Thread(target=_run_loop, args=(tg_loop,), daemon=True).start()


def run_coro(coro, timeout: float = 120.0):
    fut = asyncio.run_coroutine_threadsafe(coro, tg_loop)
    return fut.result(timeout=timeout)


# ── SQLite Database ───────────────────────────────────────────────────────────
def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        """
        CREATE TABLE IF NOT EXISTS saved_targets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            label TEXT,
            target_ref TEXT UNIQUE,
            created_at TEXT
        )
        """
    )
    c.execute(
        """
        CREATE TABLE IF NOT EXISTS captured_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source_chat_id INTEGER,
            source_title TEXT,
            msg_id INTEGER,
            target_ref TEXT,
            is_netflix INTEGER DEFAULT 0,
            has_media INTEGER DEFAULT 0,
            media_kind TEXT DEFAULT 'TEXT',
            file_name TEXT DEFAULT '',
            caption TEXT DEFAULT '',
            stage_status TEXT DEFAULT 'CAPTURED',
            detail TEXT DEFAULT '',
            created_at TEXT
        )
        """
    )
    conn.commit()
    conn.close()


init_db()


def db_save_target(label: str, target_ref: str) -> bool:
    ref = (target_ref or "").strip()
    if not ref:
        return False
    lbl = (label or "").strip() or ref
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    try:
        c.execute(
            """
            INSERT INTO saved_targets (label, target_ref, created_at)
            VALUES (?, ?, ?)
            ON CONFLICT(target_ref) DO UPDATE SET label = excluded.label
            """,
            (lbl, ref, datetime.now().strftime("%I:%M:%S %p")),
        )
        conn.commit()
        return True
    finally:
        conn.close()


def db_list_saved_targets() -> list[dict]:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT id, label, target_ref, created_at FROM saved_targets ORDER BY id DESC")
    rows = [{"id": r[0], "label": r[1], "target_ref": r[2], "created_at": r[3]} for r in c.fetchall()]
    conn.close()
    return rows


def db_delete_saved_target(tid: int):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("DELETE FROM saved_targets WHERE id = ?", (tid,))
    conn.commit()
    conn.close()


def extract_file_name(msg) -> str:
    doc = getattr(msg, "document", None) or getattr(msg, "video", None)
    if doc and getattr(doc, "attributes", None):
        for attr in doc.attributes:
            if isinstance(attr, DocumentAttributeFilename) and getattr(attr, "file_name", None):
                return str(attr.file_name)
    return ""


def has_netflix_keyword(msg) -> bool:
    txt = (msg.text or msg.message or "").lower()
    fname = extract_file_name(msg).lower()
    return ("netflix" in txt) or ("netflix" in fname)


def db_enqueue_messages(source_id: int, source_title: str, target_ref: str, msgs: list) -> int:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    inserted = 0
    now_str = datetime.now().strftime("%I:%M:%S %p")
    for m in msgs:
        mid = int(m.id)
        c.execute(
            "SELECT 1 FROM captured_queue WHERE source_chat_id = ? AND msg_id = ? AND target_ref = ?",
            (source_id, mid, target_ref),
        )
        if c.fetchone():
            continue
        is_nf = 1 if has_netflix_keyword(m) else 0
        has_m = 1 if (m.media is not None and not getattr(m, "web_preview", None)) else 0
        fname = extract_file_name(m)
        cap = m.text or m.message or ""
        if not has_m and not cap.strip():
            continue
        mkind = "VIDEO" if getattr(m, "video", None) else ("PHOTO" if getattr(m, "photo", None) else ("DOC" if has_m else "TEXT"))
        c.execute(
            """
            INSERT INTO captured_queue
            (source_chat_id, source_title, msg_id, target_ref, is_netflix, has_media, media_kind, file_name, caption, stage_status, detail, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'CAPTURED', 'Ready', ?)
            """,
            (source_id, source_title, mid, target_ref, is_nf, has_m, mkind, fname, cap, now_str),
        )
        inserted += 1
    conn.commit()
    conn.close()
    return inserted


def db_get_pending(target_ref: str, source_id: int | None = None) -> list[dict]:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    if source_id is not None:
        c.execute(
            """
            SELECT id, source_chat_id, source_title, msg_id, target_ref, is_netflix, has_media, media_kind, file_name, caption, stage_status
            FROM captured_queue
            WHERE target_ref = ? AND source_chat_id = ? AND stage_status IN ('CAPTURED', 'RETRY')
            ORDER BY is_netflix DESC, id ASC
            """,
            (target_ref, source_id),
        )
    else:
        c.execute(
            """
            SELECT id, source_chat_id, source_title, msg_id, target_ref, is_netflix, has_media, media_kind, file_name, caption, stage_status
            FROM captured_queue
            WHERE target_ref = ? AND stage_status IN ('CAPTURED', 'RETRY')
            ORDER BY is_netflix DESC, id ASC
            """,
            (target_ref,),
        )
    cols = ["id", "source_chat_id", "source_title", "msg_id", "target_ref", "is_netflix", "has_media", "media_kind", "file_name", "caption", "stage_status"]
    rows = [dict(zip(cols, r)) for r in c.fetchall()]
    conn.close()
    return rows


def db_update_item(item_id: int, status: str, detail: str):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("UPDATE captured_queue SET stage_status = ?, detail = ? WHERE id = ?", (status, detail, item_id))
    conn.commit()
    conn.close()


def db_stats() -> dict:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT COUNT(*) FROM captured_queue")
    total_cap = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM captured_queue WHERE is_netflix = 1")
    nf_cnt = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM captured_queue WHERE stage_status = 'DONE'")
    done_cnt = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM captured_queue WHERE stage_status IN ('CAPTURED', 'RETRY')")
    pend_cnt = c.fetchone()[0]
    conn.close()
    return {
        "total_captured": total_cap,
        "netflix_priority_count": nf_cnt,
        "total_done": done_cnt,
        "pending_count": pend_cnt,
    }


# ── Telethon Client & Worker State ────────────────────────────────────────────
client: TelegramClient | None = None
auth_phone_hash: dict[str, str] = {}

worker_lock = threading.Lock()
worker_state = {
    "running": False,
    "stop_requested": False,
    "source_title": "",
    "target_title": "",
    "joined_at": 0.0,
    "leave_deadline": 0.0,
    "progress_current": 0,
    "progress_total": 0,
    "status_text": "Idle",
    "logs": [],
}


def push_log(msg: str):
    ts = datetime.now().strftime("%I:%M:%S %p")
    line = f"[{ts}] {msg}"
    with worker_lock:
        worker_state["logs"].insert(0, line)
        worker_state["logs"] = worker_state["logs"][:220]


async def get_client() -> TelegramClient:
    global client
    if client is None:
        client = TelegramClient(
            SESSION_PATH,
            API_ID,
            API_HASH,
            device_model="Samsung SM-S928B",
            system_version="Android 14",
            app_version="11.4.2",
        )
    if not client.is_connected():
        await client.connect()
    return client


def normalize_entity_ref(raw: str):
    val = (raw or "").strip()
    if val.lstrip("-").isdigit():
        return int(val)
    m = re.match(r"^(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog)/([A-Za-z0-9_]+)$", val)
    if m:
        return "@" + m.group(1)
    if val and not val.startswith("@") and "+" not in val and "joinchat" not in val:
        return "@" + val
    return val


def extract_invite_hash(link: str) -> str | None:
    val = (link or "").strip()
    m = re.search(r"(?:t\.me|telegram\.me|telegram\.dog)/(?:\+|joinchat/)([A-Za-z0-9_-]+)", val)
    if m:
        return m.group(1)
    return None


async def list_recent_joined_channels_async() -> list[dict]:
    tg = await get_client()
    if not await tg.is_user_authorized():
        return []
    me = await tg.get_me()
    dialogs = await tg.get_dialogs(limit=80)
    results = []
    for idx, d in enumerate(dialogs):
        ent = d.entity
        title = (getattr(ent, "title", None) or "").strip()
        if not title:
            continue
        # Broadcast channels only (`broadcast=True` excludes regular GCs and megagroups)
        if isinstance(ent, Channel) and bool(getattr(ent, "broadcast", False)):
            has_admin = getattr(ent, "creator", False) or getattr(ent, "admin_rights", None) is not None
            if not has_admin:
                try:
                    part = await tg(GetParticipantRequest(channel=ent, participant=me.id))
                    has_admin = isinstance(getattr(part, "participant", None), (ChannelParticipantAdmin, ChannelParticipantCreator))
                except Exception:
                    has_admin = False

            uname = getattr(ent, "username", None) or ""
            ref_val = f"@{uname}" if uname else str(int(ent.id))
            results.append(
                {
                    "id": int(ent.id),
                    "ref": ref_val,
                    "title": title,
                    "recent_rank": idx + 1,
                    "is_admin": bool(has_admin),
                    "kind": "Channel",
                }
            )
    return results


async def resolve_target_entity(tg: TelegramClient, target_ref: str):
    inv_hash = extract_invite_hash(target_ref)
    if inv_hash:
        try:
            checked = await tg(CheckChatInviteRequest(hash=inv_hash))
            if isinstance(checked, ChatInviteAlready):
                return checked.chat
        except Exception:
            pass
        updates = await tg(ImportChatInviteRequest(hash=inv_hash))
        if getattr(updates, "chats", None):
            return updates.chats[0]
    return await tg.get_entity(normalize_entity_ref(target_ref))


async def join_source_channel(tg: TelegramClient, source_input: str):
    inv_hash = extract_invite_hash(source_input)
    if inv_hash:
        try:
            checked = await tg(CheckChatInviteRequest(hash=inv_hash))
            if isinstance(checked, ChatInviteAlready):
                return checked.chat
        except Exception:
            pass
        try:
            updates = await tg(ImportChatInviteRequest(hash=inv_hash))
            if getattr(updates, "chats", None):
                return updates.chats[0]
        except errors.UserAlreadyParticipantError:
            checked = await tg(CheckChatInviteRequest(hash=inv_hash))
            if isinstance(checked, ChatInviteAlready):
                return checked.chat
        except errors.InviteRequestSentError:
            raise RuntimeError("Join request sent; admin approval required.")
    return await tg.get_entity(normalize_entity_ref(source_input))


async def leave_source_safely(tg: TelegramClient, entity):
    try:
        if isinstance(entity, Channel):
            await tg(LeaveChannelRequest(channel=entity))
        elif isinstance(entity, Chat):
            await tg.delete_dialog(entity)
        push_log(f"AUTO-LEFT source channel '{getattr(entity, 'title', 'Source')}'.")
    except Exception as e:
        push_log(f"Leave warning: {e}")


async def bypass_transfer_single_post(
    tg: TelegramClient,
    source_entity,
    target_entity,
    item: dict,
    msg_obj,
    source_id: int,
    target_title: str,
    nf_tag: str,
    idx: int,
    total: int,
    deadline: float,
    auto_leave_enabled: bool,
):
    """
    Forced Forward Bypass Pipeline:
    1. Attempts direct ForwardMessagesRequest first.
    2. If Telegram blocks forwarding due to "Restrict Saving Content" (`noforwards` /
       `ChatForwardsRestrictedError`), bypasses the restriction by downloading media
       via MTProto chunks (`download_media`) and re-uploading as a fresh post (`send_file`).
    """
    msg_id = int(item["msg_id"])
    caption = item["caption"] or ""

    # Step 1: Direct forward attempt
    try:
        await tg(
            ForwardMessagesRequest(
                from_peer=source_entity,
                id=[msg_id],
                to_peer=target_entity,
            )
        )
        db_update_item(item["id"], "DONE", "Direct forwarded")
        push_log(f"[{idx}/{total}] {nf_tag}Forwarded #{msg_id} -> '{target_title}'")
        return
    except Exception as fwd_err:
        err_lower = str(fwd_err).lower()
        is_restricted_err = (
            isinstance(fwd_err, errors.ChatForwardsRestrictedError)
            or "forward" in err_lower
            or "restrict" in err_lower
            or "forbidden" in err_lower
        )
        if not is_restricted_err and not item["has_media"]:
            if caption.strip():
                await tg.send_message(target_entity, caption)
                db_update_item(item["id"], "DONE", "Text sent")
                push_log(f"[{idx}/{total}] {nf_tag}Sent text #{msg_id} -> '{target_title}'")
                return
            raise fwd_err

        push_log(f"[{idx}/{total}] {nf_tag}Forward blocked on #{msg_id} -> running NoForwards bypass...")

    # Step 2: Text-only fallback when media is not present
    if not item["has_media"]:
        if caption.strip():
            await tg.send_message(target_entity, caption)
            db_update_item(item["id"], "DONE", "Bypassed text")
            push_log(f"[{idx}/{total}] {nf_tag}Bypassed & sent text #{msg_id}")
        return

    # Step 3: Media bypass download + re-upload
    if auto_leave_enabled and (time.time() + 3 >= deadline):
        db_update_item(item["id"], "RETRY", "Timer cutoff")
        push_log(f"[{idx}/{total}] {nf_tag}Timer cutoff near #{msg_id} -> queued for retry.")
        return

    job_dir = TMP_DL_DIR / f"byp_{source_id}_{msg_id}"
    job_dir.mkdir(parents=True, exist_ok=True)
    try:
        with worker_lock:
            worker_state["status_text"] = f"[{idx}/{total}] Bypassing restricted media #{msg_id}..."

        local_file = await tg.download_media(msg_obj, file=str(job_dir) + "/")
        if not local_file or not os.path.exists(local_file):
            if caption.strip():
                await tg.send_message(target_entity, caption)
                db_update_item(item["id"], "DONE", "Caption only")
                push_log(f"[{idx}/{total}] {nf_tag}Media locked; sent caption #{msg_id}")
            else:
                db_update_item(item["id"], "RETRY", "Empty download")
            return

        if auto_leave_enabled and (time.time() >= deadline):
            db_update_item(item["id"], "RETRY", "Timer cutoff")
            return

        is_vid = item["media_kind"] == "VIDEO" or str(local_file).lower().endswith((".mp4", ".mkv", ".mov"))
        await tg.send_file(
            target_entity,
            file=local_file,
            caption=caption,
            supports_streaming=is_vid,
        )
        db_update_item(item["id"], "DONE", "NoForwards bypassed")
        push_log(f"[{idx}/{total}] {nf_tag}BYPASSED & uploaded {item['media_kind']} #{msg_id} -> '{target_title}'")
    finally:
        shutil.rmtree(job_dir, ignore_errors=True)


async def fast_capture_and_leave_worker(
    source_link: str,
    target_ref: str,
    max_posts: int = 120,
    leave_seconds: int = 55,
    prioritize_netflix: bool = True,
    auto_leave_enabled: bool = True,
):
    tg = await get_client()
    source_entity = None
    joined_ts = time.time()
    deadline = joined_ts + max(10, int(leave_seconds))

    try:
        with worker_lock:
            worker_state["running"] = True
            worker_state["stop_requested"] = False
            worker_state["joined_at"] = joined_ts
            worker_state["leave_deadline"] = deadline if auto_leave_enabled else 0.0
            worker_state["progress_current"] = 0
            worker_state["progress_total"] = 0
            worker_state["status_text"] = "Joining source & resolving target..."

        target_entity = await resolve_target_entity(tg, target_ref)
        target_title = getattr(target_entity, "title", str(target_ref))

        source_entity = await join_source_channel(tg, source_link)
        source_title = getattr(source_entity, "title", "Private Channel")
        source_id = int(getattr(source_entity, "id", 0))

        with worker_lock:
            worker_state["source_title"] = source_title
            worker_state["target_title"] = target_title
            worker_state["status_text"] = f"Reading '{source_title}' (Netflix priority)..."

        raw_msgs = []
        async for m in tg.iter_messages(source_entity, limit=max_posts):
            if getattr(m, "action", None) is not None:
                continue
            if m.message or m.media:
                raw_msgs.append(m)

        if prioritize_netflix:
            nf_msgs = [m for m in raw_msgs if has_netflix_keyword(m)]
            other_msgs = [m for m in raw_msgs if not has_netflix_keyword(m)]
            nf_msgs.reverse()
            other_msgs.reverse()
            ordered_msgs = nf_msgs + other_msgs
        else:
            raw_msgs.reverse()
            ordered_msgs = raw_msgs

        new_cnt = db_enqueue_messages(source_id, source_title, target_ref, ordered_msgs)
        nf_total = sum(1 for m in ordered_msgs if has_netflix_keyword(m))
        push_log(
            f"Read {new_cnt} items ({nf_total} NETFLIX first) from '{source_title}' -> '{target_title}'."
        )

        msg_map = {int(m.id): m for m in ordered_msgs}
        pending = db_get_pending(target_ref, source_id=source_id)

        with worker_lock:
            worker_state["progress_total"] = len(pending)

        for idx, item in enumerate(pending, start=1):
            with worker_lock:
                if worker_state["stop_requested"]:
                    break
                worker_state["progress_current"] = idx
                worker_state["status_text"] = f"[{idx}/{len(pending)}] Transferring #{item['msg_id']}..."

            if auto_leave_enabled and time.time() >= deadline:
                push_log(f"Timer ({leave_seconds}s) reached -> auto-leaving '{source_title}'.")
                break

            m_obj = msg_map.get(int(item["msg_id"]))
            if m_obj is None:
                continue

            nf_tag = "[NETFLIX] " if item["is_netflix"] else ""

            try:
                await bypass_transfer_single_post(
                    tg=tg,
                    source_entity=source_entity,
                    target_entity=target_entity,
                    item=item,
                    msg_obj=m_obj,
                    source_id=source_id,
                    target_title=target_title,
                    nf_tag=nf_tag,
                    idx=idx,
                    total=len(pending),
                    deadline=deadline,
                    auto_leave_enabled=auto_leave_enabled,
                )
            except errors.FloodWaitError as fw:
                db_update_item(item["id"], "RETRY", f"FloodWait {fw.seconds}s")
                push_log(f"FloodWait {fw.seconds}s -> leaving source channel safely.")
                break
            except Exception as item_err:
                db_update_item(item["id"], "RETRY", str(item_err)[:60])
                push_log(f"[{idx}/{len(pending)}] {nf_tag}Error #{item['msg_id']}: {str(item_err)[:55]}")

            await asyncio.sleep(0.45)

        if source_entity is not None and auto_leave_enabled:
            await leave_source_safely(tg, source_entity)

    except Exception as fatal:
        push_log(f"Error: {fatal}")
    finally:
        elapsed = round(time.time() - joined_ts, 1)
        with worker_lock:
            worker_state["running"] = False
            worker_state["status_text"] = f"Done ({elapsed}s in source)"
        push_log(f"Finished ({elapsed}s in source).")


# ── Flask Routes ──────────────────────────────────────────────────────────────
@app.route("/")
def index():
    return render_template_string(HTML_TEMPLATE)


@app.route("/api/status")
def api_status():
    async def _check():
        tg = await get_client()
        if not await tg.is_user_authorized():
            return {"authorized": False}
        me = await tg.get_me()
        return {
            "authorized": True,
            "user": {
                "name": f"{me.first_name or ''} {me.last_name or ''}".strip(),
                "username": me.username or "",
                "phone": me.phone or "",
            },
        }

    try:
        auth_info = run_coro(_check(), timeout=15)
    except Exception:
        auth_info = {"authorized": False}

    with worker_lock:
        w_copy = dict(worker_state)
        if w_copy["running"] and w_copy["leave_deadline"] > 0:
            w_copy["seconds_left"] = max(0, int(w_copy["leave_deadline"] - time.time()))
        else:
            w_copy["seconds_left"] = 0

    return jsonify(
        {
            **auth_info,
            "saved_targets": db_list_saved_targets(),
            "stats": db_stats(),
            "worker": w_copy,
        }
    )


@app.route("/api/targets/save", methods=["POST"])
def api_save_target():
    data = request.get_json(force=True)
    label = (data.get("label") or "").strip()
    target_ref = (data.get("target_ref") or "").strip()
    if not target_ref:
        return jsonify({"ok": False, "error": "Enter channel link, @username, or ID"}), 400
    db_save_target(label, target_ref)
    push_log(f"Saved destination channel: {label or target_ref} ({target_ref})")
    return jsonify({"ok": True, "saved_targets": db_list_saved_targets()})


@app.route("/api/targets/delete", methods=["POST"])
def api_delete_target():
    data = request.get_json(force=True)
    tid = int(data.get("id") or 0)
    if tid > 0:
        db_delete_saved_target(tid)
    return jsonify({"ok": True, "saved_targets": db_list_saved_targets()})


@app.route("/api/recent_channels", methods=["GET"])
def api_recent_channels():
    try:
        chans = run_coro(list_recent_joined_channels_async(), timeout=45)
        return jsonify({"ok": True, "channels": chans})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 400


@app.route("/api/auth/send_code", methods=["POST"])
def api_send_code():
    data = request.get_json(force=True)
    phone = (data.get("phone") or "").strip()
    if not phone:
        return jsonify({"ok": False, "error": "Phone number required"}), 400

    async def _send():
        tg = await get_client()
        sent = await tg.send_code_request(phone)
        return sent.phone_code_hash

    try:
        h = run_coro(_send(), timeout=25)
        auth_phone_hash["phone"] = phone
        auth_phone_hash["hash"] = h
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 400


@app.route("/api/auth/verify_code", methods=["POST"])
def api_verify_code():
    data = request.get_json(force=True)
    code = (data.get("code") or "").strip()
    password = (data.get("password") or "").strip()
    phone = auth_phone_hash.get("phone", "")
    code_hash = auth_phone_hash.get("hash", "")

    async def _verify():
        tg = await get_client()
        try:
            await tg.sign_in(phone=phone, code=code, phone_code_hash=code_hash)
        except errors.SessionPasswordNeededError:
            if not password:
                return "2FA_REQUIRED"
            await tg.sign_in(password=password)
        return "OK"

    try:
        res = run_coro(_verify(), timeout=25)
        if res == "2FA_REQUIRED":
            return jsonify({"ok": False, "need_2fa": True, "error": "2FA Cloud Password required"}), 400
        push_log("Account connected successfully.")
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 400


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    async def _out():
        global client
        tg = await get_client()
        await tg.log_out()
        client = None

    try:
        run_coro(_out(), timeout=20)
    except Exception:
        pass
    for p in DATA_DIR.glob("cloner_account*"):
        try:
            p.unlink()
        except Exception:
            pass
    return jsonify({"ok": True})


@app.route("/api/start_clone", methods=["POST"])
def api_start_clone():
    data = request.get_json(force=True)
    source_link = (data.get("source_link") or "").strip()
    target_ref = (data.get("target_ref") or "").strip()
    max_posts = int(data.get("max_posts") or 120)
    leave_seconds = int(data.get("leave_seconds") or 55)
    prioritize_netflix = bool(data.get("prioritize_netflix", True))
    auto_leave_enabled = bool(data.get("auto_leave_enabled", True))

    if not source_link:
        return jsonify({"ok": False, "error": "Source channel link or @username required"}), 400
    if not target_ref:
        return jsonify({"ok": False, "error": "Select or enter a Target Channel first"}), 400

    with worker_lock:
        if worker_state["running"]:
            return jsonify({"ok": False, "error": "Worker is already running"}), 400
        worker_state["running"] = True
        worker_state["stop_requested"] = False

    asyncio.run_coroutine_threadsafe(
        fast_capture_and_leave_worker(
            source_link=source_link,
            target_ref=target_ref,
            max_posts=min(max_posts, 500),
            leave_seconds=max(10, min(leave_seconds, 600)),
            prioritize_netflix=prioritize_netflix,
            auto_leave_enabled=auto_leave_enabled,
        ),
        tg_loop,
    )
    return jsonify({"ok": True})


@app.route("/api/stop_clone", methods=["POST"])
def api_stop_clone():
    with worker_lock:
        worker_state["stop_requested"] = True
        worker_state["running"] = False
    return jsonify({"ok": True})


@app.route("/api/reset_history", methods=["POST"])
def api_reset_history():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("DELETE FROM captured_queue")
    conn.commit()
    conn.close()
    push_log("Cleared queue history.")
    return jsonify({"ok": True})

HTML_TEMPLATE = '<!DOCTYPE html>\n<html lang="en">\n<head>\n  <meta charset="UTF-8" />\n  <meta name="viewport" content="width=device-width, initial-scale=1.0" />\n  <title>PulseStream v5 — Forward Bypass & Netflix Priority</title>\n  <style>\n    :root {\n      --bg: #06080d;\n      --surface: rgba(15, 20, 32, 0.9);\n      --surface-2: #0d1320;\n      --border: rgba(148, 163, 184, 0.14);\n      --text: #f8fafc;\n      --muted: #94a3b8;\n      --accent: #6366f1;\n      --accent-2: #22d3ee;\n      --ok: #10b981;\n      --err: #ef4444;\n      --warn: #f59e0b;\n    }\n    * { box-sizing: border-box; margin: 0; padding: 0; font-family: "Inter", -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }\n    body {\n      background: radial-gradient(circle at 12% 8%, rgba(99,102,241,0.16), transparent 38%),\n                  radial-gradient(circle at 88% 12%, rgba(34,211,238,0.12), transparent 40%),\n                  var(--bg);\n      color: var(--text); padding: 16px; max-width: 1080px; margin: 0 auto; min-height: 100vh;\n    }\n    .nav {\n      display: flex; justify-content: space-between; align-items: center;\n      padding: 14px 18px; border-radius: 16px; background: var(--surface);\n      border: 1px solid var(--border); backdrop-filter: blur(14px); margin-bottom: 16px; flex-wrap: wrap; gap: 10px;\n    }\n    .brand { display: flex; align-items: center; gap: 10px; }\n    .logo-mark {\n      width: 28px; height: 28px; border-radius: 9px;\n      background: linear-gradient(135deg, var(--accent), var(--accent-2));\n      display: grid; place-items: center; font-weight: 800; font-size: 0.9rem; color: #fff;\n    }\n    .brand-name { font-size: 1.08rem; font-weight: 700; }\n    .badge {\n      padding: 6px 12px; border-radius: 999px; font-size: 0.76rem; font-weight: 600;\n      background: rgba(99,102,241,0.14); border: 1px solid rgba(99,102,241,0.35); color: #c7d2fe;\n    }\n    .badge.ok { background: rgba(16,185,129,0.14); border-color: rgba(16,185,129,0.4); color: #6ee7b7; }\n    .badge.warn { background: rgba(245,158,11,0.16); border-color: rgba(245,158,11,0.45); color: #fcd34d; }\n    .kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(155px, 1fr)); gap: 12px; margin-bottom: 16px; }\n    .kpi { background: var(--surface); border: 1px solid var(--border); border-radius: 14px; padding: 13px 15px; }\n    .kpi-num { font-size: 1.4rem; font-weight: 800; margin-bottom: 2px; }\n    .kpi-lbl { font-size: 0.74rem; color: var(--muted); }\n    .grid-2 { display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 14px; margin-bottom: 16px; }\n    .panel { background: var(--surface); border: 1px solid var(--border); border-radius: 16px; padding: 16px; }\n    .panel-hd { font-size: 0.96rem; font-weight: 700; margin-bottom: 8px; color: #f1f5f9; }\n    .hint { font-size: 0.76rem; color: var(--muted); line-height: 1.45; margin-bottom: 10px; }\n    label { display: block; font-size: 0.77rem; color: var(--muted); margin: 8px 0 4px; font-weight: 500; }\n    input, select {\n      width: 100%; padding: 9px 12px; border-radius: 10px;\n      border: 1px solid rgba(148,163,184,0.2); background: var(--surface-2);\n      color: var(--text); font-size: 0.87rem; outline: none;\n    }\n    button {\n      margin-top: 10px; padding: 9px 14px; border-radius: 10px; border: none;\n      background: linear-gradient(135deg, var(--accent), #4f46e5); color: #fff;\n      font-weight: 600; font-size: 0.84rem; cursor: pointer;\n    }\n    button:disabled { opacity: 0.45; cursor: not-allowed; }\n    button.ok { background: linear-gradient(135deg, var(--ok), #059669); }\n    button.err { background: linear-gradient(135deg, var(--err), #dc2626); }\n    button.sec { background: rgba(148,163,184,0.12); border: 1px solid var(--border); color: var(--text); }\n    .row { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }\n    .toggle-line { display: flex; align-items: center; gap: 8px; margin-top: 10px; font-size: 0.81rem; color: #cbd5e1; }\n    .toggle-line input { width: auto; }\n    .list-box { max-height: 290px; overflow-y: auto; border-radius: 11px; border: 1px solid var(--border); background: var(--surface-2); padding: 8px; }\n    .item-row { display: flex; justify-content: space-between; align-items: center; padding: 7px 8px; border-bottom: 1px solid rgba(148,163,184,0.08); font-size: 0.8rem; gap: 8px; }\n    .item-row:last-child { border-bottom: none; }\n    .log-line { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 0.75rem; padding: 4px 2px; border-bottom: 1px solid rgba(148,163,184,0.07); color: #cbd5e1; }\n    .hidden { display: none; }\n  </style>\n</head>\n<body>\n  <div class="nav">\n    <div class="brand">\n      <div class="logo-mark">PS</div>\n      <div class="brand-name">PulseStream Studio v5</div>\n    </div>\n    <div class="row" style="margin-top:0;">\n      <span id="leaveBadge" class="badge warn hidden">Leave in 55s</span>\n      <span id="sessionBadge" class="badge">Connecting...</span>\n      <button id="logoutBtn" class="err hidden" style="margin-top:0; padding:6px 11px; font-size:0.77rem;" onclick="logoutAccount()">Sign Out</button>\n    </div>\n  </div>\n\n  <div id="authCard" class="panel hidden" style="margin-bottom:16px;">\n    <div class="panel-hd">Account Authorization</div>\n    <div class="grid-2" style="margin-bottom:0;">\n      <div>\n        <label>Phone Number (with country code)</label>\n        <input id="phoneInp" placeholder="+919876543210" />\n        <button onclick="sendOtp()">Send Code</button>\n      </div>\n      <div>\n        <label>Verification Code</label>\n        <input id="codeInp" placeholder="Enter code" />\n        <label>2FA Password (Optional)</label>\n        <input id="passInp" type="password" placeholder="2FA password" />\n        <button class="ok" onclick="verifyOtp()">Verify & Continue</button>\n      </div>\n    </div>\n  </div>\n\n  <div class="kpis">\n    <div class="kpi"><div class="kpi-num" id="kNetflix" style="color:#38bdf8;">0</div><div class="kpi-lbl">Netflix Priority Queue</div></div>\n    <div class="kpi"><div class="kpi-num" id="kCaptured">0</div><div class="kpi-lbl">Total Captured</div></div>\n    <div class="kpi"><div class="kpi-num" id="kDone" style="color:#34d399;">0</div><div class="kpi-lbl">Transferred</div></div>\n    <div class="kpi"><div class="kpi-num" id="kPending" style="color:#fbbf24;">0</div><div class="kpi-lbl">Pending</div></div>\n  </div>\n\n  <div class="panel" style="margin-bottom:16px;">\n    <div class="panel-hd">Saved Destination Channels (Pre-Save Links / @Usernames)</div>\n    <div class="hint">Apne destination channel ka link, @username, ya ID pehle se save karein. Dropdown se select karte hi sara forward/bypass content usi channel par jaayega.</div>\n    <div class="grid-2" style="margin-bottom:0;">\n      <div>\n        <label>Channel Name / Label</label>\n        <input id="presetLabelInp" placeholder="Main Backup Channel" />\n        <label>Destination Channel Link / @username / ID</label>\n        <input id="presetRefInp" placeholder="https://t.me/+... or @my_channel" />\n        <button class="ok" onclick="saveTargetPreset()">Save Destination Channel</button>\n      </div>\n      <div>\n        <label>Saved Channels List</label>\n        <div id="savedTargetsBox" class="list-box" style="max-height:140px;">No saved channels yet.</div>\n      </div>\n    </div>\n  </div>\n\n  <div class="grid-2">\n    <div class="panel">\n      <div class="panel-hd">Recent Joined Channels & Forced Forward Bypass</div>\n      <div class="hint">Recently joined channels sabse upar dikhenge. Agar private channel par <b>Restrict Saving Content</b> laga hai, toh direct forward block hote hi engine automatically MTProto download + fresh re-upload se bypass karke aapke channel par bhejega.</div>\n\n      <div class="row" style="margin-top:0;">\n        <button class="sec" style="margin-top:0;" onclick="loadRecentChannels()">Refresh Recent Joined (Top First)</button>\n      </div>\n\n      <label>Recently Joined Channels (Newest Joined at Top)</label>\n      <select id="recentChanSelect" onchange="pickRecentAsSource()">\n        <option value="">-- Click Refresh Recent Joined --</option>\n      </select>\n\n      <label>Source Channel Link / @username</label>\n      <input id="sourceLinkInp" placeholder="https://t.me/+InviteHash or @channel" />\n\n      <label>Select Saved Destination Channel</label>\n      <select id="targetPresetSelect">\n        <option value="">-- Select Saved Destination Channel --</option>\n      </select>\n\n      <div style="display:flex; gap:8px;">\n        <div style="flex:1;">\n          <label>Auto-Leave Window (Sec)</label>\n          <input id="leaveSecInp" type="number" value="55" min="10" max="600" />\n        </div>\n        <div style="flex:1;">\n          <label>Posts Limit</label>\n          <input id="maxPostsInp" type="number" value="120" min="1" max="500" />\n        </div>\n      </div>\n\n      <div class="toggle-line">\n        <input type="checkbox" id="nfFirstChk" checked />\n        <label for="nfFirstChk" style="margin:0;"><b>"Netflix"</b> items sabse pehle forward/bypass karein</label>\n      </div>\n      <div class="toggle-line">\n        <input type="checkbox" id="autoLeaveChk" checked />\n        <label for="autoLeaveChk" style="margin:0;">Auto-leave source channel within window</label>\n      </div>\n\n      <div class="row">\n        <button id="runBtn" class="ok" onclick="startJob()">Bypass Forward & Auto-Leave</button>\n        <button id="haltBtn" class="err" onclick="stopJob()" disabled>Stop</button>\n        <button class="sec" onclick="clearQueue()">Clear Queue</button>\n      </div>\n      <div id="liveStatus" style="margin-top:10px; font-size:0.82rem; color:#38bdf8;">Status: Ready</div>\n    </div>\n\n    <div class="panel">\n      <div class="panel-hd">Activity & Bypass Stream</div>\n      <div id="streamBox" class="list-box">Ready.</div>\n    </div>\n  </div>\n\n<script>\nasync function syncState() {\n  try {\n    const r = await fetch(\'/api/status\');\n    const d = await r.json();\n\n    const badge = document.getElementById(\'sessionBadge\');\n    const authCard = document.getElementById(\'authCard\');\n    const logoutBtn = document.getElementById(\'logoutBtn\');\n\n    if (d.authorized) {\n      badge.textContent = `${d.user.name || \'Connected\'} (+${d.user.phone})`;\n      badge.className = \'badge ok\';\n      authCard.classList.add(\'hidden\');\n      logoutBtn.classList.remove(\'hidden\');\n    } else {\n      badge.textContent = \'Not Connected\';\n      badge.className = \'badge\';\n      authCard.classList.remove(\'hidden\');\n      logoutBtn.classList.add(\'hidden\');\n    }\n\n    document.getElementById(\'kNetflix\').textContent = d.stats.netflix_priority_count;\n    document.getElementById(\'kCaptured\').textContent = d.stats.total_captured;\n    document.getElementById(\'kDone\').textContent = d.stats.total_done;\n    document.getElementById(\'kPending\').textContent = d.stats.pending_count;\n\n    const presets = d.saved_targets || [];\n    const tSel = document.getElementById(\'targetPresetSelect\');\n    const prevVal = tSel.value;\n    tSel.innerHTML = \'<option value="">-- Select Saved Destination Channel --</option>\' +\n      presets.map(p => `<option value="${p.target_ref}">${p.label} (${p.target_ref})</option>`).join(\'\');\n    if (prevVal) tSel.value = prevVal;\n    else if (presets.length > 0) tSel.value = presets[0].target_ref;\n\n    const stBox = document.getElementById(\'savedTargetsBox\');\n    stBox.innerHTML = presets.length === 0\n      ? \'<div style="color:#94a3b8; font-size:0.8rem;">No saved channels yet.</div>\'\n      : presets.map(p => `\n        <div class="item-row">\n          <div><b>${p.label}</b> <span style="color:#94a3b8;">(${p.target_ref})</span></div>\n          <button class="err" style="margin-top:0; padding:4px 8px; font-size:0.72rem;" onclick="deletePreset(${p.id})">Remove</button>\n        </div>\n      `).join(\'\');\n\n    const w = d.worker;\n    document.getElementById(\'liveStatus\').textContent = `Status: ${w.status_text} (${w.progress_current}/${w.progress_total})`;\n    document.getElementById(\'runBtn\').disabled = Boolean(w.running);\n    document.getElementById(\'haltBtn\').disabled = !w.running;\n\n    const lBadge = document.getElementById(\'leaveBadge\');\n    if (w.running && w.seconds_left > 0) {\n      lBadge.classList.remove(\'hidden\');\n      lBadge.textContent = `Leave in ${w.seconds_left}s`;\n    } else {\n      lBadge.classList.add(\'hidden\');\n    }\n\n    const sBox = document.getElementById(\'streamBox\');\n    if (w.logs && w.logs.length > 0) {\n      sBox.innerHTML = w.logs.map(line => `<div class="log-line">${line}</div>`).join(\'\');\n    }\n  } catch (e) {}\n}\n\nasync function saveTargetPreset() {\n  const label = document.getElementById(\'presetLabelInp\').value.trim();\n  const target_ref = document.getElementById(\'presetRefInp\').value.trim();\n  const r = await fetch(\'/api/targets/save\', {\n    method: \'POST\', headers: {\'Content-Type\': \'application/json\'},\n    body: JSON.stringify({label, target_ref})\n  });\n  const d = await r.json();\n  if (!d.ok) { alert(d.error); return; }\n  document.getElementById(\'presetLabelInp\').value = \'\';\n  document.getElementById(\'presetRefInp\').value = \'\';\n  await syncState();\n  document.getElementById(\'targetPresetSelect\').value = target_ref;\n}\n\nasync function deletePreset(id) {\n  await fetch(\'/api/targets/delete\', {\n    method: \'POST\', headers: {\'Content-Type\': \'application/json\'},\n    body: JSON.stringify({id})\n  });\n  syncState();\n}\n\nasync function loadRecentChannels() {\n  const sel = document.getElementById(\'recentChanSelect\');\n  sel.innerHTML = \'<option value="">Loading recently joined channels...</option>\';\n  const r = await fetch(\'/api/recent_channels\');\n  const d = await r.json();\n  if (!d.ok) { sel.innerHTML = \'<option value="">Failed to load</option>\'; alert(d.error); return; }\n  if (!d.channels || d.channels.length === 0) {\n    sel.innerHTML = \'<option value="">No channels found</option>\';\n    return;\n  }\n  sel.innerHTML = d.channels.map(c =>\n    `<option value="${c.ref}">#${c.recent_rank} Recent: ${c.title} (${c.kind})</option>`\n  ).join(\'\');\n  if (d.channels.length > 0 && !document.getElementById(\'sourceLinkInp\').value.trim()) {\n    document.getElementById(\'sourceLinkInp\').value = d.channels[0].ref;\n  }\n}\n\nfunction pickRecentAsSource() {\n  const val = document.getElementById(\'recentChanSelect\').value;\n  if (val) document.getElementById(\'sourceLinkInp\').value = val;\n}\n\nasync function sendOtp() {\n  const phone = document.getElementById(\'phoneInp\').value.trim();\n  const r = await fetch(\'/api/auth/send_code\', {\n    method: \'POST\', headers: {\'Content-Type\': \'application/json\'},\n    body: JSON.stringify({phone})\n  });\n  const d = await r.json();\n  alert(d.ok ? \'Code sent!\' : \'Error: \' + d.error);\n}\n\nasync function verifyOtp() {\n  const code = document.getElementById(\'codeInp\').value.trim();\n  const password = document.getElementById(\'passInp\').value.trim();\n  const r = await fetch(\'/api/auth/verify_code\', {\n    method: \'POST\', headers: {\'Content-Type\': \'application/json\'},\n    body: JSON.stringify({code, password})\n  });\n  const d = await r.json();\n  if (d.ok) { syncState(); loadRecentChannels(); }\n  else { alert(\'Error: \' + d.error); }\n}\n\nasync function logoutAccount() {\n  if (!confirm(\'Sign out current account?\')) return;\n  await fetch(\'/api/auth/logout\', {method: \'POST\'});\n  syncState();\n}\n\nasync function startJob() {\n  const source_link = document.getElementById(\'sourceLinkInp\').value.trim();\n  const target_ref = document.getElementById(\'targetPresetSelect\').value.trim();\n  if (!source_link) { alert(\'Source channel select ya enter karein!\'); return; }\n  if (!target_ref) { alert(\'Pehle Saved Destination Channel save aur select karein!\'); return; }\n\n  const leave_seconds = document.getElementById(\'leaveSecInp\').value;\n  const max_posts = document.getElementById(\'maxPostsInp\').value;\n  const prioritize_netflix = document.getElementById(\'nfFirstChk\').checked;\n  const auto_leave_enabled = document.getElementById(\'autoLeaveChk\').checked;\n\n  const r = await fetch(\'/api/start_clone\', {\n    method: \'POST\', headers: {\'Content-Type\': \'application/json\'},\n    body: JSON.stringify({source_link, target_ref, max_posts, leave_seconds, prioritize_netflix, auto_leave_enabled})\n  });\n  const d = await r.json();\n  if (!d.ok) alert(\'Error: \' + d.error);\n  syncState();\n}\n\nasync function stopJob() {\n  await fetch(\'/api/stop_clone\', {method: \'POST\'});\n  syncState();\n}\n\nasync function clearQueue() {\n  if (!confirm(\'Clear captured queue history?\')) return;\n  await fetch(\'/api/reset_history\', {method: \'POST\'});\n  syncState();\n}\n\nsyncState();\nloadRecentChannels();\nsetInterval(syncState, 2000);\n</script>\n</body>\n</html>'

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=PORT, debug=False)
