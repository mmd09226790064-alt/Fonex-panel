import asyncio
import inspect
import json
import os
import re
import sys
import threading
import time
import uuid
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

BASE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR", BASE)
os.makedirs(DATA_DIR, exist_ok=True)

SESSIONS_FILE = os.path.join(DATA_DIR, "splus_sessions.json")
CARDS_FILE = os.path.join(DATA_DIR, "fonex_cards.json")
ACTIVITY_FILE = os.path.join(DATA_DIR, "fonex_activity.json")
PUBLIC_DIR = os.path.join(BASE, "public")

VENDOR_DIR = os.path.join(BASE, "vendor")
if os.path.isdir(VENDOR_DIR) and VENDOR_DIR not in sys.path:
    sys.path.insert(0, VENDOR_DIR)

from splusthon import SoroushClient
from splusthon.sessions import StringSession

API_VERSION = "fonex-1.5.1-async"

state_lock = threading.Lock()
pending_logins = {}
active_clients = {}
card_threads = {}
runs_store = []

_bg_loop = asyncio.new_event_loop()


def _start_bg_loop(loop):
    asyncio.set_event_loop(loop)
    loop.run_forever()


_bg_thread = threading.Thread(target=_start_bg_loop, args=(_bg_loop,), daemon=True)
_bg_thread.start()


def run_coro(coro, timeout=60):
    if inspect.iscoroutine(coro):
        fut = asyncio.run_coroutine_threadsafe(coro, _bg_loop)
        return fut.result(timeout=timeout)
    return coro


def call_maybe_async(fn, *args, timeout=60, **kwargs):
    res = fn(*args, **kwargs)
    if inspect.isawaitable(res):
        return run_coro(res, timeout=timeout)
    return res


def now_ts():
    return time.time()


def load_json(path, default):
    if not os.path.exists(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path, data):
    tmp_path = path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, path)


def normalize_phone(raw_phone, cc=None):
    digits = re.sub(r"\D", "", str(raw_phone or "").strip())
    if digits.startswith("00"):
        digits = digits[2:]
    if cc:
        cc_digits = re.sub(r"\D", "", str(cc).strip())
        if cc_digits and not digits.startswith(cc_digits):
            if digits.startswith("0"):
                digits = cc_digits + digits[1:]
            else:
                digits = cc_digits + digits
    return digits


def add_activity(text):
    ts = now_ts()
    clock = datetime.fromtimestamp(ts).strftime("%H:%M:%S")
    full_text = f"{clock} {text}"
    print(f"[ACTIVITY] {full_text}", flush=True)
    with state_lock:
        logs = load_json(ACTIVITY_FILE, [])
        logs.insert(0, {"id": uuid.uuid4().hex[:8], "t": ts, "text": full_text})
        logs = logs[:300]
        save_json(ACTIVITY_FILE, logs)


def _connect_client(client):
    if hasattr(client, "connect"):
        call_maybe_async(client.connect)


def _call_send_code(client, phone_digits):
    last_err = None
    for candidate in ("+" + phone_digits, phone_digits):
        try:
            return call_maybe_async(client.send_code_request, candidate)
        except TypeError as e:
            last_err = e
            continue
        except Exception as e:
            last_err = e
            if candidate.startswith("+"):
                continue
            raise
    raise last_err


def _call_sign_in(client, phone_digits, code, phone_code_hash):
    last_err = None
    for candidate in ("+" + phone_digits, phone_digits):
        try:
            if phone_code_hash:
                return call_maybe_async(client.sign_in, candidate, code, phone_code_hash=phone_code_hash)
            return call_maybe_async(client.sign_in, candidate, code)
        except TypeError:
            try:
                if phone_code_hash:
                    return call_maybe_async(client.sign_in, phone=candidate, code=code, phone_code_hash=phone_code_hash)
                return call_maybe_async(client.sign_in, phone=candidate, code=code)
            except Exception as e2:
                last_err = e2
                continue
        except Exception as e:
            last_err = e
            if candidate.startswith("+"):
                continue
            raise
    raise last_err


def _extract_session_string(client):
    sess = getattr(client, "session", None)
    if sess is not None and hasattr(sess, "save"):
        saved = call_maybe_async(sess.save)
        return str(saved or "")
    if hasattr(client, "export_session_string"):
        return str(call_maybe_async(client.export_session_string) or "")
    return ""


def get_client(phone_clean):
    phone_clean = normalize_phone(phone_clean)
    with state_lock:
        if phone_clean in active_clients:
            return active_clients[phone_clean]
    sessions = load_json(SESSIONS_FILE, {})
    acc = sessions.get(phone_clean)
    if not acc or not acc.get("session"):
        raise RuntimeError("حساب متصل نیست.")
    client = SoroushClient(StringSession(acc["session"]))
    _connect_client(client)
    with state_lock:
        active_clients[phone_clean] = client
    return client


def parse_splus_link(link):
    m = re.search(r"splus\.ir/c/(\d+)/(\d+)", str(link or ""))
    if not m:
        return None, None
    return int(m.group(1)), int(m.group(2))


def serialize_dialog(dlg):
    ent = getattr(dlg, "entity", None)
    did = getattr(dlg, "id", None)
    if did is None and ent is not None:
        did = getattr(ent, "id", None)

    title = (
        getattr(dlg, "name", None)
        or getattr(dlg, "title", None)
        or getattr(ent, "title", None)
        or " ".join(filter(None, [getattr(ent, "first_name", None), getattr(ent, "last_name", None)]))
        or getattr(ent, "username", None)
        or str(did)
    )

    is_group = bool(getattr(dlg, "is_group", False))
    is_channel = bool(getattr(dlg, "is_channel", False))
    kind = "group" if (is_group or is_channel) else "private"
    members = getattr(ent, "participants_count", None) or 0

    return {
        "id": did,
        "title": str(title),
        "kind": kind,
        "members": members,
    }


def resolve_entity_from_dialogs(client, peer_id):
    dialogs = call_maybe_async(client.get_dialogs, limit=200)
    for d in dialogs or []:
        did = getattr(d, "id", None)
        ent = getattr(d, "entity", None)
        eid = getattr(ent, "id", None)
        if str(did) == str(peer_id) or str(eid) == str(peer_id):
            return ent or did
    s = str(peer_id).strip()
    if s.lstrip("-").isdigit():
        return int(s)
    return call_maybe_async(client.get_entity, s)


def get_cards_data():
    return load_json(CARDS_FILE, [])


def save_cards_data(cards):
    save_json(CARDS_FILE, cards)


def update_card_state(card_id, patch_fn):
    with state_lock:
        cards = get_cards_data()
        updated = None
        for idx, c in enumerate(cards):
            if c.get("id") == card_id:
                new_c = dict(c)
                patch_fn(new_c)
                cards[idx] = new_c
                updated = new_c
                break
        if updated is not None:
            save_cards_data(cards)
        return updated


def compute_interval_seconds(card):
    rate = float(card.get("rate") or 0.33)
    if rate <= 0:
        return 3.0
    return max(0.2, round(1.0 / rate, 2))


def card_worker(card_id):
    stop_ev = None
    with state_lock:
        info = card_threads.get(card_id)
        if not info:
            return
        stop_ev = info["stop"]

    try:
        while not stop_ev.is_set():
            with state_lock:
                cards = get_cards_data()
                card = next((c for c in cards if c.get("id") == card_id), None)

            if not card or not card.get("running"):
                break

            phone = normalize_phone(card.get("phone", ""))
            ctype = card.get("type", "forward")
            interval = compute_interval_seconds(card)

            try:
                client = get_client(phone)
                if ctype == "forward":
                    src_chat, msg_id = parse_splus_link(card.get("src_link", ""))
                    if not src_chat or not msg_id:
                        raise ValueError("لینک پیام منبع نامعتبر است.")
                    dst_raw = card.get("dest_id") or src_chat
                    src_ent = resolve_entity_from_dialogs(client, src_chat)
                    dst_ent = resolve_entity_from_dialogs(client, dst_raw)
                    call_maybe_async(client.forward_messages, dst_ent, [msg_id], from_peer=src_ent)

                    def _ok_fwd(c):
                        c["total"] = int(c.get("total") or 0) + 1
                        c["last_ts"] = now_ts()

                    update_card_state(card_id, _ok_fwd)
                    add_activity(f"⇄ فوروارد — کارت «{card.get('name') or card_id}» ({card.get('src_link')})")

                elif ctype == "send":
                    dst_raw = card.get("dest_id")
                    txt = str(card.get("text") or "")
                    if not dst_raw or not txt:
                        raise ValueError("مقصد یا متن پیام خالی است.")
                    dst_ent = resolve_entity_from_dialogs(client, dst_raw)
                    call_maybe_async(client.send_message, dst_ent, txt)

                    def _ok_snd(c):
                        c["total"] = int(c.get("total") or 0) + 1
                        c["last_ts"] = now_ts()

                    update_card_state(card_id, _ok_snd)
                    add_activity(f"✉ ارسال پیام — کارت «{card.get('name') or card_id}» ({card.get('dest_title') or dst_raw})")

                elif ctype == "keeper":
                    call_maybe_async(client.get_me)
                    interval = 30.0
                    update_card_state(card_id, lambda c: c.update({"last_ts": now_ts()}))

                elif ctype == "responder":
                    dst_raw = card.get("dest_id")
                    reply_txt = str(card.get("reply") or "")
                    interval = 5.0
                    if dst_raw and reply_txt:
                        dst_ent = resolve_entity_from_dialogs(client, dst_raw)
                        msgs = call_maybe_async(client.get_messages, dst_ent, limit=1)
                        last_m = msgs[0] if isinstance(msgs, list) and msgs else (msgs if not isinstance(msgs, list) else None)
                        last_id = getattr(last_m, "id", None)
                        if last_id and last_id != card.get("_last_replied_id"):
                            call_maybe_async(client.send_message, dst_ent, reply_txt)
                            update_card_state(card_id, lambda c: c.update({
                                "_last_replied_id": last_id,
                                "total": int(c.get("total") or 0) + 1,
                                "last_ts": now_ts(),
                            }))
                            add_activity(f"💬 پاسخ‌گو — کارت «{card.get('name') or card_id}»")

            except Exception as e:
                update_card_state(card_id, lambda c: c.update({
                    "errors": int(c.get("errors") or 0) + 1,
                    "last_ts": now_ts(),
                }))
                add_activity(f"⚠ خطا — کارت «{card.get('name') or card_id}» ({e})")

            stop_ev.wait(interval)
    finally:
        update_card_state(card_id, lambda c: c.update({"running": False}))
        with state_lock:
            card_threads.pop(card_id, None)


def start_card_worker(card_id):
    with state_lock:
        if card_id in card_threads:
            return
        ev = threading.Event()
        th = threading.Thread(target=card_worker, args=(card_id,), daemon=True)
        card_threads[card_id] = {"stop": ev, "thread": th}
    update_card_state(card_id, lambda c: c.update({"running": True}))
    th.start()


def stop_card_worker(card_id):
    with state_lock:
        info = card_threads.get(card_id)
        if info:
            info["stop"].set()
    update_card_state(card_id, lambda c: c.update({"running": False}))


def hydrate_on_boot():
    sessions = load_json(SESSIONS_FILE, {})
    for ph, acc in sessions.items():
        if isinstance(acc, dict) and acc.get("session"):
            try:
                c = SoroushClient(StringSession(acc["session"]))
                _connect_client(c)
                with state_lock:
                    active_clients[normalize_phone(ph)] = c
            except Exception:
                pass

    cards = get_cards_data()
    for c in cards:
        if c.get("running") and c.get("id"):
            start_card_worker(c["id"])


class FonexServerHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def _cors(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")

    def _json(self, code, obj):
        raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self._cors()
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_body(self):
        ln = int(self.headers.get("Content-Length") or 0)
        if ln <= 0:
            return {}
        txt = self.rfile.read(ln).decode("utf-8", errors="replace")
        return json.loads(txt)

    def _serve_file(self, rel):
        clean = (rel or "index.html").lstrip("/")
        if clean == "":
            clean = "index.html"
        full = os.path.abspath(os.path.join(PUBLIC_DIR, clean))
        if not full.startswith(os.path.abspath(PUBLIC_DIR)) or not os.path.isfile(full):
            self._json(404, {"ok": False, "error": "Not found"})
            return

        ext = os.path.splitext(full)[1].lower()
        ctype = {
            ".html": "text/html; charset=utf-8",
            ".js": "application/javascript; charset=utf-8",
            ".css": "text/css; charset=utf-8",
            ".json": "application/json; charset=utf-8",
            ".png": "image/png",
            ".jpg": "image/jpeg",
            ".jpeg": "image/jpeg",
            ".svg": "image/svg+xml",
            ".ico": "image/x-icon",
        }.get(ext, "application/octet-stream")

        with open(full, "rb") as f:
            data = f.read()
        self.send_response(200)
        self._cors()
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_OPTIONS(self):
        self.send_response(204)
        self._cors()
        self.end_headers()

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        qs = parse_qs(parsed.query)

        if path in ("/", "/index.html"):
            self._serve_file("index.html")
            return
        if path.startswith("/public/"):
            self._serve_file(path[len("/public/"):])
            return

        if path in ("/api/health", "api/health"):
            sessions = load_json(SESSIONS_FILE, {})
            self._json(200, {"ok": True, "mode": "real", "version": API_VERSION, "accounts": len(sessions)})
            return

        if path in ("/api/accounts", "api/accounts"):
            sessions = load_json(SESSIONS_FILE, {})
            out = []
            for ph, acc in sessions.items():
                out.append({
                    "phone": normalize_phone(ph),
                    "name": acc.get("name") or normalize_phone(ph),
                    "username": acc.get("username") or "",
                })
            self._json(200, {"ok": True, "accounts": out})
            return

        if path in ("/api/dialogs", "api/dialogs"):
            ph = normalize_phone(qs.get("phone", [""])[0])
            if not ph:
                self._json(400, {"ok": False, "error": "شماره حساب مشخص نیست."})
                return
            try:
                client = get_client(ph)
                raw_dlgs = call_maybe_async(client.get_dialogs, limit=200)
                dlgs = [serialize_dialog(d) for d in (raw_dlgs or [])]
                self._json(200, {"ok": True, "dialogs": dlgs})
            except Exception as e:
                self._json(500, {"ok": False, "error": str(e)})
            return

        if path in ("/api/cards", "api/cards"):
            self._json(200, {"ok": True, "cards": get_cards_data()})
            return

        if path in ("/api/runs", "api/runs"):
            with state_lock:
                self._json(200, {"ok": True, "runs": list(runs_store)})
            return

        if path in ("/api/activity", "api/activity"):
            self._json(200, {"ok": True, "activity": load_json(ACTIVITY_FILE, [])})
            return

        self._serve_file(path)

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            data = self._read_body()
        except Exception as e:
            self._json(400, {"ok": False, "error": f"درخواست نامعتبر: {e}"})
            return

        if path in ("/api/request_code", "api/request_code"):
            cc = data.get("cc") if data.get("force_cc") else None
            ph = normalize_phone(data.get("phone", ""), cc=cc)
            if not ph or len(ph) < 7:
                self._json(400, {"ok": False, "error": "شماره را همراه با کد کشور وارد کنید (مثلاً 989123456789)."})
                return
            try:
                client = SoroushClient(StringSession(""))
                _connect_client(client)
                sent = _call_send_code(client, ph)
                code_hash = getattr(sent, "phone_code_hash", "") or ""
                with state_lock:
                    pending_logins[ph] = {
                        "client": client,
                        "phone_code_hash": code_hash,
                        "created_at": now_ts(),
                    }
                add_activity(f"📲 درخواست کد — +{ph} (hash={bool(code_hash)})")
                self._json(200, {"ok": True, "phone": ph, "phone_code_hash": code_hash})
            except Exception as e:
                add_activity(f"⚠ خطای ارسال کد — +{ph} ({e})")
                self._json(500, {"ok": False, "error": str(e)})
            return

        if path in ("/api/verify", "api/verify"):
            cc = data.get("cc") if data.get("force_cc") else None
            ph = normalize_phone(data.get("phone", ""), cc=cc)
            code = str(data.get("code") or "").strip()
            with state_lock:
                pend = pending_logins.get(ph)
            if not pend:
                self._json(400, {"ok": False, "error": "ابتدا کد تأیید را درخواست کنید."})
                return
            try:
                client = pend["client"]
                _call_sign_in(client, ph, code, pend["phone_code_hash"])
                me = call_maybe_async(client.get_me)
                sess_str = _extract_session_string(client)
                full_name = " ".join(filter(None, [getattr(me, "first_name", ""), getattr(me, "last_name", "")])).strip() or getattr(me, "username", "") or ph

                sessions = load_json(SESSIONS_FILE, {})
                sessions[ph] = {
                    "phone": ph,
                    "name": full_name,
                    "username": getattr(me, "username", "") or "",
                    "session": sess_str,
                }
                save_json(SESSIONS_FILE, sessions)

                with state_lock:
                    pending_logins.pop(ph, None)
                    active_clients[ph] = client

                add_activity(f"✅ ورود حساب — {full_name} (+{ph})")
                self._json(200, {"ok": True, "phone": ph, "name": full_name})
            except Exception as e:
                add_activity(f"⚠ خطای ورود — +{ph} ({e})")
                self._json(400, {"ok": False, "error": str(e)})
            return

        if path in ("/api/remove_account", "api/remove_account"):
            ph = normalize_phone(data.get("phone", ""))
            sessions = load_json(SESSIONS_FILE, {})
            if ph in sessions:
                del sessions[ph]
                save_json(SESSIONS_FILE, sessions)
            with state_lock:
                active_clients.pop(ph, None)
            add_activity(f"🚪 خروج از حساب — +{ph}")
            self._json(200, {"ok": True, "phone": ph})
            return

        if path in ("/api/messages", "api/messages"):
            ph = normalize_phone(data.get("phone", ""))
            chat_id = data.get("chat_id")
            try:
                client = get_client(ph)
                ent = resolve_entity_from_dialogs(client, chat_id)
                msgs = call_maybe_async(client.get_messages, ent, limit=25)
                if not isinstance(msgs, list):
                    msgs = [msgs] if msgs else []
                out_msgs = []
                for m in msgs:
                    dt_val = getattr(m, "date", None)
                    dt_str = dt_val.strftime("%Y-%m-%d %H:%M:%S") if hasattr(dt_val, "strftime") else str(dt_val or "")
                    out_msgs.append({
                        "id": getattr(m, "id", ""),
                        "text": getattr(m, "message", None) or getattr(m, "text", None) or "[رسانه]",
                        "date": dt_str,
                        "out": bool(getattr(m, "out", False)),
                    })
                clean_id = str(chat_id).lstrip("-")
                if clean_id.startswith("100"):
                    clean_id = clean_id[3:]
                self._json(200, {"ok": True, "messages": out_msgs, "link_base": f"https://splus.ir/c/{clean_id}/"})
            except Exception as e:
                self._json(500, {"ok": False, "error": str(e)})
            return

        if path in ("/api/resolve_link", "api/resolve_link"):
            ph = normalize_phone(data.get("phone", ""))
            link = str(data.get("link") or "").strip()
            src_chat, msg_id = parse_splus_link(link)
            if not src_chat or not msg_id:
                self._json(400, {"ok": False, "error": "لینک پیام نامعتبر است."})
                return
            try:
                client = get_client(ph)
                ent = resolve_entity_from_dialogs(client, src_chat)
                msgs = call_maybe_async(client.get_messages, ent, ids=msg_id)
                m = msgs[0] if isinstance(msgs, list) and msgs else (msgs if not isinstance(msgs, list) else None)
                if not m:
                    self._json(404, {"ok": False, "error": "پیام پیدا نشد."})
                    return
                self._json(200, {
                    "ok": True,
                    "msg": {
                        "id": msg_id,
                        "text": getattr(m, "message", None) or getattr(m, "text", None) or "",
                        "media": "رسانه" if getattr(m, "media", None) else "",
                    },
                })
            except Exception as e:
                self._json(500, {"ok": False, "error": str(e)})
            return

        if path in ("/api/card_save", "api/card_save"):
            cid = str(data.get("id") or "").strip()
            if not cid or cid.startswith("tmp"):
                cid = "c_" + uuid.uuid4().hex[:8]
            ph = normalize_phone(data.get("phone", ""))
            src_link = str(data.get("src_link") or "").strip()
            src_chat, msg_id = parse_splus_link(src_link)

            with state_lock:
                cards = get_cards_data()
                existing = next((c for c in cards if c.get("id") == cid), None)
                card_obj = {
                    "id": cid,
                    "name": str(data.get("name") or "").strip(),
                    "type": str(data.get("type") or "forward"),
                    "phone": ph,
                    "src_link": src_link,
                    "msg_id": msg_id,
                    "dest_id": data.get("dest_id") if data.get("dest_id") is not None else src_chat,
                    "dest_title": str(data.get("dest_title") or ""),
                    "rate": float(data.get("rate") or 0.33),
                    "text": str(data.get("text") or ""),
                    "reply": str(data.get("reply") or ""),
                    "running": bool(existing.get("running")) if existing else False,
                    "total": int(existing.get("total") or 0) if existing else 0,
                    "errors": int(existing.get("errors") or 0) if existing else 0,
                    "last_ts": existing.get("last_ts") if existing else None,
                    "created": existing.get("created") if existing else now_ts(),
                }
                cards = [c for c in cards if c.get("id") != cid]
                cards.append(card_obj)
                save_cards_data(cards)

            self._json(200, {"ok": True, "card": card_obj})
            return

        if path in ("/api/card_start", "api/card_start"):
            cid = str(data.get("id") or "").strip()
            cards = get_cards_data()
            if not any(c.get("id") == cid for c in cards):
                self._json(404, {"ok": False, "error": "کارت یافت نشد."})
                return
            start_card_worker(cid)
            updated = next((c for c in get_cards_data() if c.get("id") == cid), {})
            self._json(200, {"ok": True, "card": updated})
            return

        if path in ("/api/card_stop", "api/card_stop"):
            cid = str(data.get("id") or "").strip()
            stop_card_worker(cid)
            updated = next((c for c in get_cards_data() if c.get("id") == cid), {})
            self._json(200, {"ok": True, "card": updated})
            return

        if path in ("/api/card_delete", "api/card_delete"):
            cid = str(data.get("id") or "").strip()
            stop_card_worker(cid)
            with state_lock:
                cards = [c for c in get_cards_data() if c.get("id") != cid]
                save_cards_data(cards)
            self._json(200, {"ok": True})
            return

        self._json(404, {"ok": False, "error": "Endpoint not found"})


def main():
    hydrate_on_boot()
    host = "0.0.0.0"
    port = int(os.environ.get("PORT", "3000"))
    srv = ThreadingHTTPServer((host, port), FonexServerHandler)
    print(f"FonexServer listening on http://{host}:{port} (DATA_DIR={DATA_DIR})", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()
