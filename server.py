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

API_VERSION = "fonex-2.0"

state_lock = threading.Lock()
pending_logins = {}
active_clients = {}
card_threads = {}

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


def normalize_phone(raw_phone):
    digits = re.sub(r"\D", "", str(raw_phone or "").strip())
    if digits.startswith("00"):
        digits = digits[2:]
    return digits


def add_activity(text, detail=""):
    ts = now_ts()
    clock = datetime.fromtimestamp(ts).strftime("%H:%M:%S")
    full_text = f"{clock} {text}" + (f" — {detail}" if detail else "")
    print(f"[ACTIVITY] {full_text}", flush=True)
    with state_lock:
        logs = load_json(ACTIVITY_FILE, [])
        logs.insert(0, {"id": uuid.uuid4().hex[:8], "t": ts, "text": full_text})
        logs = logs[:350]
        save_json(ACTIVITY_FILE, logs)


def get_account_label(phone):
    ph = normalize_phone(phone)
    sessions = load_json(SESSIONS_FILE, {})
    acc = sessions.get(ph) or {}
    nm = acc.get("name") or ph
    return f"{nm} (+{ph})"


def is_kicked_error(err):
    msg = str(err or "").lower()
    keywords = (
        "auth_key_unregistered",
        "session_revoked",
        "session_expired",
        "user_deactivated",
        "unauthorized",
        "not authorized",
        "unregistered",
        "logged out",
        "revoked",
        "sessionexpired",
        "authkey",
    )
    return any(k in msg for k in keywords)


def mark_account_kicked(phone, reason=""):
    ph = normalize_phone(phone)
    sessions = load_json(SESSIONS_FILE, {})
    acc = sessions.get(ph)
    if acc:
        if not acc.get("kicked"):
            acc["kicked"] = True
            acc["kicked_at"] = now_ts()
            sessions[ph] = acc
            save_json(SESSIONS_FILE, sessions)
            lbl = f"{acc.get('name') or ph} (+{ph})"
            add_activity(f"🚫 از اکانت اخراج شد — {lbl}", reason or "نشست حساب در سروش پلاس لغو یا منقضی شد")
    with state_lock:
        active_clients.pop(ph, None)
    # متوقف کردن کارت‌های این حساب
    cards = get_cards_data()
    for c in cards:
        if normalize_phone(c.get("phone")) == ph and c.get("running"):
            stop_card_worker(c["id"])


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
    sessions = load_json(SESSIONS_FILE, {})
    acc = sessions.get(phone_clean)
    if not acc or not acc.get("session"):
        raise RuntimeError("حساب متصل نیست.")
    if acc.get("kicked"):
        raise RuntimeError("این حساب از سروش پلاس اخراج شده است.")
    with state_lock:
        if phone_clean in active_clients:
            return active_clients[phone_clean]
    try:
        client = SoroushClient(StringSession(acc["session"]))
        _connect_client(client)
        # بررسی زنده بودن نشست
        me = call_maybe_async(client.get_me)
        if not me:
            mark_account_kicked(phone_clean, "عدم دریافت اطلاعات حساب")
            raise RuntimeError("از اکانت اخراج شد.")
        with state_lock:
            active_clients[phone_clean] = client
        return client
    except Exception as e:
        if is_kicked_error(e):
            mark_account_kicked(phone_clean, str(e))
            raise RuntimeError("از اکانت اخراج شد.")
        raise


def parse_splus_link(link):
    s = str(link or "").strip()
    m = re.search(r"splus\.ir/(?:c/)?(-?\d+)/(\d+)", s)
    if m:
        return int(m.group(1)), int(m.group(2))
    m_user = re.search(r"splus\.ir/([A-Za-z0-9_]+)/(\d+)", s)
    if m_user:
        return m_user.group(1), int(m_user.group(2))
    return None, None


def get_entity_title(ent, fallback=""):
    if ent is None:
        return str(fallback)
    title = (
        getattr(ent, "title", None)
        or " ".join(filter(None, [getattr(ent, "first_name", None), getattr(ent, "last_name", None)]))
        or getattr(ent, "username", None)
    )
    return str(title or fallback)


def serialize_dialog(dlg):
    ent = getattr(dlg, "entity", None)
    did = getattr(dlg, "id", None)
    if did is None and ent is not None:
        did = getattr(ent, "id", None)

    title = (
        getattr(dlg, "name", None)
        or getattr(dlg, "title", None)
        or get_entity_title(ent, str(did))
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


def find_chat_in_dialogs(client, peer_ref):
    """در کل گفتگوهای اکانت می‌گردد و هم entity و هم عنوان گفتگو را برمی‌گرداند."""
    dialogs = call_maybe_async(client.get_dialogs, limit=300) or []
    ref_str = str(peer_ref).strip().lstrip("@").lower()
    ref_clean_num = ref_str.lstrip("-")
    if ref_clean_num.startswith("100") and len(ref_clean_num) > 5:
        ref_clean_num_short = ref_clean_num[3:]
    else:
        ref_clean_num_short = ref_clean_num

    for d in dialogs:
        did = getattr(d, "id", None)
        ent = getattr(d, "entity", None)
        eid = getattr(ent, "id", None)
        uname = str(getattr(ent, "username", "") or "").lower()
        title = (
            getattr(d, "name", None)
            or getattr(d, "title", None)
            or get_entity_title(ent, str(did))
        )

        candidates = {str(did or "").lower(), str(eid or "").lower(), uname}
        num_cands = set()
        for c in list(candidates):
            cl = c.lstrip("-")
            if cl:
                num_cands.add(cl)
                if cl.startswith("100") and len(cl) > 5:
                    num_cands.add(cl[3:])

        if ref_str in candidates or ref_clean_num in num_cands or ref_clean_num_short in num_cands:
            return (ent or did), str(title)

    # اگر در لیست دیالوگ‌ها مستقیم پیدا نشد، تلاش با get_entity
    s = str(peer_ref).strip()
    target = int(s) if s.lstrip("-").isdigit() else s
    ent = call_maybe_async(client.get_entity, target)
    return ent, get_entity_title(ent, str(peer_ref))


def resolve_entity_from_dialogs(client, peer_id):
    ent, _ = find_chat_in_dialogs(client, peer_id)
    return ent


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


def get_interval_seconds(card):
    sec = float(card.get("interval_sec") or 0)
    if sec >= 1:
        return round(sec, 1)
    rate = float(card.get("rate") or 0.33)
    if rate > 0:
        return max(1.0, round(1.0 / rate, 1))
    return 3.0


def card_worker(card_id):
    """
    حلقه تک‌نوبتی دقیق:
    سر هر بازه زمانی (interval_sec)، دقیقاً یک‌بار ارسال پیام یا فوروارد انجام می‌شود
    و تا رسیدن زمان نوبت بعدی صبر می‌کند.
    """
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
            ctype = card.get("type", "send")
            interval = get_interval_seconds(card)
            acc_label = get_account_label(phone)
            dest_label = card.get("dest_title") or str(card.get("dest_id") or "مقصد")

            try:
                client = get_client(phone)
                if ctype == "forward":
                    src_chat, msg_id = parse_splus_link(card.get("src_link", ""))
                    if not src_chat or not msg_id:
                        raise ValueError("لینک پیام منبع نامعتبر است.")
                    dst_raw = card.get("dest_id")
                    if not dst_raw:
                        raise ValueError("مقصد کارت مشخص نیست.")
                    src_ent = resolve_entity_from_dialogs(client, src_chat)
                    dst_ent = resolve_entity_from_dialogs(client, dst_raw)
                    # دقیقاً فقط یک فوروارد در این نوبت
                    call_maybe_async(client.forward_messages, dst_ent, [msg_id], from_peer=src_ent)

                    def _ok_fwd(c):
                        c["total"] = int(c.get("total") or 0) + 1
                        c["last_ts"] = now_ts()

                    update_card_state(card_id, _ok_fwd)
                    add_activity(
                        f"⇄ فوروارد انجام شد — کارت «{card.get('name') or dest_label}»",
                        f"حساب: {acc_label} | مقصد: {dest_label} | پیام #{msg_id} از {card.get('src_title') or src_chat} | هر {interval} ثانیه"
                    )

                elif ctype == "send":
                    dst_raw = card.get("dest_id")
                    txt = str(card.get("text") or "")
                    if not dst_raw or not txt:
                        raise ValueError("مقصد یا متن پیام خالی است.")
                    dst_ent = resolve_entity_from_dialogs(client, dst_raw)
                    # دقیقاً فقط یک ارسال پیام در این نوبت
                    call_maybe_async(client.send_message, dst_ent, txt)

                    def _ok_snd(c):
                        c["total"] = int(c.get("total") or 0) + 1
                        c["last_ts"] = now_ts()

                    update_card_state(card_id, _ok_snd)
                    short_txt = txt if len(txt) <= 35 else txt[:35] + "…"
                    add_activity(
                        f"✉ ارسال پیام انجام شد — کارت «{card.get('name') or dest_label}»",
                        f"حساب: {acc_label} | مقصد: {dest_label} | متن: «{short_txt}» | هر {interval} ثانیه"
                    )
                else:
                    raise ValueError("نوع کار نامعتبر است.")

            except Exception as e:
                if is_kicked_error(e):
                    mark_account_kicked(phone, str(e))
                    break
                update_card_state(card_id, lambda c: c.update({
                    "errors": int(c.get("errors") or 0) + 1,
                    "last_ts": now_ts(),
                }))
                add_activity(
                    f"⚠ خطا در اجرا — کارت «{card.get('name') or dest_label}»",
                    f"حساب: {acc_label} | مقصد: {dest_label} | نوع: {'فوروارد' if ctype == 'forward' else 'ارسال پیام'} | خطا: {e}"
                )

            # انتظار دقیق به اندازه ثانیه تنظیم‌شده قبل از اجرای تک‌پیام بعدی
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
    updated = update_card_state(card_id, lambda c: c.update({"running": True}))
    if updated:
        acc_label = get_account_label(updated.get("phone"))
        dest_label = updated.get("dest_title") or str(updated.get("dest_id") or "")
        sec = get_interval_seconds(updated)
        kind_fa = "فوروارد" if updated.get("type") == "forward" else "ارسال پیام"
        add_activity(
            f"▶ شروع کار — کارت «{updated.get('name') or dest_label}»",
            f"حساب: {acc_label} | مقصد: {dest_label} | قابلیت: {kind_fa} | سرعت: هر {sec} ثانیه"
        )
    th.start()


def stop_card_worker(card_id):
    with state_lock:
        info = card_threads.get(card_id)
        if info:
            info["stop"].set()
    updated = update_card_state(card_id, lambda c: c.update({"running": False}))
    if updated:
        acc_label = get_account_label(updated.get("phone"))
        dest_label = updated.get("dest_title") or str(updated.get("dest_id") or "")
        add_activity(
            f"■ توقف کار — کارت «{updated.get('name') or dest_label}»",
            f"حساب: {acc_label} | مقصد: {dest_label}"
        )


def hydrate_on_boot():
    sessions = load_json(SESSIONS_FILE, {})
    for ph, acc in list(sessions.items()):
        if isinstance(acc, dict) and acc.get("session") and not acc.get("kicked"):
            try:
                c = SoroushClient(StringSession(acc["session"]))
                _connect_client(c)
                me = call_maybe_async(c.get_me)
                if not me:
                    mark_account_kicked(ph, "عدم اعتبار نشست هنگام راه‌اندازی")
                else:
                    with state_lock:
                        active_clients[normalize_phone(ph)] = c
            except Exception as e:
                if is_kicked_error(e):
                    mark_account_kicked(ph, str(e))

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
                    "kicked": bool(acc.get("kicked", False)),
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
                raw_dlgs = call_maybe_async(client.get_dialogs, limit=300)
                dlgs = [serialize_dialog(d) for d in (raw_dlgs or [])]
                self._json(200, {"ok": True, "dialogs": dlgs})
            except Exception as e:
                if is_kicked_error(e):
                    mark_account_kicked(ph, str(e))
                self._json(500, {"ok": False, "error": str(e)})
            return

        if path in ("/api/cards", "api/cards"):
            self._json(200, {"ok": True, "cards": get_cards_data()})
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
            ph = normalize_phone(data.get("phone", ""))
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
                add_activity(f"📲 درخواست کد تایید — +{ph}")
                self._json(200, {"ok": True, "phone": ph, "phone_code_hash": code_hash})
            except Exception as e:
                add_activity(f"⚠ خطای ارسال کد — +{ph}", str(e))
                self._json(500, {"ok": False, "error": str(e)})
            return

        if path in ("/api/verify", "api/verify"):
            ph = normalize_phone(data.get("phone", ""))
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
                full_name = (
                    " ".join(filter(None, [getattr(me, "first_name", ""), getattr(me, "last_name", "")])).strip()
                    or getattr(me, "username", "")
                    or ph
                )

                sessions = load_json(SESSIONS_FILE, {})
                sessions[ph] = {
                    "phone": ph,
                    "name": full_name,
                    "username": getattr(me, "username", "") or "",
                    "session": sess_str,
                    "kicked": False,
                }
                save_json(SESSIONS_FILE, sessions)

                with state_lock:
                    pending_logins.pop(ph, None)
                    active_clients[ph] = client

                add_activity(f"✅ ورود حساب — {full_name} (+{ph})")
                self._json(200, {"ok": True, "phone": ph, "name": full_name})
            except Exception as e:
                add_activity(f"⚠ خطای ورود — +{ph}", str(e))
                self._json(400, {"ok": False, "error": str(e)})
            return

        if path in ("/api/remove_account", "api/remove_account"):
            ph = normalize_phone(data.get("phone", ""))
            # متوقف و حذف کارت‌های مربوط به این حساب
            cards = get_cards_data()
            for c in cards:
                if normalize_phone(c.get("phone")) == ph:
                    stop_card_worker(c["id"])
            with state_lock:
                remaining_cards = [c for c in get_cards_data() if normalize_phone(c.get("phone")) != ph]
                save_cards_data(remaining_cards)

            sessions = load_json(SESSIONS_FILE, {})
            acc = sessions.pop(ph, None)
            save_json(SESSIONS_FILE, sessions)

            with state_lock:
                cli = active_clients.pop(ph, None)
            if cli and hasattr(cli, "disconnect"):
                try:
                    call_maybe_async(cli.disconnect)
                except Exception:
                    pass

            lbl = f"{(acc or {}).get('name') or ph} (+{ph})"
            add_activity(f"🗑 حذف کامل حساب از پنل — {lbl}")
            self._json(200, {"ok": True, "phone": ph})
            return

        if path in ("/api/resolve_link", "api/resolve_link"):
            ph = normalize_phone(data.get("phone", ""))
            link = str(data.get("link") or "").strip()
            src_chat, msg_id = parse_splus_link(link)
            if not src_chat or not msg_id:
                self._json(400, {"ok": False, "error": "لینک پیام اشتباه است."})
                return
            try:
                client = get_client(ph)
                ent, chat_title = find_chat_in_dialogs(client, src_chat)
                msgs = call_maybe_async(client.get_messages, ent, ids=msg_id)
                m = msgs[0] if isinstance(msgs, list) and msgs else (msgs if not isinstance(msgs, list) else None)
                if not m:
                    self._json(404, {"ok": False, "error": "پیامی با این شناسه در گفتگو پیدا نشد (لینک اشتباه است)."})
                    return
                self._json(200, {
                    "ok": True,
                    "verified": True,
                    "msg": {
                        "id": msg_id,
                        "chat_id": str(src_chat),
                        "chat_title": chat_title or str(src_chat),
                    },
                })
            except Exception as e:
                if is_kicked_error(e):
                    mark_account_kicked(ph, str(e))
                self._json(400, {"ok": False, "error": f"لینک اشتباه است یا دسترسی وجود ندارد: {e}"})
            return

        if path in ("/api/card_save", "api/card_save"):
            cid = str(data.get("id") or "").strip()
            is_new = (not cid) or cid.startswith("tmp")
            if is_new:
                cid = "c_" + uuid.uuid4().hex[:8]

            ph = normalize_phone(data.get("phone", ""))
            ctype = str(data.get("type") or "send")
            if ctype not in ("send", "forward"):
                ctype = "send"

            src_link = str(data.get("src_link") or "").strip()
            src_chat, msg_id = parse_splus_link(src_link)
            src_title = str(data.get("src_title") or "").strip()

            # اگر کارت فوروارد است و لینک داده شده، خودکار مبدا را در اکانت پیدا و تایید کن
            if ctype == "forward" and src_chat and msg_id and ph:
                try:
                    client = get_client(ph)
                    ent, found_title = find_chat_in_dialogs(client, src_chat)
                    msgs = call_maybe_async(client.get_messages, ent, ids=msg_id)
                    m = msgs[0] if isinstance(msgs, list) and msgs else (msgs if not isinstance(msgs, list) else None)
                    if not m:
                        self._json(400, {"ok": False, "error": "لینک پیام اشتباه است یا پیام پیدا نشد."})
                        return
                    src_title = found_title or src_title or str(src_chat)
                except Exception as e:
                    if is_kicked_error(e):
                        mark_account_kicked(ph, str(e))
                    self._json(400, {"ok": False, "error": f"لینک پیام اشتباه است: {e}"})
                    return

            interval_sec = max(1.0, round(float(data.get("interval_sec") or 3.0), 1))
            dest_id = data.get("dest_id")
            dest_title = str(data.get("dest_title") or "").strip()
            name = str(data.get("name") or dest_title or "").strip()
            text_val = str(data.get("text") or "")

            changes = []
            with state_lock:
                cards = get_cards_data()
                existing = next((c for c in cards if c.get("id") == cid), None)

                if existing:
                    if str(existing.get("name") or "") != name:
                        changes.append(f"نام کارت به «{name}»")
                    if str(existing.get("type") or "") != ctype:
                        changes.append(f"قابلیت به «{'فوروارد' if ctype == 'forward' else 'ارسال پیام'}»")
                    if round(float(existing.get("interval_sec") or 3.0), 1) != interval_sec:
                        changes.append(f"سرعت به هر {interval_sec} ثانیه")
                    if ctype == "send" and str(existing.get("text") or "") != text_val:
                        changes.append("متن ارسال پیام")
                    if ctype == "forward" and str(existing.get("src_link") or "") != src_link:
                        changes.append(f"لینک پیام فوروارد (پیام #{msg_id} از {src_title})")

                card_obj = {
                    "id": cid,
                    "name": name,
                    "type": ctype,
                    "phone": ph,
                    "src_link": src_link,
                    "src_title": src_title,
                    "msg_id": msg_id,
                    "dest_id": dest_id if dest_id is not None else (existing.get("dest_id") if existing else None),
                    "dest_title": dest_title or (existing.get("dest_title") if existing else ""),
                    "interval_sec": interval_sec,
                    "text": text_val,
                    "running": bool(existing.get("running")) if existing else False,
                    "total": int(existing.get("total") or 0) if existing else 0,
                    "errors": int(existing.get("errors") or 0) if existing else 0,
                    "last_ts": existing.get("last_ts") if existing else None,
                    "created": existing.get("created") if existing else now_ts(),
                }
                cards = [c for c in cards if c.get("id") != cid]
                cards.append(card_obj)
                save_cards_data(cards)

            acc_label = get_account_label(ph)
            kind_fa = "فوروارد" if ctype == "forward" else "ارسال پیام"
            if existing:
                change_summary = "، ".join(changes) if changes else "بدون تغییر جدید"
                add_activity(
                    f"💾 اعمال تغییرات — کارت «{name}»",
                    f"تغییر یافت: {change_summary} | حساب: {acc_label} | مقصد: {card_obj['dest_title']}"
                )
            else:
                change_summary = f"ثبت اولیه ({kind_fa}، هر {interval_sec} ثانیه)"
                add_activity(
                    f"➕ کارت جدید ذخیره شد — «{name}»",
                    f"حساب: {acc_label} | مقصد: {card_obj['dest_title']} | {change_summary}"
                )

            self._json(200, {
                "ok": True,
                "card": card_obj,
                "changes": changes,
                "change_summary": change_summary,
            })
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
            cards = get_cards_data()
            target = next((c for c in cards if c.get("id") == cid), None)
            stop_card_worker(cid)
            with state_lock:
                cards = [c for c in get_cards_data() if c.get("id") != cid]
                save_cards_data(cards)
            if target:
                acc_label = get_account_label(target.get("phone"))
                add_activity(
                    f"🗑 حذف کارت — «{target.get('name') or target.get('dest_title') or cid}»",
                    f"حساب: {acc_label} | مقصد: {target.get('dest_title') or ''}"
                )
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
