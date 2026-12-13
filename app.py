#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Bale Copy Bot — single-file Termux edition
Requires: Python 3.9+ and requests
"""

import os
import sys
import time
import json
import sqlite3
import logging
import threading
import hmac
from collections import defaultdict
from getpass import getpass

try:
    import requests
    from flask import Flask, request, jsonify
except ImportError:
    print("وابستگی‌ها نصب نیستند. دستور pip install -r requirements.txt را اجرا کن.")
    raise SystemExit(1)

# -------------------- تنظیمات --------------------
API_ROOT = "https://tapi.bale.ai/bot"
DB_FILE = os.getenv("DB_PATH", "bale_copy_bot.sqlite3")
CONFIG_FILE = "bale_copy_bot_config.json"
BATCH_SIZE = 50
DEBOUNCE_SECONDS = 5
POLL_TIMEOUT = 25
MAX_PAIRS = 3
REQUIRED_CHANNEL = "@toktok_downloader"
REQUIRED_CHANNEL_URL = "https://ble.ir/toktok_downloader"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.FileHandler("bale_copy_bot.log", encoding="utf-8"),
              logging.StreamHandler(sys.stdout)]
)
log = logging.getLogger("bale-copy")

http = requests.Session()
# Never commit a bot token. Configure BALE_TOKEN in Render environment variables.
TOKEN = os.getenv("BALE_TOKEN", "").strip()
API_URL = API_ROOT + TOKEN if TOKEN else ""
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()
RENDER_EXTERNAL_URL = os.getenv("RENDER_EXTERNAL_URL", "").rstrip("/")

# هر صف با کلید (user_id, pair_no) مستقل است.
pending = defaultdict(list)
timers = {}
pending_due = {}
queue_locks = defaultdict(threading.Lock)
pending_lock = threading.RLock()

broadcast_pending = defaultdict(list)
broadcast_timers = {}
broadcast_due = {}
broadcast_lock = threading.RLock()
BROADCAST_DEBOUNCE_SECONDS = 6


# -------------------- پایگاه داده --------------------
def connect_db():
    parent = os.path.dirname(os.path.abspath(DB_FILE))
    os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(DB_FILE, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def init_db():
    with connect_db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                lang TEXT NOT NULL DEFAULT '',
                menu_message_id INTEGER,
                state TEXT NOT NULL DEFAULT '',
                selected_pair INTEGER NOT NULL DEFAULT 1
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS pairs (
                user_id INTEGER NOT NULL,
                pair_no INTEGER NOT NULL,
                source TEXT NOT NULL DEFAULT '',
                destination TEXT NOT NULL DEFAULT '',
                auto_mode TEXT NOT NULL DEFAULT 'off',
                PRIMARY KEY (user_id, pair_no)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS webhook_updates (
                update_id INTEGER PRIMARY KEY,
                received_at INTEGER NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS copied (
                source TEXT NOT NULL,
                source_message_id INTEGER NOT NULL,
                destination TEXT NOT NULL,
                copied_at INTEGER NOT NULL,
                PRIMARY KEY (source, source_message_id, destination)
            )
        """)


def get_user(user_id):
    with connect_db() as conn:
        conn.execute("INSERT OR IGNORE INTO users(user_id) VALUES(?)", (user_id,))
        row = conn.execute("SELECT * FROM users WHERE user_id=?", (user_id,)).fetchone()
        return dict(row)


def update_user(user_id, **fields):
    allowed = {"lang", "menu_message_id", "state", "selected_pair"}
    if not fields or not set(fields).issubset(allowed):
        raise ValueError("Invalid user fields")
    sql = ", ".join(f"{key}=?" for key in fields)
    with connect_db() as conn:
        conn.execute(f"UPDATE users SET {sql} WHERE user_id=?",
                     (*fields.values(), user_id))


def get_pair(user_id, pair_no):
    with connect_db() as conn:
        conn.execute("INSERT OR IGNORE INTO pairs(user_id,pair_no) VALUES(?,?)",
                     (user_id, pair_no))
        row = conn.execute(
            "SELECT * FROM pairs WHERE user_id=? AND pair_no=?",
            (user_id, pair_no)
        ).fetchone()
        return dict(row)


def update_pair(user_id, pair_no, **fields):
    allowed = {"source", "destination", "auto_mode"}
    if not fields or not set(fields).issubset(allowed):
        raise ValueError("Invalid pair fields")
    get_pair(user_id, pair_no)
    sql = ", ".join(f"{key}=?" for key in fields)
    with connect_db() as conn:
        conn.execute(
            f"UPDATE pairs SET {sql} WHERE user_id=? AND pair_no=?",
            (*fields.values(), user_id, pair_no)
        )


def already_copied(source, message_id, destination):
    with connect_db() as conn:
        row = conn.execute(
            "SELECT 1 FROM copied WHERE source=? AND source_message_id=? AND destination=?",
            (str(source), int(message_id), str(destination))
        ).fetchone()
        return row is not None


def mark_copied(source, message_id, destination):
    with connect_db() as conn:
        conn.execute(
            "INSERT OR IGNORE INTO copied VALUES(?,?,?,?)",
            (str(source), int(message_id), str(destination), int(time.time()))
        )


# -------------------- ارتباط با API بله --------------------
class BaleAPIError(Exception):
    def __init__(self, message, error_code=None, retry_after=None):
        super().__init__(message)
        self.error_code = error_code
        self.retry_after = retry_after


def api(method, payload=None, timeout=40):
    """Call the official Bale Bot API. Only rate-limit responses are retried."""
    if not TOKEN:
        raise BaleAPIError("توکن تنظیم نشده است.")
    url = f"{API_URL}/{method}"
    payload = payload or {}

    for attempt in range(4):
        try:
            response = http.post(url, json=payload, timeout=timeout)
            try:
                data = response.json()
            except ValueError:
                raise BaleAPIError(f"پاسخ نامعتبر از سرور بله (HTTP {response.status_code})")

            if response.status_code == 429 or data.get("error_code") == 429:
                params = data.get("parameters") or {}
                delay = params.get("retry_after", 2)
                if attempt < 3:
                    time.sleep(max(1, min(int(delay), 30)))
                    continue

            if not response.ok or not data.get("ok"):
                raise BaleAPIError(
                    data.get("description", f"خطای HTTP {response.status_code}"),
                    data.get("error_code"),
                    (data.get("parameters") or {}).get("retry_after")
                )
            return data.get("result")

        except requests.Timeout:
            # For copyMessage, retrying after a timeout could duplicate a message.
            if method == "copyMessage" or attempt == 3:
                raise BaleAPIError("زمان پاسخ API تمام شد؛ برای جلوگیری از ارسال تکراری دوباره‌کاری نشد.")
            time.sleep(1 + attempt)
        except requests.RequestException as exc:
            if method == "copyMessage" or attempt == 3:
                raise BaleAPIError(f"خطای ارتباط: {exc}")
            time.sleep(1 + attempt)

    raise BaleAPIError("درخواست پس از چند تلاش ناموفق بود.")


def send_message(chat_id, text, keyboard=None):
    data = {"chat_id": chat_id, "text": text}
    if keyboard:
        data["reply_markup"] = {"inline_keyboard": keyboard}
    return api("sendMessage", data)


def edit_message(chat_id, message_id, text, keyboard=None):
    data = {"chat_id": chat_id, "message_id": message_id, "text": text}
    if keyboard:
        data["reply_markup"] = {"inline_keyboard": keyboard}
    return api("editMessageText", data)


def delete_message(chat_id, message_id):
    try:
        api("deleteMessage", {"chat_id": chat_id, "message_id": message_id})
    except Exception as exc:
        log.debug("Could not delete old menu message: %s", exc)


def copy_message(source_chat, destination_chat, source_message_id):
    return api("copyMessage", {
        "chat_id": destination_chat,
        "from_chat_id": source_chat,
        "message_id": int(source_message_id)
    })


# -------------------- متن‌ها و منوها --------------------
def tr(lang, fa, en):
    return fa if lang == "fa" else en


def home_keyboard(lang):
    return [
        [
            {"text": tr(lang, "⚙️ تنظیمات", "⚙️ Settings"), "callback_data": "settings"},
            {"text": tr(lang, "📋 راهنما", "📋 Help"), "callback_data": "help"}
        ],
        [{"text": tr(lang, "🚀 شروع کپی", "🚀 Start copying"), "callback_data": "start_copy"}]
    ]


def settings_keyboard(lang):
    return [
        [{"text": tr(lang, "📡 کانال‌های مقصد", "📡 Destination channels"), "callback_data": "pairs"}],
        [{"text": tr(lang, "🌐 تغییر زبان", "🌐 Change language"), "callback_data": "language"}],
        [{"text": tr(lang, "🔙 منوی اصلی", "🔙 Main menu"), "callback_data": "home"}]
    ]


def language_keyboard():
    return [[
        {"text": "🇮🇷 فارسی", "callback_data": "lang_fa"},
        {"text": "🇬🇧 English", "callback_data": "lang_en"}
    ]]


def membership_keyboard():
    return [
        [{"text": "📢 @toktok_downloader", "url": REQUIRED_CHANNEL_URL}],
        [{"text": "✅ تایید عضویت", "callback_data": "verify_membership"}]
    ]


def is_required_channel_member(user_id):
    """Check the user's membership in the required channel via Bale Bot API."""
    try:
        member = api("getChatMember", {
            "chat_id": REQUIRED_CHANNEL,
            "user_id": int(user_id)
        }) or {}
        status = member.get("status", "")
        return status in ("creator", "administrator", "member") or (
            status == "restricted" and bool(member.get("is_member"))
        )
    except Exception as exc:
        log.warning("Required-channel membership check failed for user %s: %s", user_id, exc)
        return False


def show_membership_gate(chat_id, user_id):
    text = "برای استفاده از این بازو باید در کانال های زیر عضو شوید👇"
    return replace_screen(chat_id, user_id, text, membership_keyboard(), state="membership_required")


def welcome_text(lang, first_name):
    first_name = str(first_name or "").strip().lstrip("-–— ").strip()
    if lang == "fa":
        return (
            f"درود 👋 {first_name} به ربات کپی‌کننده بله خوش اومدی! 🔥\n\n"
            "✨ امکانات:\n"
            "• کپی متن و رسانه‌های پشتیبانی‌شده\n"
            "• حداکثر ۳ کانال مقصد\n"
            "• ارسال پیام‌های شما به کانال‌های مقصد\n"
            "• گزارش درصد پیشرفت، موفق و ناموفق\n\n"
            "لذت ببرید🏆🚀"
        )
    return (
        f"Hello 👋 {first_name}, welcome to Bale Copy Bot! 🔥\n\n"
        "✨ Features:\n"
        "• Copy supported text and media\n"
        "• Up to 3 destination channels\n"
        "• Send your messages to destination channels\n"
        "• Progress percentage, successful and failed counts\n\n"
        "Enjoy! 🏆🚀"
    )


def help_text(lang):
    if lang == "fa":
        return (
            "📋 راهنمای ربات\n\n"
            "۱) ربات را به هر کانال مقصد اضافه کن و دسترسی ارسال پیام بده.\n"
            "۲) از تنظیمات، تا ۳ کانال مقصد ثبت کن.\n"
            "۳) «شروع کپی» را بزن؛ سپس هر پیام یا رسانه‌ای برای ربات بفرستی، "
            "به همه کانال‌های مقصد ثبت‌شده کپی می‌شود.\n\n"
            "برای توقف ارسال، دستور /stop را بفرست."
        )
    return (
        "📋 Bot help\n\n"
        "1) Add the bot to each destination channel and grant posting permission.\n"
        "2) Register up to 3 destination channels in Settings.\n"
        "3) Tap Start copying. Then any message or media you send to the bot "
        "will be copied to all configured destination channels.\n\n"
        "Send /stop to stop copying."
    )


def pairs_text(user_id, lang):
    lines = [tr(lang, "📡 کانال‌های مقصد", "📡 Destination channels")]
    for n in range(1, MAX_PAIRS + 1):
        p = get_pair(user_id, n)
        dest = p["destination"] or tr(lang, "تنظیم نشده", "Not set")
        lines.append(f"\n{n}) {tr(lang, 'مقصد', 'Destination')}: {dest}")
    return "\n".join(lines)


def pair_keyboard(lang):
    rows = [
        [{"text": tr(lang, f"تنظیم مقصد {n}", f"Set destination {n}"), "callback_data": f"set_dest_{n}"}]
        for n in range(1, MAX_PAIRS + 1)
    ]
    rows.append([{"text": tr(lang, "🔙 بازگشت", "🔙 Back"), "callback_data": "settings"}])
    return rows


def auto_keyboard(lang):
    rows = [
        [{"text": tr(lang, f"تنظیم کپی خودکار جفت {n}", f"Auto-copy pair {n}"), "callback_data": f"auto_pair_{n}"}]
        for n in range(1, MAX_PAIRS + 1)
    ]
    rows.append([{"text": tr(lang, "🔙 بازگشت", "🔙 Back"), "callback_data": "settings"}])
    return rows


def auto_pair_keyboard(n, lang):
    return [
        [{"text": tr(lang, "فعال‌سازی کپی زنده (آزمایشی)", "Enable live copy (experimental)"), "callback_data": f"auto_on_{n}"}],
        [{"text": tr(lang, "خاموش کردن کپی خودکار", "Turn auto copy off"), "callback_data": f"auto_off_{n}"}],
        [{"text": tr(lang, "📚 راهنمای پیام‌های قدیمی", "📚 Older posts instructions"), "callback_data": f"archive_{n}"}],
        [{"text": tr(lang, "🔙 بازگشت", "🔙 Back"), "callback_data": "auto"}]
    ]


def replace_screen(chat_id, user_id, text, keyboard=None, state=None):
    """Replace the previous menu/status screen without leaving old menus behind."""
    user = get_user(user_id)
    old_id = user.get("menu_message_id")
    if old_id:
        delete_message(chat_id, old_id)
    sent = send_message(chat_id, text, keyboard)
    fields = {"menu_message_id": sent["message_id"]}
    if state is not None:
        fields["state"] = state
    update_user(user_id, **fields)
    return sent


def show_menu(chat_id, user_id, text, keyboard):
    return replace_screen(chat_id, user_id, text, keyboard, state="")


# -------------------- صف و کپی --------------------
def queue_forwarded_post(user_id, chat_id, lang, pair_no, source, source_message_id):
    key = (user_id, pair_no)
    with pending_lock:
        pending[key].append((str(source), int(source_message_id)))
        old_timer = timers.get(key)
        if old_timer:
            old_timer.cancel()
        pending_due[key] = time.monotonic() + DEBOUNCE_SECONDS
        timer = threading.Timer(
            DEBOUNCE_SECONDS, process_pending,
            args=(user_id, chat_id, lang, pair_no)
        )
        timer.daemon = True
        timers[key] = timer
        timer.start()


def update_progress(chat_id, status_id, lang, done, total, success, failed):
    percent = int(done * 100 / total) if total else 100
    remaining = max(total - done, 0)
    text = (
        f"📥 {tr(lang, 'وضعیت کپی', 'Copy progress')}\n\n"
        f"📊 {tr(lang, 'درصد پیشرفت', 'Progress')}: {percent}%\n"
        f"⏳ {tr(lang, 'تعداد باقی‌مانده', 'Remaining')}: {remaining}\n"
        f"✅ {tr(lang, 'موفق', 'Successful')}: {success}\n"
        f"❌ {tr(lang, 'غیرموفق', 'Failed')}: {failed}"
    )
    try:
        edit_message(chat_id, status_id, text)
    except Exception as exc:
        log.warning("Progress edit failed: %s", exc)


def process_pending(user_id, chat_id, lang, pair_no):
    key = (user_id, pair_no)
    # A cancelled timer may already be running. Re-check the last-message deadline.
    with pending_lock:
        due = pending_due.get(key)
        if due is not None and time.monotonic() < due:
            delay = max(0.05, due - time.monotonic())
            timer = threading.Timer(delay, process_pending,
                                    args=(user_id, chat_id, lang, pair_no))
            timer.daemon = True
            timers[key] = timer
            timer.start()
            return

    # Serialize all processing for this user's selected pair.
    with queue_locks[key]:
        with pending_lock:
            items = pending.pop(key, [])
            timers.pop(key, None)
            pending_due.pop(key, None)
        if not items:
            return

        pair = get_pair(user_id, pair_no)
        source_expected = str(pair["source"])
        destination = str(pair["destination"])
        if not source_expected or not destination:
            send_message(chat_id, tr(lang, "ابتدا کانال مبدأ و مقصد را تنظیم کن.", "Set source and destination first."))
            return

        # Ignore accidental messages from a different channel.
        valid_items = [(src, mid) for src, mid in items if src == source_expected]
        rejected = len(items) - len(valid_items)
        if not valid_items:
            send_message(chat_id, tr(lang, "هیچ پیام معتبری از کانال مبدأ ثبت‌شده دریافت نشد.", "No valid posts from the configured source channel were received."))
            return

        # Deduplicate within this batch while preserving order.
        unique = []
        local_seen = set()
        for src, mid in valid_items:
            ident = (src, mid)
            if ident not in local_seen:
                local_seen.add(ident)
                unique.append((src, mid))

        # Chunk into logical batches of at most 50.
        chunks = [unique[i:i + BATCH_SIZE] for i in range(0, len(unique), BATCH_SIZE)]
        total = len(unique)
        try:
            status = send_message(chat_id, tr(lang, "📥 صف کپی شروع شد...", "📥 Copy queue started..."))
            status_id = status["message_id"]
        except Exception as exc:
            log.error("Could not send progress message: %s", exc)
            status_id = None

        success = 0
        failed = rejected
        done = 0

        for chunk_index, chunk in enumerate(chunks):
            for src, mid in chunk:
                if already_copied(src, mid, destination):
                    success += 1
                    done += 1
                    continue
                try:
                    copy_message(src, destination, mid)
                    # Mark only after API confirms success.
                    mark_copied(src, mid, destination)
                    success += 1
                except Exception as exc:
                    failed += 1
                    log.warning("Copy failed source=%s message=%s dest=%s: %s",
                                src, mid, destination, exc)
                done += 1
                if status_id and (done == total or done % 2 == 0):
                    update_progress(chat_id, status_id, lang, done, total, success, failed)
                time.sleep(0.15)
            if chunk_index < len(chunks) - 1:
                time.sleep(1)

        final_text = (
            f"🏁 {tr(lang, 'عملیات تمام شد', 'Copy finished')}\n\n"
            f"✅ {tr(lang, 'موفق', 'Successful')}: {success}\n"
            f"❌ {tr(lang, 'غیرموفق', 'Failed')}: {failed}"
        )
        if status_id:
            try:
                edit_message(chat_id, status_id, final_text)
            except Exception:
                send_message(chat_id, final_text)
        else:
            send_message(chat_id, final_text)


# -------------------- پردازش رویدادها --------------------


def message_kind_and_size(message):
    if message.get("photo"):
        return "photo", int(message["photo"][-1].get("file_size", 0) or 0)
    for field, kind in (
        ("video", "video"), ("audio", "audio"), ("document", "document"),
        ("voice", "voice"), ("video_note", "video_note"),
        ("animation", "animation"), ("sticker", "sticker")
    ):
        item = message.get(field)
        if item:
            return kind, int(item.get("file_size", 0) or 0)
    if message.get("text") or message.get("caption"):
        return "text", 0
    return "other", 0


def human_bytes(value):
    value = float(max(0, value))
    for unit in ("B", "KB", "MB", "GB"):
        if value < 1024 or unit == "GB":
            return f"{value:.1f} {unit}"
        value /= 1024
    return f"{value:.1f} GB"


def enqueue_broadcast_message(user_id, chat_id, lang, message):
    # Queue/timer isolation per user and chat; destinations themselves are stored per user_id.
    key = (int(user_id), int(chat_id))
    kind, size = message_kind_and_size(message)
    item = {
        "chat_id": chat_id,
        "message_id": int(message["message_id"]),
        "kind": kind,
        "size": size
    }
    with broadcast_lock:
        broadcast_pending[key].append(item)
        old_timer = broadcast_timers.get(key)
        if old_timer:
            old_timer.cancel()
        broadcast_due[key] = time.monotonic() + BROADCAST_DEBOUNCE_SECONDS
        timer = threading.Timer(
            BROADCAST_DEBOUNCE_SECONDS,
            process_broadcast_batch,
            args=(user_id, chat_id, lang)
        )
        timer.daemon = True
        broadcast_timers[key] = timer
        timer.start()


def process_broadcast_batch(user_id, chat_id, lang):
    key = (int(user_id), int(chat_id))
    with broadcast_lock:
        due = broadcast_due.get(key)
        if due is not None and time.monotonic() < due:
            timer = threading.Timer(
                max(0.05, due - time.monotonic()),
                process_broadcast_batch,
                args=(user_id, chat_id, lang)
            )
            timer.daemon = True
            broadcast_timers[key] = timer
            timer.start()
            return
        batch = broadcast_pending.pop(key, [])
        broadcast_timers.pop(key, None)
        broadcast_due.pop(key, None)

    if not batch or get_user(user_id).get("state") != "broadcast":
        return

    destinations = []
    for n in range(1, MAX_PAIRS + 1):
        dest = get_pair(user_id, n)["destination"]
        if dest and dest not in destinations:
            destinations.append(dest)
    if not destinations:
        send_message(chat_id, tr(lang, "هیچ کانال مقصدی ثبت نشده است.", "No destination channels are configured."))
        return

    total = len(batch) * len(destinations)
    type_counts = defaultdict(int)
    for item in batch:
        type_counts[item["kind"]] += 1
    total_bytes = sum(item["size"] for item in batch)
    done = success = failed = 0
    media_size_done = 0
    started = time.monotonic()

    fa_names = {
        "text": "متن", "photo": "عکس", "video": "ویدیو", "audio": "آهنگ/صوت",
        "document": "فایل", "voice": "ویس", "video_note": "ویدیوی گرد",
        "animation": "گیف", "sticker": "استیکر", "other": "سایر"
    }
    en_names = {
        "text": "Text", "photo": "Photo", "video": "Video", "audio": "Audio",
        "document": "Files", "voice": "Voice", "video_note": "Video notes",
        "animation": "GIF", "sticker": "Stickers", "other": "Other"
    }
    names = fa_names if lang == "fa" else en_names
    breakdown = ", ".join(f"{names.get(k, k)}: {v}" for k, v in type_counts.items())

    def report():
        elapsed = max(time.monotonic() - started, 0.1)
        speed = done / elapsed
        eta = (total - done) / speed if speed > 0 else 0
        # The API copies server-side; this is source media size metadata, not network upload bytes.
        size_done = media_size_done
        if lang == "fa":
            return (
                "📦 گزارش ارسال پیام‌ها\n\n"
                f"⏳ زمان باقی‌مانده: حدود {int(eta)} ثانیه\n"
                f"⚡ سرعت: {speed:.2f} پیام/ثانیه\n"
                f"🔢 تعداد: {done}/{total} (موفق: {success}، ناموفق: {failed})\n"
                f"📊 نوع پیام‌ها: {breakdown}\n"
                f"📤 حجم رسانه‌های ارسال‌شده: {human_bytes(size_done)} از {human_bytes(total_bytes * len(destinations))}"
            )
        return (
            "📦 Message delivery report\n\n"
            f"⏳ Time remaining: about {int(eta)} sec\n"
            f"⚡ Speed: {speed:.2f} messages/sec\n"
            f"🔢 Count: {done}/{total} (success: {success}, failed: {failed})\n"
            f"📊 Message types: {breakdown}\n"
            f"📤 Media size sent: {human_bytes(size_done)} of {human_bytes(total_bytes * len(destinations))}"
        )

    try:
        status_id = send_message(chat_id, report())["message_id"]
    except Exception:
        status_id = None

    last_update = 0.0
    for item in batch:
        for destination in destinations:
            try:
                copy_message(item["chat_id"], destination, item["message_id"])
                success += 1
                media_size_done += item["size"]
            except Exception as exc:
                failed += 1
                log.warning("Broadcast copy failed user=%s destination=%s: %s", user_id, destination, exc)
            done += 1
            now = time.monotonic()
            if status_id and (done == total or now - last_update >= 1.0):
                try:
                    edit_message(chat_id, status_id, report())
                except Exception as exc:
                    log.debug("Broadcast status update failed: %s", exc)
                last_update = now
            time.sleep(0.12)

    # Remove the live progress report after the batch finishes, then show one final message.
    if status_id:
        delete_message(chat_id, status_id)
    send_message(chat_id, tr(
        lang,
        "✅ با موفقیت به اتمام رسید🕊",
        "✅ Successfully completed 🕊"
    ))


def get_forward_origin(message):
    """Bale's documented forwarded-channel fields."""
    source_chat = message.get("forward_from_chat") or {}
    original_id = message.get("forward_from_message_id")
    if source_chat.get("id") is None or original_id is None:
        return None, None
    return str(source_chat["id"]), int(original_id)


def normalize_chat_input(text):
    value = (text or "").strip()
    if not value:
        return ""
    if value.startswith("https://") or value.startswith("http://"):
        value = value.rstrip("/").split("/")[-1]
    if value.startswith("ble.ir/"):
        value = value.split("/", 1)[1]
    if value and not value.startswith("@") and not value.lstrip("-").isdigit():
        value = "@" + value
    return value


def handle_message(message):
    chat_id = message.get("chat", {}).get("id")
    sender = message.get("from") or {}
    user_id = sender.get("id")
    if chat_id is None or user_id is None:
        return
    user = get_user(user_id)
    lang = user["lang"]
    text = message.get("text", "") or ""

    if not is_required_channel_member(user_id):
        show_membership_gate(chat_id, user_id)
        return

    if text.startswith("/start"):
        first_name = sender.get("first_name") or tr(lang, "دوست من", "friend")
        if user.get("lang") not in ("fa", "en"):
            # Save the language-selection message ID so it can be deleted
            # when the user chooses a language.
            replace_screen(
                chat_id, user_id,
                "زبان را انتخاب کن / Choose your language:",
                language_keyboard(),
                state="choose_language"
            )
        else:
            show_menu(chat_id, user_id, welcome_text(lang, first_name), home_keyboard(lang))
        return

    state = user.get("state", "")

    if state.startswith("set_destination_"):
        pair_no = int(state.rsplit("_", 1)[1])
        value = normalize_chat_input(text)
        if not value:
            send_message(chat_id, tr(lang, "شناسه یا نام کاربری کانال مقصد را بفرست.", "Send the destination channel ID or username."))
            return
        try:
            info = api("getChat", {"chat_id": value})
            if info.get("type") != "channel":
                send_message(chat_id, tr(lang, "این شناسه مربوط به کانال نیست.", "This ID does not belong to a channel."))
                return
            update_pair(user_id, pair_no, destination=str(info["id"]), source="")
            replace_screen(chat_id, user_id, tr(
                lang,
                "✅ کانال مقصد ذخیره شد. ربات را در آن ادمین کن و اجازه ارسال پیام بده.\n\n" + pairs_text(user_id, lang),
                "✅ Destination saved. Make the bot an admin and allow it to post.\n\n" + pairs_text(user_id, lang)
            ), pair_keyboard(lang), state="")
        except Exception as exc:
            log.warning("getChat failed for %s: %s", value, exc)
            send_message(chat_id, tr(lang,
                "کانال پیدا نشد یا ربات به آن دسترسی ندارد. ربات را به کانال اضافه کن و شناسه را بررسی کن.",
                "Channel not found or inaccessible. Add the bot to the channel and check the ID."
            ))
        return

    if text.startswith("/"):
        if text.startswith("/start"):
            first_name = sender.get("first_name") or tr(lang, "دوست من", "friend")
            show_menu(chat_id, user_id, welcome_text(lang, first_name), home_keyboard(lang))
        elif text.startswith("/stop"):
            update_user(user_id, state="")
            with broadcast_lock:
                queue_key = (int(user_id), int(chat_id))
                timer = broadcast_timers.pop(queue_key, None)
                if timer:
                    timer.cancel()
                broadcast_pending.pop(queue_key, None)
                broadcast_due.pop(queue_key, None)
            send_message(chat_id, tr(lang, "حالت ارسال متوقف شد و صف در انتظار لغو شد.", "Copy mode stopped and pending batch cancelled."))
        return

    if state == "broadcast":
        if message.get("message_id") is not None:
            enqueue_broadcast_message(user_id, chat_id, lang, message)
        return

    if text:
        send_message(chat_id, tr(
            lang,
            "برای ارسال پیام‌ها به کانال‌ها، اول «شروع کپی» را بزن.",
            "Tap Start copying first to send your messages to the channels."
        ))


def handle_channel_post(message):
    """Experimental: process only if Bale actually emits channel_post updates."""
    source = message.get("chat", {}).get("id")
    message_id = message.get("message_id")
    if source is None or message_id is None:
        return
    with connect_db() as conn:
        rows = conn.execute(
            "SELECT user_id, pair_no, destination FROM pairs "
            "WHERE source=? AND auto_mode='live' AND destination!=''",
            (str(source),)
        ).fetchall()

    for row in rows:
        destination = str(row["destination"])
        if already_copied(source, message_id, destination):
            continue
        try:
            copy_message(source, destination, message_id)
            mark_copied(source, message_id, destination)
        except Exception as exc:
            log.warning("Experimental live copy failed: %s", exc)


def handle_callback(query):
    user = query.get("from") or {}
    user_id = user.get("id")
    message = query.get("message") or {}
    chat_id = (message.get("chat") or {}).get("id")
    if user_id is None or chat_id is None:
        return

    try:
        api("answerCallbackQuery", {"callback_query_id": query["id"]})
    except Exception:
        pass

    lang = get_user(user_id)["lang"]
    data = query.get("data", "")

    if data == "verify_membership":
        if not is_required_channel_member(user_id):
            show_membership_gate(chat_id, user_id)
            return
        user_data = get_user(user_id)
        if user_data.get("lang") not in ("fa", "en"):
            replace_screen(
                chat_id, user_id,
                "زبان را انتخاب کن / Choose your language:",
                language_keyboard(),
                state="choose_language"
            )
        else:
            first = user.get("first_name") or tr(lang, "دوست من", "friend")
            show_menu(chat_id, user_id, welcome_text(lang, first), home_keyboard(lang))
        return

    if not is_required_channel_member(user_id):
        show_membership_gate(chat_id, user_id)
        return

    if data in ("lang_fa", "lang_en"):
        lang = "fa" if data == "lang_fa" else "en"
        update_user(user_id, lang=lang)
        first = user.get("first_name") or tr(lang, "دوست من", "friend")
        show_menu(chat_id, user_id, welcome_text(lang, first), home_keyboard(lang))

    elif data == "language":
        show_menu(chat_id, user_id, tr(lang, "زبان را انتخاب کن:", "Choose your language:"), language_keyboard())

    elif data == "home":
        first = user.get("first_name") or tr(lang, "دوست من", "friend")
        show_menu(chat_id, user_id, welcome_text(lang, first), home_keyboard(lang))

    elif data == "settings":
        show_menu(chat_id, user_id, tr(lang, "⚙️ تنظیمات ربات", "⚙️ Bot settings"), settings_keyboard(lang))

    elif data == "help":
        show_menu(chat_id, user_id, help_text(lang),
                  [[{"text": tr(lang, "🔙 منوی اصلی", "🔙 Main menu"), "callback_data": "home"}]])

    elif data == "pairs":
        show_menu(chat_id, user_id, pairs_text(user_id, lang), pair_keyboard(lang))

    elif data.startswith("set_dest_"):
        pair_no = int(data.split("_")[2])
        replace_screen(chat_id, user_id, tr(lang,
            "شناسه عددی یا نام کاربری کانال مقصد (مثل @mychannel) را بفرست.",
            "Send the destination channel ID or username (e.g. @mychannel)."
        ), [[{"text": tr(lang, "🔙 بازگشت به کانال‌های مقصد", "🔙 Back to destinations"), "callback_data": "pairs"}]],
           state=f"set_destination_{pair_no}")

    elif data == "start_copy":
        destinations = [
            get_pair(user_id, n)["destination"]
            for n in range(1, MAX_PAIRS + 1)
            if get_pair(user_id, n)["destination"]
        ]
        if not destinations:
            replace_screen(chat_id, user_id, tr(
                lang,
                "اول از تنظیمات حداقل یک کانال مقصد اضافه کن.",
                "First add at least one destination channel in Settings."
            ), [[{"text": tr(lang, "⚙️ تنظیمات", "⚙️ Settings"), "callback_data": "settings"}]])
        else:
            replace_screen(chat_id, user_id, tr(
                lang,
                "✅ حالت ارسال فعال شد. هر پیام یا رسانه‌ای برای ربات بفرستی، به کانال‌های مقصد ثبت‌شده کپی می‌شود. برای توقف /stop را بفرست.",
                "✅ Copy mode is active. Every message or media you send to the bot will be copied to configured destination channels. Send /stop to stop."
            ), [[{"text": tr(lang, "🔙 منوی اصلی", "🔙 Main menu"), "callback_data": "home"}]], state="broadcast")


def load_token():
    """Load credentials from environment; never prompt or persist secrets."""
    global TOKEN, API_URL
    TOKEN = os.getenv("BALE_TOKEN", "").strip()
    if not TOKEN:
        raise RuntimeError("متغیر محیطی BALE_TOKEN تنظیم نشده است.")
    API_URL = API_ROOT + TOKEN



app = Flask(__name__)


def dispatch_update(update):
    """Dispatch one Bale Update using the original message/callback handlers."""
    if "callback_query" in update:
        handle_callback(update["callback_query"])
    elif "message" in update:
        handle_message(update["message"])
    elif "channel_post" in update:
        # Retained from the original experimental channel_post handler.
        handle_channel_post(update["channel_post"])


def process_webhook_update(update):
    """Process webhook delivery once; update_id is persisted to avoid duplicates."""
    update_id = update.get("update_id")
    if update_id is not None:
        try:
            with connect_db() as conn:
                conn.execute(
                    "INSERT INTO webhook_updates(update_id, received_at) VALUES(?, ?)",
                    (int(update_id), int(time.time()))
                )
        except sqlite3.IntegrityError:
            log.info("Duplicate webhook update ignored: %s", update_id)
            return
    try:
        dispatch_update(update)
    except Exception:
        log.exception("Webhook update processing failed: update_id=%s", update_id)


@app.get("/")
def index():
    return jsonify({"service": "Bale Copy Bot", "mode": "webhook", "status": "ok"})


@app.get("/health")
def health():
    return jsonify({"status": "ok"}), 200


@app.post("/bale-webhook/<provided_secret>")
def bale_webhook(provided_secret):
    if not WEBHOOK_SECRET or not hmac.compare_digest(provided_secret, WEBHOOK_SECRET):
        return jsonify({"ok": False, "error": "unauthorized"}), 403
    update = request.get_json(silent=True)
    if not isinstance(update, dict):
        return jsonify({"ok": False, "error": "invalid update"}), 400

    # Acknowledge Bale promptly; processing runs in a background thread.
    worker = threading.Thread(target=process_webhook_update, args=(update,), daemon=True)
    worker.start()
    return jsonify({"ok": True}), 200


def register_webhook():
    """Register the public HTTPS endpoint with Bale when deployed on Render."""
    if not TOKEN:
        log.warning("BALE_TOKEN is not configured; webhook registration skipped.")
        return
    if not WEBHOOK_SECRET:
        log.warning("WEBHOOK_SECRET is not configured; webhook registration skipped.")
        return
    if not RENDER_EXTERNAL_URL:
        log.info("RENDER_EXTERNAL_URL is absent; local mode, webhook registration skipped.")
        return
    webhook_url = f"{RENDER_EXTERNAL_URL}/bale-webhook/{WEBHOOK_SECRET}"
    try:
        result = api("setWebhook", {"url": webhook_url})
        log.info("Bale webhook registration response: %s", result)
    except Exception:
        # Keep the web service available so configuration can be corrected in Render.
        log.exception("Could not register Bale webhook. Check BALE_TOKEN and WEBHOOK_SECRET.")


# Gunicorn imports app.py at startup. Register once per single-worker service.
try:
    init_db()
    load_token()
    register_webhook()
except Exception:
    log.exception("Startup initialization incomplete; check Render environment variables.")


if __name__ == "__main__":
    # Local development only. Production on Render uses Gunicorn: app:app
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "10000")))
