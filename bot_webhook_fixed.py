# -*- coding: utf-8 -*-
"""Bale Channel Reposter — webhook deployment for Render and Replit."""
import asyncio
import json
import logging
import os
import re
import secrets
import hmac
import tempfile
import time
import mimetypes
from pathlib import Path
from typing import Any

import aiohttp
from aiohttp import web

# Token line intentionally preserved from the supplied source file.
BOT_TOKEN = os.getenv("BALE_BOT_TOKEN", "").strip()
API_BASE = "https://tapi.bale.ai/bot"
SETTINGS_FILE = Path("settings.json")
MAX_DELAY = 10
POLL_TIMEOUT = 30  # Reserved for the optional getUpdates helper.

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("bale-reposter")


def normalize_delay(value: Any) -> int:
    try:
        return max(0, min(MAX_DELAY, int(value)))
    except (TypeError, ValueError):
        return 0


def valid_destination(value: str) -> bool:
    """Accept a public channel username or a numeric chat/channel ID."""
    value = value.strip()
    if re.fullmatch(r"@[A-Za-z0-9_]{5,32}", value):
        return True
    return bool(re.fullmatch(r"-?\d{5,20}", value))


def load_settings() -> dict:
    """Load settings and migrate the old single-user/global format."""
    try:
        if SETTINGS_FILE.exists():
            data = json.loads(SETTINGS_FILE.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                raise ValueError("settings root must be a JSON object")
            if isinstance(data.get("users"), dict):
                # One-time migration: clear destinations inherited from older
                # shared/default-channel versions so every user must opt in.
                if int(data.get("settings_version", 0) or 0) < 2:
                    for user_settings in data["users"].values():
                        if isinstance(user_settings, dict):
                            user_settings["destination"] = ""
                    data["settings_version"] = 2
                data.pop("legacy", None)
                data.pop("destination", None)
                return data
            if "destination" in data or "delay" in data:
                # Discard the old shared channel; each user must register their own.
                log.info("Discarding legacy shared destination; users must set their own channel.")
                return {"users": {}, "settings_version": 2}
    except (OSError, json.JSONDecodeError, ValueError) as exc:
        log.exception("Could not read settings.json: %s", exc)
    return {"users": {}, "settings_version": 2}


def save_settings(settings: dict) -> None:
    """Atomically replace settings.json to reduce corruption risk."""
    SETTINGS_FILE.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(
        prefix=f".{SETTINGS_FILE.name}.", suffix=".tmp", dir=str(SETTINGS_FILE.parent)
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            json.dump(settings, file, ensure_ascii=False, indent=2)
            file.flush()
            os.fsync(file.fileno())
        os.replace(temp_name, SETTINGS_FILE)
    except Exception:
        try:
            os.unlink(temp_name)
        except OSError:
            pass
        raise


class BaleAPI:
    def __init__(self, token: str):
        self.token = token
        self.session: aiohttp.ClientSession | None = None

    async def start(self):
        timeout = aiohttp.ClientTimeout(total=60, connect=20, sock_read=45)
        self.session = aiohttp.ClientSession(timeout=timeout)

    async def close(self):
        if self.session and not self.session.closed:
            await self.session.close()

    def _url(self, method: str) -> str:
        return f"{API_BASE}{self.token}/{method}"

    @staticmethod
    async def _read_json(response: aiohttp.ClientResponse) -> dict:
        try:
            data = await response.json(content_type=None)
        except (aiohttp.ContentTypeError, json.JSONDecodeError, ValueError) as exc:
            body = await response.text()
            raise RuntimeError(f"Bale API returned non-JSON response (HTTP {response.status}): {body[:300]}") from exc
        if response.status >= 400:
            raise RuntimeError(f"Bale HTTP error {response.status}: {str(data)[:300]}")
        if not isinstance(data, dict) or not data.get("ok"):
            description = data.get("description", "Unknown Bale API error") if isinstance(data, dict) else str(data)
            code = data.get("error_code", "?") if isinstance(data, dict) else "?"
            raise RuntimeError(f"Bale API error {code}: {description}")
        return data

    async def call(self, method: str, payload: dict | None = None) -> dict:
        if not self.session:
            raise RuntimeError("HTTP session is not started")
        async with self.session.post(self._url(method), json=payload or {}) as response:
            return await self._read_json(response)

    async def set_webhook(self, url: str) -> dict:
        """Register this HTTPS endpoint with Bale."""
        return await self.call("setWebhook", {"url": url})

    async def get_updates(self, offset: int):
        if not self.session:
            raise RuntimeError("HTTP session is not started")
        async with self.session.get(
            self._url("getUpdates"),
            params={"offset": offset, "timeout": POLL_TIMEOUT},
            timeout=aiohttp.ClientTimeout(total=POLL_TIMEOUT + 15, connect=20),
        ) as response:
            data = await self._read_json(response)
        result = data.get("result", [])
        if not isinstance(result, list):
            raise RuntimeError("Bale getUpdates returned an invalid result")
        return result

    async def send_message(self, chat_id: int, text: str, reply_markup=None):
        payload = {"chat_id": chat_id, "text": text}
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        return await self.call("sendMessage", payload)

    async def edit_message_text(self, chat_id: int, message_id: int, text: str):
        return await self.call("editMessageText", {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": text,
        })

    async def delete_message(self, chat_id: int, message_id: int):
        return await self.call("deleteMessage", {"chat_id": chat_id, "message_id": message_id})

    async def copy_message(self, destination: str, source_chat_id: int, source_message_id: int) -> dict:
        """Copy without forward attribution; used only as final-stage fallback."""
        return await self.call("copyMessage", {
            "chat_id": destination,
            "from_chat_id": source_chat_id,
            "message_id": source_message_id,
        })

    async def get_file(self, file_id: str) -> dict:
        """Return Bale file metadata used by the download stage."""
        result = await self.call("getFile", {"file_id": file_id})
        file_info = result.get("result") or {}
        if not file_info.get("file_path"):
            raise RuntimeError("Bale getFile did not return file_path")
        return file_info

    async def download_file(self, file_id: str, destination: Path) -> dict:
        """Download a Bale file to temporary storage; Bale documents a 20 MB limit."""
        if not self.session:
            raise RuntimeError("HTTP session is not started")
        info = await self.get_file(file_id)
        size = info.get("file_size")
        if size is not None and int(size) > 20 * 1024 * 1024:
            raise RuntimeError("حجم فایل از سقف دانلود اعلام‌شده بله (۲۰ مگابایت) بیشتر است")
        url = f"https://tapi.bale.ai/file/bot{self.token}/{info['file_path']}"
        async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=180, connect=20, sock_read=120)) as response:
            if response.status >= 400:
                body = await response.text()
                raise RuntimeError(f"File download HTTP {response.status}: {body[:200]}")
            actual_size = 0
            with destination.open("wb") as output:
                async for chunk in response.content.iter_chunked(256 * 1024):
                    actual_size += len(chunk)
                    if actual_size > 20 * 1024 * 1024:
                        raise RuntimeError("حجم فایل دانلودشده از ۲۰ مگابایت بیشتر است")
                    output.write(chunk)
        if actual_size == 0:
            raise RuntimeError("فایل دانلودشده خالی است")
        return info

    async def send_uploaded_file(self, chat_id: str, method: str, field: str,
                                 file_path: Path, caption: str = "") -> dict:
        """Upload a locally staged file using Bale multipart/form-data."""
        if not self.session:
            raise RuntimeError("HTTP session is not started")
        mime = mimetypes.guess_type(file_path.name)[0] or "application/octet-stream"
        form = aiohttp.FormData()
        form.add_field("chat_id", str(chat_id))
        if caption:
            form.add_field("caption", caption)
        with file_path.open("rb") as media_file:
            form.add_field(field, media_file, filename=file_path.name, content_type=mime)
            async with self.session.post(
                self._url(method), data=form,
                timeout=aiohttp.ClientTimeout(total=240, connect=20, sock_read=180),
            ) as response:
                return await self._read_json(response)

    async def send_contact(self, chat_id: str, contact: dict) -> dict:
        payload = {"chat_id": chat_id}
        for key in ("phone_number", "first_name", "last_name", "vcard"):
            if key in contact:
                payload[key] = contact[key]
        return await self.call("sendContact", payload)

    async def send_location(self, chat_id: str, location: dict) -> dict:
        return await self.call("sendLocation", {
            "chat_id": chat_id,
            "latitude": location["latitude"],
            "longitude": location["longitude"],
        })

    async def answer_callback(self, callback_id: str, text: str = ""):
        if not callback_id:
            return
        payload = {"callback_query_id": callback_id}
        if text:
            payload["text"] = text
        try:
            await self.call("answerCallbackQuery", payload)
        except Exception:
            log.debug("Could not answer callback", exc_info=True)


class Reposter:
    def __init__(self):
        self.api = BaleAPI(BOT_TOKEN)
        self.data = load_settings()
        self.data.setdefault("users", {})
        self.data["settings_version"] = 2
        # Persist the one-time destination reset immediately.
        save_settings(self.data)
        self.offset = 0
        self.menu_messages: dict[tuple[int, int], int] = {}
        # Conversation state is per user AND chat, avoiding cross-chat collisions.
        self.waiting_for_destination: set[tuple[int, int]] = set()
        # Batch incoming messages until the user has been quiet for six seconds.
        # Ready batches are processed FIFO by one worker per user.
        # All state is in memory; a service restart clears pending batches.
        self.pending_batches: dict[int, list[dict]] = {}
        self.batch_timers: dict[int, asyncio.Task] = {}
        self.batch_queues: dict[int, asyncio.Queue] = {}
        self.batch_workers: dict[int, asyncio.Task] = {}
        self.batch_locks: dict[int, asyncio.Lock] = {}
        self.batch_wait_seconds = 6
        self.batch_limit = 2000
        # A trailing ampersand can accidentally be included when a secret is pasted
        # into Render. Normalize it so the registered route and incoming path match.
        self.webhook_secret = os.getenv("WEBHOOK_SECRET", "").strip().rstrip("&") or secrets.token_urlsafe(32)
        self.seen_updates: set[int] = set()

    def user_settings(self, user_id: int) -> dict:
        key = str(user_id)
        users = self.data.setdefault("users", {})
        if key not in users or not isinstance(users[key], dict):
            users[key] = {"destination": "", "delay": 0}
            save_settings(self.data)
        settings = users[key]
        destination = settings.get("destination", "")
        if not isinstance(destination, str) or not valid_destination(destination):
            destination = ""
        settings["destination"] = destination
        settings["delay"] = normalize_delay(settings.get("delay", 0))
        return settings

    @staticmethod
    def keyboard(rows):
        return {"inline_keyboard": rows}

    def main_keyboard(self):
        return self.keyboard([[
            {"text": "⚙️ تنظیمات", "callback_data": "settings"},
            {"text": "📋 راهنما", "callback_data": "help"},
        ]])

    def settings_keyboard(self):
        return self.keyboard([
            [{"text": "تغییر کانال مقصد", "callback_data": "setdest"}],
            [{"text": "تنظیم سرعت ارسال", "callback_data": "speed"}],
            [{"text": "نمایش تنظیمات فعلی", "callback_data": "show"}],
            [{"text": "🔙 برگشت", "callback_data": "home"}],
        ])

    async def _safe_delete(self, chat_id: int, message_id: int | None):
        if not message_id:
            return
        try:
            await self.api.delete_message(chat_id, message_id)
        except Exception:
            log.debug("Could not delete message %s", message_id, exc_info=True)

    async def remove_menu(self, chat_id: int, user_id: int):
        old_id = self.menu_messages.pop((chat_id, user_id), None)
        await self._safe_delete(chat_id, old_id)

    async def show_menu(self, chat_id: int, user_id: int, text: str, keyboard):
        await self.remove_menu(chat_id, user_id)
        result = await self.api.send_message(chat_id, text, keyboard)
        message_id = result.get("result", {}).get("message_id")
        if message_id:
            self.menu_messages[(chat_id, user_id)] = message_id

    async def replace_menu(self, chat_id: int, user_id: int, old_message_id: int, text: str, keyboard):
        key = (chat_id, user_id)
        await self._safe_delete(chat_id, old_message_id)
        if self.menu_messages.get(key) == old_message_id:
            self.menu_messages.pop(key, None)
        result = await self.api.send_message(chat_id, text, keyboard)
        new_id = result.get("result", {}).get("message_id")
        if new_id:
            self.menu_messages[key] = new_id

    async def handle_start(self, message: dict):
        chat_id = message.get("chat", {}).get("id")
        user = message.get("from", {})
        user_id = user.get("id")
        if chat_id is None or user_id is None:
            return
        name = " ".join(
            part.strip() for part in (user.get("first_name") or "", user.get("last_name") or "") if part.strip()
        ) or "کاربر عزیز"
        self.user_settings(int(user_id))
        self.waiting_for_destination.discard((int(chat_id), int(user_id)))
        welcome = (
            f"درود {name} گرامی، خوش اومدی!\n\n"
            "برای انتشار، ویدیو، آهنگ، لینک، فایل و پیام موردنظرت را "
            "برای ربات بفرست یا به پیام موردنظر ریپلای کن.\n"
            "ابتدا کانال مقصد خودتان را از تنظیمات ثبت کنید؛ پیام‌ها را بفرستید. ۶ ثانیه پس از آخرین پیام، ربات پیام‌ها را آماده و فایل‌ها را دانلود می‌کند و سپس همه را به‌ترتیب منتشر می‌کند. تمام مراحل در یک پیام وضعیت قابل‌ویرایش نمایش داده می‌شوند."
        )
        await self.show_menu(chat_id, int(user_id), welcome, self.main_keyboard())

    async def handle_callback(self, query: dict):
        callback_id = query.get("id", "")
        user_id = query.get("from", {}).get("id")
        message = query.get("message") or {}
        chat_id = message.get("chat", {}).get("id")
        message_id = message.get("message_id")
        data = query.get("data", "")
        if user_id is None or chat_id is None or message_id is None:
            await self.api.answer_callback(callback_id)
            return
        user_id, chat_id = int(user_id), int(chat_id)
        await self.api.answer_callback(callback_id)
        settings = self.user_settings(user_id)
        state_key = (chat_id, user_id)

        if data == "help":
            self.waiting_for_destination.discard(state_key)
            await self.replace_menu(chat_id, user_id, message_id,
                "راهنمای استفاده\n\n"
                "۱- در تنظیمات، کانال مقصد خود را ثبت کنید.\n"
                "۲- ربات را در کانال مقصد مدیر کنید و اجازه انتشار پیام بدهید.\n"
                "۳- پیام یا رسانه را برای ربات بفرستید؛ برای کپی پیام قبلی، روی آن ریپلای کنید.\n\n"
                "نکته: ربات ابتدا همه پیام‌ها را آماده و رسانه‌ها را دانلود می‌کند؛ سپس در مرحله نهایی، پیام‌ها را به‌ترتیب در مقصد آپلود/ارسال می‌کند. فوروارد انجام نمی‌شود؛ اگر دانلود نشد، در مرحله نهایی فقط کپی بدون نام مبدأ امتحان می‌شود. تمام مراحل و درصد پیشرفت در یک پیام وضعیت ویرایش می‌شوند. پس از آخرین پیام، ۶ ثانیه مکث می‌شود. فایل‌های موقت پس از پایان کار پاک می‌شوند؛ با راه‌اندازی مجدد سرویس، دسته‌های در انتظار پاک می‌شوند.",
                self.keyboard([[{"text": "🔙 برگشت", "callback_data": "home"}]]))
        elif data == "settings":
            self.waiting_for_destination.discard(state_key)
            await self.replace_menu(chat_id, user_id, message_id,
                f"تنظیمات اختصاصی شما\n\nکانال مقصد: {settings['destination'] or 'هنوز ثبت نشده'}\nفاصله ارسال: {settings['delay']} ثانیه",
                self.settings_keyboard())
        elif data == "home":
            self.waiting_for_destination.discard(state_key)
            await self.replace_menu(chat_id, user_id, message_id,
                "منوی اصلی\n\nمحتوای موردنظرت را برای انتشار به ربات بفرست.", self.main_keyboard())
        elif data == "setdest":
            self.waiting_for_destination.add(state_key)
            await self.replace_menu(chat_id, user_id, message_id,
                "آیدی کانال مقصد را بفرست.\nمثال: @MyChannel\n\nبرای لغو، دکمه بازگشت یا دستور /cancel را بزن.",
                self.keyboard([[{"text": "🔙 برگشت", "callback_data": "settings"}]]))
        elif data == "speed":
            self.waiting_for_destination.discard(state_key)
            await self.replace_menu(chat_id, user_id, message_id,
                "سرعت ارسال\n\nفاصله بین ارسال‌های متوالی شما:",
                self.keyboard([
                    [{"text": "فوری (۰ ثانیه)", "callback_data": "delay:0"}],
                    [{"text": "۱ ثانیه", "callback_data": "delay:1"}, {"text": "۳ ثانیه", "callback_data": "delay:3"}],
                    [{"text": "۵ ثانیه", "callback_data": "delay:5"}, {"text": "۱۰ ثانیه", "callback_data": "delay:10"}],
                    [{"text": "🔙 برگشت", "callback_data": "settings"}],
                ]))
        elif data.startswith("delay:"):
            self.waiting_for_destination.discard(state_key)
            try:
                delay = normalize_delay(int(data.split(":", 1)[1]))
            except ValueError:
                log.warning("Invalid delay callback data: %r", data)
                return
            settings["delay"] = delay
            save_settings(self.data)
            await self.replace_menu(chat_id, user_id, message_id,
                f"فاصله ارسال اختصاصی شما روی {delay} ثانیه تنظیم شد.", self.settings_keyboard())
        elif data == "show":
            self.waiting_for_destination.discard(state_key)
            await self.replace_menu(chat_id, user_id, message_id,
                f"تنظیمات اختصاصی شما\n\nکانال مقصد: {settings['destination'] or 'هنوز ثبت نشده'}\n"
                f"فاصله ارسال: {settings['delay']} ثانیه\nحالت انتشار: کپی پیام",
                self.settings_keyboard())
        else:
            log.warning("Unknown callback data: %r", data)

    async def handle_message(self, message: dict):
        chat = message.get("chat", {})
        chat_id = chat.get("id")
        user_id = message.get("from", {}).get("id")
        if chat_id is None or user_id is None:
            return
        chat_id, user_id = int(chat_id), int(user_id)
        state_key = (chat_id, user_id)
        text = message.get("text") or ""
        if not isinstance(text, str):
            text = ""

        command = text.split(maxsplit=1)[0].split("@", 1)[0] if text.startswith("/") else ""
        if command == "/start":
            await self.handle_start(message)
            return
        if command == "/cancel":
            self.waiting_for_destination.discard(state_key)
            await self.show_menu(chat_id, user_id, "عملیات لغو شد.", self.main_keyboard())
            return

        if state_key in self.waiting_for_destination:
            destination = text.strip()
            if not valid_destination(destination):
                await self.api.send_message(chat_id, "آیدی معتبر بفرست؛ مثل @MyChannel یا شناسه عددی کانال.")
                return
            settings = self.user_settings(user_id)
            settings["destination"] = destination
            save_settings(self.data)
            self.waiting_for_destination.discard(state_key)
            await self.show_menu(chat_id, user_id,
                f"کانال مقصد اختصاصی شما ذخیره شد: {destination}", self.settings_keyboard())
            return

        if command:
            await self.api.send_message(chat_id, "از منوی ربات استفاده کن یا محتوای موردنظرت را بفرست.")
            return

        settings = self.user_settings(user_id)
        if not settings.get("destination"):
            await self.api.send_message(
                chat_id,
                "هنوز کانال مقصد اختصاصی‌ات را ثبت نکرده‌ای. از تنظیمات، «تغییر کانال مقصد» را بزن و آیدی کانال خودت را وارد کن."
            )
            return

        source_message = message.get("reply_to_message") or message
        source_message_id = source_message.get("message_id")
        if not source_message_id:
            await self.api.send_message(chat_id, "پیام قابل انتقال پیدا نشد.")
            return

        source_chat_id = source_message.get("chat", {}).get("id", chat_id)
        if not source_message_id or source_chat_id is None:
            await self.api.send_message(chat_id, "پیام قابل انتقال پیدا نشد.")
            return

        # Store the incoming message order separately from the referenced source
        # message ID. This lets a batch be sorted by the order received in the chat.
        job = {
            "chat_id": chat_id,
            "destination": settings["destination"],
            "source_chat_id": int(source_chat_id),
            "source_message_id": int(source_message_id),
            "incoming_message_id": int(message.get("message_id") or source_message_id),
            "media_type": next((
                key for key in (
                    "photo", "video", "audio", "document", "animation",
                    "voice", "video_note", "sticker", "text", "contact",
                    "location", "venue", "poll", "dice"
                ) if key in source_message
            ), "unknown"),
            "source_message": source_message,
            "delay": normalize_delay(settings.get("delay", 0)),
        }

        lock = self.batch_locks.setdefault(user_id, asyncio.Lock())
        async with lock:
            batch = self.pending_batches.setdefault(user_id, [])
            if len(batch) >= self.batch_limit:
                await self.api.send_message(
                    chat_id,
                    f"حداکثر {self.batch_limit} پیام در هر دسته پذیرفته می‌شود؛ این پیام به دسته اضافه نشد."
                )
                return
            batch.append(job)

            old_timer = self.batch_timers.get(user_id)
            if old_timer and not old_timer.done():
                old_timer.cancel()
            self.batch_timers[user_id] = asyncio.create_task(
                self._flush_batch_after_quiet(user_id),
                name=f"bale-batch-debounce-{user_id}",
            )

    async def _flush_batch_after_quiet(self, user_id: int):
        """Move a batch to the ready queue after six seconds without new input."""
        try:
            await asyncio.sleep(self.batch_wait_seconds)
            lock = self.batch_locks.setdefault(user_id, asyncio.Lock())
            async with lock:
                current_task = asyncio.current_task()
                if self.batch_timers.get(user_id) is not current_task:
                    return
                self.batch_timers.pop(user_id, None)
                batch = self.pending_batches.pop(user_id, [])
                if not batch:
                    return

                # Incoming message IDs are monotonic within the user's chat.
                batch.sort(key=lambda item: item["incoming_message_id"])
                ready_queue = self.batch_queues.setdefault(user_id, asyncio.Queue())
                ready_queue.put_nowait(batch)

                worker = self.batch_workers.get(user_id)
                if worker is None or worker.done():
                    self.batch_workers[user_id] = asyncio.create_task(
                        self._run_batch_worker(user_id),
                        name=f"bale-batch-worker-{user_id}",
                    )
        except asyncio.CancelledError:
            return
        except Exception:
            log.exception("Could not finalize pending batch for user %s", user_id)

    async def _run_batch_worker(self, user_id: int):
        """Process each ready batch sequentially; never overlap batches per user."""
        ready_queue = self.batch_queues[user_id]
        while True:
            batch = await ready_queue.get()
            try:
                await self._process_batch(user_id, batch)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Unexpected batch processing error for user %s", user_id)
            finally:
                ready_queue.task_done()

    @staticmethod
    def _format_elapsed(seconds: float) -> str:
        total = max(0, int(seconds))
        hours, remainder = divmod(total, 3600)
        minutes, secs = divmod(remainder, 60)
        return f"{hours:02d}:{minutes:02d}:{secs:02d}"

    @staticmethod
    def _batch_status_text(total: int, done: int, succeeded: int,
                           failed: list[tuple[int, str]], elapsed: float,
                           stage: str, finished: bool = False) -> str:
        percent = 100 if total == 0 else int(done * 100 / total)
        state = "✅ عملیات دسته کامل شد" if finished else "⏳ پردازش دسته در حال انجام است"
        lines = [
            state,
            f"🔄 مرحله: {stage}",
            f"⏱ زمان: {Reposter._format_elapsed(elapsed)}",
            f"📊 پیشرفت مرحله جاری: {percent}%",
            f"📨 تعداد پیام‌ها: {total}",
            f"✅ منتشرشده: {succeeded}",
            f"❌ ناموفق: {len(failed)}",
        ]
        if failed:
            lines.extend(["", "موارد ناموفق 👇"])
            failure_lines = [
                f"پیام {number} (جایگاه مورد انتظار: بعد از پیام {number - 1}): {reason}"
                if number > 1 else f"پیام {number}: {reason}"
                for number, reason in failed
            ]
            for item in failure_lines:
                candidate = "\n".join(lines + [item])
                if len(candidate) > 3600:
                    lines.append(f"... و {len(failure_lines) - failure_lines.index(item)} مورد دیگر (جزئیات در گزارش سرور)")
                    break
                lines.append(item)
        return "\n".join(lines)

    @staticmethod
    def _media_descriptor(message: dict) -> tuple[str | None, str | None, str]:
        """Return (file_id, upload_field, filename) for supported media."""
        for key in ("photo", "video", "audio", "document", "animation", "voice", "video_note", "sticker"):
            if key not in message:
                continue
            item = message[key]
            if key == "photo" and isinstance(item, list):
                item = max(item, key=lambda x: int(x.get("file_size", 0) or 0)) if item else {}
            if not isinstance(item, dict):
                continue
            file_id = item.get("file_id")
            if not file_id:
                continue
            filename = item.get("file_name") or f"media_{message.get('message_id', 'item')}"
            if key == "photo":
                filename += ".jpg" if "." not in filename else ""
            elif key == "video":
                filename += ".mp4" if "." not in filename else ""
            elif key == "audio":
                filename += ".mp3" if "." not in filename else ""
            elif key == "animation":
                filename += ".gif" if "." not in filename else ""
            elif key == "voice":
                filename += ".ogg" if "." not in filename else ""
            elif key == "video_note":
                filename += ".mp4" if "." not in filename else ""
            elif key == "sticker":
                filename += ".webp" if "." not in filename else ""
            return file_id, key, filename
        return None, None, ""

    async def _edit_batch_status(self, chat_id: int, message_id: int | None, text: str):
        if not message_id:
            return
        try:
            await self.api.edit_message_text(chat_id, int(message_id), text)
        except Exception:
            # Keep exactly one status message; never send a replacement.
            log.warning("Could not edit the single batch status message", exc_info=True)

    async def _prepare_text_or_special(self, job: dict, message: dict):
        """Prepare non-file message payloads without publishing anything."""
        media_id, media_field, filename = self._media_descriptor(message)
        job.update({"file_id": media_id, "upload_field": media_field,
                    "temp_file": None, "filename": filename})
        if media_id:
            return
        if message.get("text") is not None:
            job["send_kind"] = "text"
            job["text"] = message.get("text", "")
            return
        if message.get("contact"):
            job["send_kind"] = "contact"
            job["contact"] = message["contact"]
            return
        if message.get("location"):
            job["send_kind"] = "location"
            job["location"] = message["location"]
            return
        if message.get("venue"):
            job["send_kind"] = "text"
            venue = message["venue"]
            job["text"] = f"{venue.get('title', '')}\n{venue.get('address', '')}".strip()
            return
        raise RuntimeError("نوع پیام برای آماده‌سازی پشتیبانی نمی‌شود")

    async def _publish_prepared_job(self, job: dict):
        destination = job["destination"]
        message = job["source_message"]
        if job.get("copy_fallback"):
            return await self.api.copy_message(
                destination, job["source_chat_id"], job["source_message_id"]
            )
        caption = message.get("caption") or ""
        if job.get("temp_file"):
            field = job["upload_field"]
            method = {
                "photo": ("sendPhoto", "photo"),
                "video": ("sendVideo", "video"),
                "audio": ("sendAudio", "audio"),
                "document": ("sendDocument", "document"),
                "animation": ("sendAnimation", "animation"),
                "voice": ("sendVoice", "voice"),
                "video_note": ("sendVideoNote", "video_note"),
                "sticker": ("sendSticker", "sticker"),
            }.get(field)
            if not method:
                raise RuntimeError(f"نوع رسانه پشتیبانی‌نشده: {field}")
            # File name/extension from source is retained for the upload.
            return await self.api.send_uploaded_file(
                destination, method[0], method[1], Path(job["temp_file"]), caption
            )
        kind = job.get("send_kind")
        if kind == "text":
            return await self.api.send_message(destination, job.get("text", ""))
        if kind == "contact":
            return await self.api.send_contact(destination, job["contact"])
        if kind == "location":
            return await self.api.send_location(destination, job["location"])
        raise RuntimeError("پیام آماده‌شده محتوای قابل‌ارسال ندارد")

    async def _process_batch(self, user_id: int, batch: list[dict]):
        """Prepare every item first, then publish the whole batch in input order."""
        total = len(batch)
        if not total:
            return

        status_chat_id = batch[0]["chat_id"]
        started = time.monotonic()
        succeeded = 0
        failed: list[tuple[int, str]] = []
        failed_indexes: set[int] = set()
        status_message_id = None
        stage_names = {
            "stage1": "۱ از ۴ ـ دریافت و آماده‌سازی پیام‌ها",
            "stage2": "۲ از ۴ ـ دانلود فایل‌ها در حافظه موقت",
            "stage3": "۳ از ۴ ـ بررسی فایل‌ها و آماده‌سازی انتشار",
            "stage4": "۴ از ۴ ـ انتشار به‌ترتیب پیام‌های دریافتی",
        }
        try:
            sent = await self.api.send_message(
                status_chat_id,
                self._batch_status_text(total, 0, 0, failed, 0, stage_names["stage1"]),
            )
            status_message_id = sent.get("result", {}).get("message_id")
        except Exception:
            log.exception("Could not create the single batch status message for user %s", user_id)

        # All temporary media is kept in one temporary directory and removed
        # automatically after publication, including on exceptions/cancellation.
        with tempfile.TemporaryDirectory(prefix="bale_batch_") as temp_dir:
            temp_root = Path(temp_dir)

            # Stage 1: parse and prepare metadata only; no message is sent to destination.
            for index, job in enumerate(batch, start=1):
                try:
                    await self._prepare_text_or_special(job, job["source_message"])
                except Exception as exc:
                    job["prepare_error"] = str(exc)[:180]
                    failed.append((index, f"آماده‌سازی: {job['prepare_error']}"))
                    failed_indexes.add(index)
                await self._edit_batch_status(
                    status_chat_id, status_message_id,
                    self._batch_status_text(total, index, succeeded, failed,
                        time.monotonic() - started, stage_names["stage1"]),
                )

            # Stage 2: download every media file before any destination publication.
            for index, job in enumerate(batch, start=1):
                if index not in failed_indexes and job.get("file_id"):
                    try:
                        safe_name = re.sub(r"[^A-Za-z0-9._-]", "_", job.get("filename") or f"item_{index}")
                        target = temp_root / f"{index}_{safe_name}"
                        await self.api.download_file(job["file_id"], target)
                        job["temp_file"] = str(target)
                    except Exception as exc:
                        job["download_error"] = str(exc)[:180]
                        failed.append((index, f"دانلود: {job['download_error']}"))
                        failed_indexes.add(index)
                await self._edit_batch_status(
                    status_chat_id, status_message_id,
                    self._batch_status_text(total, index, succeeded, failed,
                        time.monotonic() - started, stage_names["stage2"]),
                )

            # Stage 3: retry failed downloads once. If local download is still
            # impossible (or the message type is not uploadable), prepare a clean
            # copyMessage fallback for stage 4. Never use forwardMessage.
            for index, job in enumerate(batch, start=1):
                try:
                    if job.get("file_id") and job.get("download_error"):
                        safe_name = re.sub(r"[^A-Za-z0-9._-]", "_", job.get("filename") or f"item_{index}")
                        retry_target = temp_root / f"{index}_retry_{safe_name}"
                        await self.api.download_file(job["file_id"], retry_target)
                        job["temp_file"] = str(retry_target)
                        job.pop("download_error", None)
                        failed = [item for item in failed if item[0] != index]
                        failed_indexes.discard(index)
                    if index not in failed_indexes:
                        if job.get("file_id"):
                            staged = Path(job.get("temp_file") or "")
                            if not staged.is_file() or staged.stat().st_size <= 0:
                                raise RuntimeError("فایل موقت آماده نیست")
                        elif job.get("send_kind") not in ("text", "contact", "location"):
                            raise RuntimeError("محتوای پیام برای انتشار آماده نیست")
                except Exception as exc:
                    job["prepare_error"] = str(exc)[:180]
                    job["copy_fallback"] = True
                    failed = [item for item in failed if item[0] != index]
                    failed_indexes.discard(index)
                if index in failed_indexes and job.get("prepare_error"):
                    job["copy_fallback"] = True
                    failed = [item for item in failed if item[0] != index]
                    failed_indexes.discard(index)
                elif index in failed_indexes and job.get("download_error"):
                    job["copy_fallback"] = True
                    failed = [item for item in failed if item[0] != index]
                    failed_indexes.discard(index)
                await self._edit_batch_status(
                    status_chat_id, status_message_id,
                    self._batch_status_text(total, index, succeeded, failed,
                        time.monotonic() - started, stage_names["stage3"]),
                )

            # Stage 4: only now publish, sequentially in the original incoming order.
            for index, job in enumerate(batch, start=1):
                if index not in failed_indexes:
                    try:
                        await self._publish_prepared_job(job)
                        succeeded += 1
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        failed.append((index, f"انتشار: {str(exc)[:180]}"))
                        failed_indexes.add(index)
                        log.exception("Publish failed for batch item %s/%s (user %s)", index, total, user_id)
                await self._edit_batch_status(
                    status_chat_id, status_message_id,
                    self._batch_status_text(total, index, succeeded, failed,
                        time.monotonic() - started, stage_names["stage4"], finished=(index == total)),
                )
                delay = job.get("delay", 0)
                if delay and index < total:
                    await asyncio.sleep(delay)

        log.info(
            "Batch finished for user %s: total=%s success=%s failed=%s elapsed=%.2fs",
            user_id, total, succeeded, len(failed), time.monotonic() - started,
        )

    async def process_update(self, update: dict):
        """Dispatch one Bale update using the original message/callback handlers."""
        update_id = update.get("update_id")
        if update_id is not None:
            try:
                update_id = int(update_id)
            except (TypeError, ValueError):
                update_id = None
        if update_id is not None:
            if update_id in self.seen_updates:
                return
            self.seen_updates.add(update_id)
            if len(self.seen_updates) > 5000:
                self.seen_updates.pop()

        if "callback_query" in update:
            await self.handle_callback(update["callback_query"])
        elif "message" in update:
            await self.handle_message(update["message"])

    def _create_web_app(self) -> web.Application:
        app = web.Application(client_max_size=2 * 1024 * 1024)

        async def health(_request: web.Request):
            return web.json_response({"status": "ok"})

        async def receive_webhook(request: web.Request):
            # Normalize both sides identically: pasted Render values sometimes
            # accidentally include a trailing ampersand.
            supplied_secret = request.match_info.get("secret", "").strip().rstrip("&")
            if not hmac.compare_digest(supplied_secret, self.webhook_secret):
                return web.Response(status=404, text="Not found")

            try:
                update = await request.json()
            except (json.JSONDecodeError, aiohttp.ContentTypeError, ValueError):
                return web.Response(status=400, text="Invalid JSON")

            if not isinstance(update, dict):
                return web.Response(status=400, text="Invalid update")

            try:
                await self.process_update(update)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Could not process incoming Bale webhook update")
                return web.json_response({"ok": False}, status=500)

            return web.json_response({"ok": True})

        app.router.add_get("/health", health)
        app.router.add_post("/webhook/{secret}", receive_webhook)
        return app

    async def run(self):
        if not BOT_TOKEN:
            raise SystemExit("متغیر محیطی BALE_BOT_TOKEN تنظیم نشده است.")

        public_url = (
            os.getenv("PUBLIC_URL", "").strip()
            or os.getenv("RENDER_EXTERNAL_URL", "").strip()
        )
        if not public_url:
            replit_domains = os.getenv("REPLIT_DOMAINS", "").strip()
            if replit_domains:
                domain = replit_domains.split(",")[0].strip()
                public_url = domain if domain.startswith("http") else f"https://{domain}"

        if not public_url:
            raise SystemExit(
                "آدرس عمومی سرویس مشخص نیست؛ متغیر PUBLIC_URL را با آدرس HTTPS تنظیم کن."
            )

        public_url = public_url.rstrip("/")
        if not public_url.startswith("https://"):
            raise SystemExit("PUBLIC_URL / RENDER_EXTERNAL_URL باید با https:// شروع شود.")
        webhook_url = f"{public_url}/webhook/{self.webhook_secret}"
        host = "0.0.0.0"
        port = int(os.getenv("PORT", "10000"))

        await self.api.start()
        runner = web.AppRunner(self._create_web_app())
        try:
            me = await self.api.call("getMe")
            bot = me.get("result", {})
            bot_name = bot.get("username") or bot.get("first_name", "unknown")
            log.info("Bot connected: %s", bot_name)

            await runner.setup()
            site = web.TCPSite(runner, host, port)
            await site.start()
            log.info("Webhook server listening on %s:%s", host, port)

            result = await self.api.set_webhook(webhook_url)
            log.info("Bale webhook registration response: %s", result.get("ok"))

            await asyncio.Event().wait()
        finally:
            await runner.cleanup()
            await self.api.close()


if __name__ == "__main__":
    try:
        asyncio.run(Reposter().run())
    except KeyboardInterrupt:
        print("ربات متوقف شد.")
