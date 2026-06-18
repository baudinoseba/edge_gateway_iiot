"""
Hilo daemon: long-polling getUpdates para callback_query (ACK en Telegram).
"""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from queue import Empty, Queue
from typing import Any, Callable


@dataclass
class TelegramCallbackEvent:
    callback_id: str
    data: str
    chat_id: int
    message_id: int
    user_first: str
    user_username: str | None


class TelegramUpdatesPoller:
    def __init__(self, token: str, event_queue: Queue[TelegramCallbackEvent]):
        self._token = token.strip()
        self._queue = event_queue
        self._offset = 0
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if not self._token:
            return
        self._thread = threading.Thread(target=self._run, name="telegram_getUpdates", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def _get_updates(self) -> None:
        params = {
            "timeout": "30",
            "offset": str(self._offset),
            "allowed_updates": json.dumps(["callback_query"]),
        }
        data = urllib.parse.urlencode(params).encode("utf-8")
        url = f"https://api.telegram.org/bot{self._token}/getUpdates"
        req = urllib.request.Request(url, data=data, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=45) as resp:
                raw = resp.read().decode("utf-8")
                body = json.loads(raw)
        except (urllib.error.URLError, OSError, json.JSONDecodeError):
            return
        if not body.get("ok"):
            return
        for u in body.get("result") or []:
            self._offset = int(u.get("update_id", 0)) + 1
            cq = u.get("callback_query")
            if not cq:
                continue
            data_s = str(cq.get("data") or "")
            cqb = cq.get("from") or {}
            first = str(cqb.get("first_name") or cqb.get("username") or "operador")
            uname = cqb.get("username")
            msg = cq.get("message") or {}
            chat = msg.get("chat") or {}
            mid = msg.get("message_id")
            chat_id = chat.get("id")
            if chat_id is None or mid is None:
                continue
            ev = TelegramCallbackEvent(
                callback_id=str(cq.get("id", "")),
                data=data_s,
                chat_id=int(chat_id),
                message_id=int(mid),
                user_first=first,
                user_username=str(uname) if uname else None,
            )
            try:
                self._queue.put_nowait(ev)
            except Exception:
                pass

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self._get_updates()
            except Exception:
                pass


def drain_callbacks(
    q: Queue[TelegramCallbackEvent],
    chat_id_allowed: str,
    handler: Callable[[TelegramCallbackEvent], None],
) -> None:
    """Procesa todos los eventos pendientes (hilo principal)."""
    cid = int(chat_id_allowed) if chat_id_allowed.strip() else -1
    while True:
        try:
            ev = q.get_nowait()
        except Empty:
            break
        if ev.chat_id != cid:
            continue
        handler(ev)
