"""
Prueba de envío a Telegram Bot API (mismas variables que el gateway).
Uso: desde la raíz del repo o desde edge_gateway:
  python telegram_send_test.py
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

_EDGE = Path(__file__).resolve().parent
load_dotenv(_EDGE / ".env")


def _post(method: str, params: dict) -> dict | None:
    token = (os.getenv("TELEGRAM_BOT_TOKEN") or "").strip()
    if not token:
        return None
    data = urllib.parse.urlencode(params, doseq=True).encode("utf-8")
    url = f"https://api.telegram.org/bot{token}/{method}"
    req = urllib.request.Request(url, data=data, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, OSError, json.JSONDecodeError) as e:
        print(f"Error HTTP/API: {e}", file=sys.stderr)
        return None


def send_message(text: str) -> bool:
    chat_id = (os.getenv("TELEGRAM_CHAT_ID") or "").strip()
    token = (os.getenv("TELEGRAM_BOT_TOKEN") or "").strip()
    if not token or not chat_id:
        print(
            "Configurá TELEGRAM_BOT_TOKEN y TELEGRAM_CHAT_ID en edge_gateway/.env",
            file=sys.stderr,
        )
        return False
    res = _post(
        "sendMessage",
        {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
        },
    )
    if not res:
        return False
    if not res.get("ok"):
        print(f"Telegram respondió ok=false: {res}", file=sys.stderr)
        return False
    return True


def main() -> int:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    ok1 = send_message(f"<b>Prueba 1/2</b>\nConexión Bot API OK.\n<code>{ts}</code>")
    ok2 = send_message(
        f"<b>Prueba 2/2</b>\nSi ves este mensaje, el <code>chat_id</code> es correcto.\n<code>{ts}</code>"
    )
    if ok1 and ok2:
        print("Enviados 2 mensajes de prueba correctamente.")
        return 0
    print("Falló al menos un envío.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
