"""
Monitor de alarmas edge: A1–A6, A11 con debounce/latch, ACK por ocurrencia,
Telegram (HTML, inline keyboard en críticas), aviso al despejar, cola y rate limit.
Telemetría extendida para Azure/Grafana: status_alarm_*, status_ack_*, heartbeat.
"""

from __future__ import annotations

import html
import json
import math
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

# Tags Grafana / Azure (valores: -1 suspendido, 0 OK, 1 activo; ACK 0/1)
TAG_ALARM_A1 = "status_alarm_overpressure"
TAG_ALARM_A2 = "status_alarm_dry_run"
TAG_ALARM_A3 = "status_alarm_pump_pressure_mismatch"
TAG_ALARM_A4 = "status_alarm_plc_general"
TAG_ALARM_A5 = "status_alarm_water_quality"
TAG_ALARM_A6 = "status_alarm_high_temperature"
TAG_ALARM_A11 = "status_alarm_plc_comm"

TAG_ACK_A1 = "status_ack_overpressure"
TAG_ACK_A2 = "status_ack_dry_run"
TAG_ACK_A3 = "status_ack_pump_pressure_mismatch"
TAG_ACK_A4 = "status_ack_plc_general"
TAG_ACK_A5 = "status_ack_water_quality"
TAG_ACK_A6 = "status_ack_high_temperature"
TAG_ACK_A11 = "status_ack_plc_comm"

TAG_HEARTBEAT = "status_gateway_heartbeat"
TAG_CLOUD_CONNECTED = "status_cloud_connected"
TAG_CLOUD_LAST_ERROR = "status_cloud_last_error"
# 1 = enlace Modbus OK, 0 = sin lectura válida (Grafana / Azure wide row)
TAG_PLC_CONNECTION = "status_conexion_plc"

ALARM_KEYS = ("A1", "A2", "A3", "A4", "A5", "A6", "A11")
TAG_BY_ALARM = {
    "A1": TAG_ALARM_A1,
    "A2": TAG_ALARM_A2,
    "A3": TAG_ALARM_A3,
    "A4": TAG_ALARM_A4,
    "A5": TAG_ALARM_A5,
    "A6": TAG_ALARM_A6,
    "A11": TAG_ALARM_A11,
}
ACK_BY_ALARM = {
    "A1": TAG_ACK_A1,
    "A2": TAG_ACK_A2,
    "A3": TAG_ACK_A3,
    "A4": TAG_ACK_A4,
    "A5": TAG_ACK_A5,
    "A6": TAG_ACK_A6,
    "A11": TAG_ACK_A11,
}
CALLBACK_BY_ALARM = {
    "A1": "a1",
    "A2": "a2",
    "A3": "a3",
    "A4": "a4",
    "A5": "a5",
    "A6": "a6",
    "A11": "a11",
}
ALARM_BY_CALLBACK = {v: k for k, v in CALLBACK_BY_ALARM.items()}


def _bool_on(v: float) -> bool:
    return float(v) >= 0.5


def _fmt_ts_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _default_alarm_cfg() -> dict[str, Any]:
    return {
        "a1_relative_to_nominal": True,
        "a1_delta_over_nominal_bar": 6.0,
        "a1_clear_delta_over_nominal_bar": 4.0,
        "a1_limit_high_bar": 15.0,
        "a1_clear_hysteresis_bar": 14.0,
        "a1_persist_s": 2.0,
        "a2_presion_entrada_low_bar": 0.5,
        "a2_persist_s": 3.0,
        "a3_fsm_production_state_name": "PRODUCTION",
        "a3_grace_after_production_entry_s": 45.0,
        "a3_presion_min_after_ramp_bar": 2.0,
        "a3_ramp_s": 5.0,
        "a3_treat_alta_on_at_entry_as_ramped": True,
        "a5_cond_high_us_cm": 100.0,
        "a5_clear_hysteresis_us_cm": 85.0,
        "a5_persist_s": 3.0,
        "a6_temp_high_c": 40.0,
        "a6_clear_hysteresis_c": 38.0,
        "a6_persist_s": 3.0,
        "a11_consecutive_failures": 3,
        "telegram_heartbeat_interval_s": 3600,
        "telegram_max_messages_per_minute": 20,
        "telegram_pending_queue_max": 50,
    }


@dataclass
class PendingTelegram:
    """Mensaje pendiente de envío o reintento."""

    html_body: str
    alarm_code: str | None  # p.ej. A1, o None para heartbeat/recovery
    severity: str  # "critical" | "warning" | "info"
    with_inline_keyboard: bool
    enqueued_mono: float
    is_retry: bool = False
    disable_notification: bool = False


@dataclass
class _AlarmOccurrenceState:
    occurrence: int = 0
    was_active: bool = False
    acked_occurrence: int | None = None
    telegram_sent_occurrence: int | None = None


class AlarmManager:
    def __init__(
        self,
        plant: dict[str, Any],
        poll_interval_s: float,
        on_outbound_telegram: Callable[[], None] | None = None,
    ):
        self._plant = plant
        self._poll_interval_s = poll_interval_s
        self._cfg: dict[str, Any] = {**_default_alarm_cfg(), **plant.get("alarm_thresholds", {})}
        self._states_map: dict[str, str] = {str(k): str(v) for k, v in plant.get("states", {}).items()}
        self._lock = threading.Lock()

        self._token = (os.getenv("TELEGRAM_BOT_TOKEN") or "").strip()
        self._chat_id = (os.getenv("TELEGRAM_CHAT_ID") or "").strip()

        self._occ: dict[str, _AlarmOccurrenceState] = {k: _AlarmOccurrenceState() for k in ALARM_KEYS}

        # Debounce / A3 internals
        self._a1_since: float | None = None
        self._a1_latch: bool = False
        self._a2_since: float | None = None
        self._a5_since: float | None = None
        self._a5_latch: bool = False
        self._a6_since: float | None = None
        self._a6_latch: bool = False
        self._a3_ramp_mono: float | None = None
        self._a3_prev_bomba_alta: float = 0.0
        self._a3_in_grace: bool = False
        self._a3_grace_until_mono: float | None = None
        self._prev_state_name: str | None = None

        # A11
        self._modbus_fail_streak = 0
        self._a11_latched = False
        self._comm_was_ok = True

        # Heartbeat
        self._last_hb_mono: float | None = None

        # Rate limit (timestamps monotonic últimos 60s)
        self._send_times: deque[float] = deque()
        self._pending_queue: deque[PendingTelegram] = deque()
        self._max_pending = int(self._cfg.get("telegram_pending_queue_max", 50))
        self._max_per_min = int(self._cfg.get("telegram_max_messages_per_minute", 20))

        self._on_outbound = on_outbound_telegram

        # Último texto enviado por alarma (para editar en ACK)
        self._last_message_id: dict[str, int] = {}
        self._last_message_html: dict[str, str] = {}
        self._last_chat_id: int | None = None
        self._a11_was_comm_loss: bool = False

    def configure_from_plant(self, plant: dict[str, Any]) -> None:
        with self._lock:
            self._plant = plant
            self._cfg = {**_default_alarm_cfg(), **plant.get("alarm_thresholds", {})}
            self._states_map = {str(k): str(v) for k, v in plant.get("states", {}).items()}
            self._max_pending = int(self._cfg.get("telegram_pending_queue_max", 50))
            self._max_per_min = int(self._cfg.get("telegram_max_messages_per_minute", 20))

    def _production_state_name(self, eng: dict[str, float]) -> str:
        et = int(round(float(eng.get("etapa_proceso", eng.get("estado_fsm", 0)))))
        return str(self._states_map.get(str(et), f"CODE_{et}"))

    def _rate_allow(self) -> bool:
        now = time.monotonic()
        while self._send_times and now - self._send_times[0] > 60.0:
            self._send_times.popleft()
        return len(self._send_times) < self._max_per_min

    def _rate_register_send(self) -> None:
        self._send_times.append(time.monotonic())
        if self._on_outbound:
            try:
                self._on_outbound()
            except Exception:
                pass

    def _telegram_post(self, method: str, params: dict[str, Any]) -> dict[str, Any] | None:
        if not self._token:
            return None
        data = urllib.parse.urlencode(params, doseq=True).encode("utf-8")
        url = f"https://api.telegram.org/bot{self._token}/{method}"
        req = urllib.request.Request(url, data=data, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw)
        except (urllib.error.URLError, OSError, json.JSONDecodeError) as e:
            print(f"   [Telegram] {method} error: {e}")
            return None

    def _send_plain(
        self,
        html_text: str,
        disable_notification: bool = False,
        reply_markup: str | None = None,
    ) -> tuple[bool, int | None]:
        if not self._token or not self._chat_id:
            return False, None
        params: dict[str, Any] = {
            "chat_id": self._chat_id,
            "text": html_text,
            "parse_mode": "HTML",
            "disable_notification": "true" if disable_notification else "false",
        }
        if reply_markup:
            params["reply_markup"] = reply_markup
        res = self._telegram_post("sendMessage", params)
        if not res or not res.get("ok"):
            return False, None
        msg = res.get("result") or {}
        mid = msg.get("message_id")
        return True, int(mid) if mid is not None else None

    def _try_send_or_queue(self, pending: PendingTelegram) -> None:
        """Intenta enviar respetando rate limit; si no puede, encola."""
        rm = None
        if pending.with_inline_keyboard and pending.alarm_code:
            cb = CALLBACK_BY_ALARM.get(pending.alarm_code, "a1")
            rm = json.dumps(
                {
                    "inline_keyboard": [
                        [{"text": "✅ Reconocer alerta", "callback_data": f"ack:{cb}"}]
                    ]
                }
            )
        if not self._rate_allow():
            if len(self._pending_queue) >= self._max_pending:
                print("   [Telegram] Cola llena; descarto mensaje pendiente antiguo.")
                self._pending_queue.popleft()
            self._pending_queue.append(pending)
            print("   [Telegram] Rate limit: mensaje encolado para el próximo minuto.")
            return
        ok, mid = self._send_plain(
            pending.html_body,
            disable_notification=pending.disable_notification,
            reply_markup=rm,
        )
        if ok:
            self._rate_register_send()
            if pending.alarm_code and mid is not None:
                self._last_message_id[pending.alarm_code] = mid
                self._last_message_html[pending.alarm_code] = pending.html_body
                if self._chat_id:
                    self._last_chat_id = int(self._chat_id)
            return
        if len(self._pending_queue) >= self._max_pending:
            self._pending_queue.popleft()
        self._pending_queue.append(pending)

    def drain_outbound_queue(self) -> None:
        """Llamar cada ciclo: reintenta cola Telegram y cola de rate limit."""
        while self._pending_queue and self._rate_allow():
            p = self._pending_queue.popleft()
            rm = None
            if p.with_inline_keyboard and p.alarm_code:
                cb = CALLBACK_BY_ALARM.get(p.alarm_code, "a1")
                rm = json.dumps(
                    {
                        "inline_keyboard": [
                            [{"text": "✅ Reconocer alerta", "callback_data": f"ack:{cb}"}]
                        ]
                    }
                )
            ok, mid = self._send_plain(
                p.html_body, disable_notification=p.disable_notification, reply_markup=rm
            )
            if ok:
                self._rate_register_send()
                if p.alarm_code and mid is not None:
                    self._last_message_id[p.alarm_code] = mid
                    self._last_message_html[p.alarm_code] = p.html_body
                    if self._chat_id:
                        self._last_chat_id = int(self._chat_id)
            else:
                self._pending_queue.appendleft(p)
                break

    def _bump_occurrence(self, code: str) -> int:
        st = self._occ[code]
        st.occurrence += 1
        st.acked_occurrence = None
        return st.occurrence

    def _occurrence_on_active_edge(self, code: str, now_active: bool) -> None:
        st = self._occ[code]
        if now_active and not st.was_active:
            self._bump_occurrence(code)
        if not now_active and st.was_active:
            st.acked_occurrence = None
        st.was_active = now_active

    def _format_alert_html(
        self,
        title: str,
        critical: bool,
        lines: list[tuple[str, str]],
    ) -> str:
        tag = "CRÍTICO" if critical else "AVISO"
        emoji = "🔴" if critical else "🟡"
        body = "\n".join(f"<i>{html.escape(k)}:</i> <code>{html.escape(v)}</code>" for k, v in lines)
        return f"<b>{emoji} [{tag}] {html.escape(title)}</b>\n{body}\n<i>Tiempo:</i> <code>{_fmt_ts_utc()}</code>"

    def _maybe_fire_telegram(
        self,
        code: str,
        title: str,
        critical: bool,
        detail_lines: list[tuple[str, str]],
        force_occurrence: int | None = None,
        custom_html: str | None = None,
    ) -> None:
        st = self._occ[code]
        occ = force_occurrence if force_occurrence is not None else st.occurrence
        if st.telegram_sent_occurrence == occ:
            return
        st.telegram_sent_occurrence = occ
        if custom_html is not None:
            html_body = custom_html
        else:
            html_body = self._format_alert_html(title, critical, detail_lines)
        pt = PendingTelegram(
            html_body=html_body,
            alarm_code=code,
            severity="critical" if critical else "warning",
            with_inline_keyboard=critical or code in ("A1", "A2", "A4", "A5", "A6", "A11"),
            enqueued_mono=time.monotonic(),
            is_retry=False,
        )
        # A3: aviso, sin teclado inline según plan
        if code == "A3":
            pt.with_inline_keyboard = False
        self._try_send_or_queue(pt)

    def _maybe_fire_clear_telegram(
        self,
        title: str,
        detail_lines: list[tuple[str, str]],
    ) -> None:
        """Aviso cuando una alarma deja de estar activa (despeje)."""
        body = "\n".join(
            f"<i>{html.escape(k)}:</i> <code>{html.escape(v)}</code>" for k, v in detail_lines
        )
        html_body = (
            f"<b>🟢 [OK] {html.escape(title)}</b>\n{body}\n"
            f"<i>Tiempo:</i> <code>{_fmt_ts_utc()}</code>"
        )
        pt = PendingTelegram(
            html_body=html_body,
            alarm_code=None,
            severity="info",
            with_inline_keyboard=False,
            enqueued_mono=time.monotonic(),
            disable_notification=False,
        )
        self._try_send_or_queue(pt)

    def process_comm_failure(self) -> None:
        """Un ciclo sin lectura Modbus válida."""
        with self._lock:
            self._modbus_fail_streak += 1
            thr = int(self._cfg.get("a11_consecutive_failures", 3))
            a11_active = self._modbus_fail_streak >= thr
            prev = self._a11_was_comm_loss
            self._occurrence_on_active_edge("A11", a11_active)
            if a11_active:
                self._a11_latched = True
            if a11_active and not prev:
                a11_html = (
                    f"<b>⚠️ ALERTA: Pérdida de comunicación con PLC Sunchales</b>\n"
                    f"<i>Fallos consecutivos:</i> <code>{html.escape(str(self._modbus_fail_streak))}</code>\n"
                    f"<i>Umbral:</i> <code>{html.escape(str(thr))}</code>\n"
                    f"<i>Tiempo:</i> <code>{_fmt_ts_utc()}</code>"
                )
                self._maybe_fire_telegram(
                    "A11",
                    "",
                    True,
                    [],
                    custom_html=a11_html,
                )
            self._a11_was_comm_loss = a11_active
            self._comm_was_ok = False

    def process_comm_success(self, eng: dict[str, float]) -> None:
        """Llamar tras lectura OK antes de evaluar alarmas."""
        with self._lock:
            had_comm_issues = not self._comm_was_ok and self._modbus_fail_streak > 0
            a11_was_active = self._occ["A11"].was_active or self._a11_latched or self._a11_was_comm_loss
            if had_comm_issues:
                prev_streak = int(self._modbus_fail_streak)
                self._send_plc_reconnected_telegram(prev_streak, a11_was_active)
            self._modbus_fail_streak = 0
            self._comm_was_ok = True
            if self._a11_was_comm_loss:
                self._occurrence_on_active_edge("A11", False)
                self._a11_latched = False
                self._a11_was_comm_loss = False
                st = self._occ["A11"]
                st.telegram_sent_occurrence = None

    def _send_plc_reconnected_telegram(self, prev_fail_streak: int, had_a11_alarm: bool) -> None:
        """Tras recuperar Modbus: avisa reconexión y que la telemetría vuelve a sensarse."""
        lines: list[tuple[str, str]] = [
            ("Comunicación Modbus", "Restablecida — lectura OK"),
            ("Telemetría", "Sensado activo: datos de planta en el gateway"),
        ]
        if had_a11_alarm:
            lines.insert(0, ("Alarma A11", "Despejada"))
        if prev_fail_streak > 0:
            lines.append(("Fallos consecutivos previos", str(prev_fail_streak)))
        self._maybe_fire_clear_telegram(
            "Reconexión con PLC Sunchales",
            lines,
        )

    def evaluate(self, eng: dict[str, float], mono: float) -> None:
        """Evalúa A1–A6 con PLC online. A11 se maneja en process_comm_failure/success."""
        with self._lock:
            cfg = self._cfg
            prod_name = str(cfg.get("a3_fsm_production_state_name", "PRODUCTION"))
            state_name = self._production_state_name(eng)
            p_b = float(eng.get("presion_bomba", 0.0))

            # --- A4 instantáneo ---
            prev_a4 = self._occ["A4"].was_active
            ag = _bool_on(float(eng.get("alarma_general", 0.0)))
            self._occurrence_on_active_edge("A4", ag)
            if ag:
                self._maybe_fire_telegram(
                    "A4",
                    "Alarma general PLC",
                    True,
                    [("alarma_general", "1")],
                )
            elif prev_a4:
                self._maybe_fire_clear_telegram(
                    "Alarma general PLC normalizada",
                    [("alarma_general", "0")],
                )

            # --- A1 (histéresis): por defecto umbrales relativos a p_bomba_production_nominal (evita
            #    alarma permanente en ~47 bar cuando el umbral absoluto era 15 bar). ---
            if bool(cfg.get("a1_relative_to_nominal", True)):
                nom_pb = float(
                    self._plant.get("physics_constants", {}).get("p_bomba_production_nom_bar", 47.0)
                )
                lim_hi = nom_pb + float(cfg.get("a1_delta_over_nominal_bar", 6.0))
                lim_clr = nom_pb + float(cfg.get("a1_clear_delta_over_nominal_bar", 4.0))
            else:
                lim_hi = float(cfg.get("a1_limit_high_bar", 15.0))
                lim_clr = float(cfg.get("a1_clear_hysteresis_bar", 14.0))
            persist = float(cfg.get("a1_persist_s", 2.0))

            if p_b < lim_clr:
                self._a1_latch = False
                self._a1_since = None
            elif p_b > lim_hi:
                if self._a1_since is None:
                    self._a1_since = mono
                if (mono - self._a1_since) >= persist:
                    self._a1_latch = True
            else:
                self._a1_since = None
            a1_active = self._a1_latch

            prev_a1 = self._occ["A1"].was_active
            self._occurrence_on_active_edge("A1", a1_active)
            if a1_active:
                self._maybe_fire_telegram(
                    "A1",
                    "Sobrepresión bomba alta",
                    True,
                    [
                        ("Valor actual", f"{p_b:.2f} bar"),
                        ("Umbral", f"{lim_hi:.2f} bar"),
                    ],
                )
            elif prev_a1:
                self._maybe_fire_clear_telegram(
                    "Sobrepresión bomba alta — normalizada",
                    [("presion_bomba", f"{p_b:.2f} bar")],
                )

            # --- A2 ---
            booster = _bool_on(float(eng.get("bomba_booster", 0.0)))
            alta = _bool_on(float(eng.get("bomba_alta", 0.0)))
            p_in = float(eng.get("presion_entrada", 0.0))
            low_in = float(cfg.get("a2_presion_entrada_low_bar", 0.5))
            falta = _bool_on(float(eng.get("falta_agua", 0.0)))
            pres_ok = _bool_on(float(eng.get("presostato_ok", 1.0)))

            pumps = booster or alta
            cond_a2 = pumps and (p_in < low_in or falta or not pres_ok)
            p2 = float(cfg.get("a2_persist_s", 3.0))
            if cond_a2:
                if self._a2_since is None:
                    self._a2_since = mono
                a2_active = (mono - self._a2_since) >= p2
            else:
                self._a2_since = None
                a2_active = False

            prev_a2 = self._occ["A2"].was_active
            self._occurrence_on_active_edge("A2", a2_active)
            if a2_active:
                self._maybe_fire_telegram(
                    "A2",
                    "Marcha en seco / falta agua",
                    True,
                    [
                        ("presion_entrada", f"{p_in:.2f} bar"),
                        ("Umbral bajo", f"{low_in:.2f} bar"),
                        ("falta_agua", "1" if falta else "0"),
                        ("presostato_ok", "1" if pres_ok else "0"),
                    ],
                )
            elif prev_a2:
                self._maybe_fire_clear_telegram(
                    "Marcha en seco / falta agua — normalizada",
                    [
                        ("presion_entrada", f"{p_in:.2f} bar"),
                        ("falta_agua", "1" if falta else "0"),
                    ],
                )

            # --- A5 calidad permeado: conductividad alta (µS/cm, tag cond_permeado) ---
            cp = float(eng.get("cond_permeado", 0.0))
            c_hi = float(cfg.get("a5_cond_high_us_cm", 100.0))
            c_clr = float(cfg.get("a5_clear_hysteresis_us_cm", 85.0))
            p5 = float(cfg.get("a5_persist_s", 3.0))
            if cp < c_clr:
                self._a5_latch = False
                self._a5_since = None
            elif cp > c_hi:
                if self._a5_since is None:
                    self._a5_since = mono
                if (mono - self._a5_since) >= p5:
                    self._a5_latch = True
            else:
                self._a5_since = None
            a5_active = self._a5_latch

            prev_a5 = self._occ["A5"].was_active
            self._occurrence_on_active_edge("A5", a5_active)
            if a5_active:
                self._maybe_fire_telegram(
                    "A5",
                    "Calidad permeado — conductividad alta",
                    False,
                    [
                        ("cond_permeado", f"{cp:.1f} µS/cm"),
                        ("Umbral alto", f"{c_hi:.1f} µS/cm"),
                    ],
                )
            elif prev_a5:
                self._maybe_fire_clear_telegram(
                    "Calidad permeado — normalizada",
                    [("cond_permeado", f"{cp:.1f} µS/cm")],
                )

            # --- A6 temperatura alta (tag Modbus: temperatura, °C) ---
            t_c = float(eng.get("temperatura", 0.0))
            t_hi = float(cfg.get("a6_temp_high_c", 40.0))
            t_clr = float(cfg.get("a6_clear_hysteresis_c", 38.0))
            p6 = float(cfg.get("a6_persist_s", 3.0))
            if t_c < t_clr:
                self._a6_latch = False
                self._a6_since = None
            elif t_c > t_hi:
                if self._a6_since is None:
                    self._a6_since = mono
                if (mono - self._a6_since) >= p6:
                    self._a6_latch = True
            else:
                self._a6_since = None
            a6_active = self._a6_latch

            prev_a6 = self._occ["A6"].was_active
            self._occurrence_on_active_edge("A6", a6_active)
            if a6_active:
                self._maybe_fire_telegram(
                    "A6",
                    "Temperatura alta",
                    True,
                    [
                        ("temperatura", f"{t_c:.1f} °C"),
                        ("Umbral alto", f"{t_hi:.1f} °C"),
                    ],
                )
            elif prev_a6:
                self._maybe_fire_clear_telegram(
                    "Temperatura alta — normalizada",
                    [("temperatura", f"{t_c:.1f} °C")],
                )

            # --- A3 FSM por nombre + gracia al entrar en PRODUCTION + rampa bomba ---
            grace_s = float(cfg.get("a3_grace_after_production_entry_s", 45.0))
            ramp_s = float(cfg.get("a3_ramp_s", 5.0))
            p_min = float(cfg.get("a3_presion_min_after_ramp_bar", 2.0))
            bomba_alta = float(eng.get("bomba_alta", 0.0))
            in_prod = state_name == prod_name
            treat_alta_entry = bool(cfg.get("a3_treat_alta_on_at_entry_as_ramped", True))

            a3_active = False
            if not in_prod:
                self._a3_ramp_mono = None
                self._a3_prev_bomba_alta = bomba_alta
                self._a3_grace_until_mono = None
                self._prev_state_name = state_name
            else:
                entered = self._prev_state_name != prod_name
                if entered or self._a3_grace_until_mono is None:
                    self._a3_grace_until_mono = mono + grace_s
                if entered and treat_alta_entry and _bool_on(bomba_alta) and self._a3_ramp_mono is None:
                    self._a3_ramp_mono = mono - ramp_s
                self._prev_state_name = state_name
                after_grace = self._a3_grace_until_mono is not None and mono >= self._a3_grace_until_mono
                if after_grace:
                    prev_b = self._a3_prev_bomba_alta
                    self._a3_prev_bomba_alta = bomba_alta
                    if not _bool_on(prev_b) and _bool_on(bomba_alta):
                        self._a3_ramp_mono = mono
                    if not _bool_on(bomba_alta):
                        self._a3_ramp_mono = None
                    if (
                        _bool_on(bomba_alta)
                        and self._a3_ramp_mono is not None
                        and (mono - self._a3_ramp_mono) >= ramp_s
                        and p_b < p_min
                    ):
                        a3_active = True
                    if p_b >= p_min:
                        a3_active = False

            prev_a3 = self._occ["A3"].was_active
            self._occurrence_on_active_edge("A3", a3_active)
            if a3_active:
                self._maybe_fire_telegram(
                    "A3",
                    "Inconsistencia bomba vs presión",
                    False,
                    [
                        ("presion_bomba", f"{p_b:.2f} bar"),
                        ("Mínimo tras rampa", f"{p_min:.2f} bar"),
                        ("Estado FSM", state_name),
                    ],
                )
            elif prev_a3:
                self._maybe_fire_clear_telegram(
                    "Inconsistencia bomba vs presión — normalizada",
                    [
                        ("presion_bomba", f"{p_b:.2f} bar"),
                        ("Estado FSM", state_name),
                    ],
                )

    def maybe_heartbeat(self, mono: float) -> None:
        interval = float(self._cfg.get("telegram_heartbeat_interval_s", 3600))
        if self._last_hb_mono is None:
            self._last_hb_mono = mono
            return
        if mono - self._last_hb_mono < interval:
            return
        self._last_hb_mono = mono
        html_body = (
            f"<b>💓 [INFO] Sistema operativo — OK</b>\n"
            f"<i>Gateway edge latido</i> <code>{_fmt_ts_utc()}</code>"
        )
        pt = PendingTelegram(
            html_body=html_body,
            alarm_code=None,
            severity="info",
            with_inline_keyboard=False,
            enqueued_mono=mono,
            disable_notification=True,
        )
        self._try_send_or_queue(pt)

    def get_alarm_telemetry(self, plc_online: bool) -> dict[str, float]:
        """Incluye status_alarm_*, status_ack_*, heartbeat epoch en float."""
        with self._lock:
            out: dict[str, float] = {}
            if not plc_online:
                out[TAG_PLC_CONNECTION] = 0.0
                for k in ("A1", "A2", "A3", "A5", "A6"):
                    out[TAG_BY_ALARM[k]] = -1.0
                    st = self._occ[k]
                    out[ACK_BY_ALARM[k]] = (
                        1.0
                        if (st.acked_occurrence is not None and st.acked_occurrence == st.occurrence)
                        else 0.0
                    )
                out[TAG_ALARM_A4] = -1.0
                st4 = self._occ["A4"]
                out[TAG_ACK_A4] = (
                    1.0
                    if (st4.acked_occurrence is not None and st4.acked_occurrence == st4.occurrence)
                    else 0.0
                )
                thr = int(self._cfg.get("a11_consecutive_failures", 3))
                out[TAG_ALARM_A11] = (
                    1.0 if (self._a11_latched or self._modbus_fail_streak >= thr) else 0.0
                )
                st11 = self._occ["A11"]
                out[TAG_ACK_A11] = (
                    1.0
                    if (st11.acked_occurrence is not None and st11.acked_occurrence == st11.occurrence)
                    else 0.0
                )
                out[TAG_HEARTBEAT] = float(int(time.time()))
                return out

            out[TAG_PLC_CONNECTION] = 1.0

            # PLC online: valores calculados en evaluate() — requiere flags guardados
            # Simplificación: get_alarm_telemetry se llama tras evaluate; usamos was_active de _occ
            for code in ("A1", "A2", "A3", "A4", "A5", "A6"):
                st = self._occ[code]
                active = st.was_active
                out[TAG_BY_ALARM[code]] = 1.0 if active else 0.0
                ack = (
                    st.acked_occurrence is not None and st.acked_occurrence == st.occurrence
                )
                out[ACK_BY_ALARM[code]] = 1.0 if ack else 0.0

            out[TAG_ALARM_A11] = 0.0
            out[TAG_ACK_A11] = (
                1.0
                if (
                    self._occ["A11"].acked_occurrence is not None
                    and self._occ["A11"].acked_occurrence == self._occ["A11"].occurrence
                )
                else 0.0
            )
            out[TAG_HEARTBEAT] = float(int(time.time()))
            return out

    def apply_ack(self, alarm_code: str, user_label: str, message_id: int | None = None) -> bool:
        """Marca ACK para la ocurrencia actual si sigue activa y el mensaje coincide."""
        with self._lock:
            if alarm_code not in self._occ:
                return False
            st = self._occ[alarm_code]
            if not st.was_active:
                return False
            if message_id is not None and self._last_message_id.get(alarm_code) != int(message_id):
                return False
            st.acked_occurrence = st.occurrence
            return True

    def edit_message_ack(self, chat_id: int, message_id: int, user_label: str, alarm_code: str) -> None:
        base = self._last_message_html.get(alarm_code, "")
        extra = (
            f"\n\n<i>✅ Reconocida por {html.escape(user_label)}</i> "
            f"<code>{_fmt_ts_utc()}</code>"
        )
        params = {
            "chat_id": str(chat_id),
            "message_id": str(message_id),
            "text": (base + extra)[:4096],
            "parse_mode": "HTML",
        }
        self._telegram_post("editMessageText", params)

    def answer_callback_query(self, callback_id: str, text: str | None = None) -> None:
        params: dict[str, Any] = {"callback_query_id": callback_id}
        if text:
            params["text"] = text[:200]
            params["show_alert"] = "false"
        self._telegram_post("answerCallbackQuery", params)

    def extra_telemetry_meta(self) -> dict[str, tuple[str, str]]:
        """tag -> (unit, description) para filas Azure/SQLite extra."""
        meta = {}
        for tag in (
            TAG_ALARM_A1,
            TAG_ALARM_A2,
            TAG_ALARM_A3,
            TAG_ALARM_A4,
            TAG_ALARM_A5,
            TAG_ALARM_A6,
            TAG_ALARM_A11,
            TAG_ACK_A1,
            TAG_ACK_A2,
            TAG_ACK_A3,
            TAG_ACK_A4,
            TAG_ACK_A5,
            TAG_ACK_A6,
            TAG_ACK_A11,
            TAG_HEARTBEAT,
            TAG_PLC_CONNECTION,
            TAG_CLOUD_CONNECTED,
            TAG_CLOUD_LAST_ERROR,
        ):
            if tag == TAG_PLC_CONNECTION:
                meta[tag] = ("scalar", "1=PLC alcanzable (Modbus OK), 0=sin comunicación")
            elif tag in (TAG_CLOUD_CONNECTED, TAG_CLOUD_LAST_ERROR):
                meta[tag] = (
                    "scalar" if tag == TAG_CLOUD_CONNECTED else "text",
                    "Estado envío Azure / último error",
                )
            else:
                meta[tag] = ("scalar", "Alarm/ACK/heartbeat edge")
        return meta
