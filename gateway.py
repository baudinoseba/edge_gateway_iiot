"""
Gateway edge: lectura Modbus según asset_manifest, KPIs locales (diagnóstico),
Azure Table Storage — una entidad por variable (Variable, Valor, Unit) cada ciclo.
Fuente de verdad: plant_config.json junto a este paquete (edge autocontenido).
"""

from __future__ import annotations

import json
import math
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from queue import Queue
from typing import Any

from azure.data.tables import TableClient
from dotenv import load_dotenv
from pymodbus.client import ModbusTcpClient
from pymodbus.pdu import ModbusExceptions

from alarm_manager import (
    ALARM_BY_CALLBACK,
    AlarmManager,
    TAG_CLOUD_CONNECTED,
    TAG_CLOUD_LAST_ERROR,
)
from database_manager import DatabaseManager
from telegram_updates import TelegramCallbackEvent, TelegramUpdatesPoller, drain_callbacks

_EDGE_DIR = Path(__file__).resolve().parent
# Raíz de configuración del edge (carpeta edge_gateway: desplegable sola en Raspberry, etc.).
EDGE_HOME = _EDGE_DIR
# Siempre cargar .env junto a este archivo (no depende del cwd al lanzar el gateway).
load_dotenv(EDGE_HOME / ".env")

PLANT_CONFIG_PATH = EDGE_HOME / "plant_config.json"
LAST_SNAPSHOT_PATH = EDGE_HOME / "last_edge_snapshot.json"
DEFAULT_MANIFEST_REL = "shared_configs/asset_manifest.json"

EPS_COND = 1e-6


def _azure_http_timeout_s() -> int:
    """Timeout por petición a Azure Table (segundos). Sin esto, sin red el SDK puede bloquear el ciclo mucho tiempo."""
    raw = (os.getenv("AZURE_HTTP_TIMEOUT_S") or "12").strip()
    try:
        v = int(float(raw))
        return max(3, min(v, 120))
    except ValueError:
        return 12


def _cloud_extra_meta() -> dict[str, tuple[str, str]]:
    return {
        TAG_CLOUD_CONNECTED: ("scalar", "1=último ciclo envió todo a Azure, 0=fallo o sin configuración"),
        TAG_CLOUD_LAST_ERROR: ("text", "Último error Azure o OK"),
    }


@dataclass
class EdgeRuntimeState:
    delta_p_baseline: float | None = None
    last_estado: int | None = None


def _load_plant() -> dict[str, Any]:
    with open(PLANT_CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def _load_manifest(plant: dict[str, Any]) -> dict[str, Any]:
    rel = plant.get("paths", {}).get("asset_manifest", DEFAULT_MANIFEST_REL)
    path = EDGE_HOME / rel
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def _sanitize_float(x: float, default: float = 0.0) -> float:
    if not math.isfinite(x):
        return default
    return float(x)


def _sanitize_tag_key(tag: str) -> str:
    """RowKey: solo alfanuméricos y guiones bajos (Azure Table)."""
    s = re.sub(r"[^a-zA-Z0-9_-]+", "_", tag.strip())
    return s[:200] if s else "tag"


def _rowkey_ts_for_backlog(ts: Any) -> str:
    """Convierte timestamp SQLite a prefijo RowKey (UTC) compatible con Table Storage."""
    fallback = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")[:-3] + "Z"
    if ts is None:
        return fallback
    s = str(ts).strip()
    if not s:
        return fallback
    try:
        if " " in s and "T" not in s:
            s = s.replace(" ", "T", 1)
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        dt = dt.astimezone(timezone.utc)
        return dt.strftime("%Y%m%dT%H%M%S%f")[:-3] + "Z"
    except (ValueError, TypeError, OSError):
        return fallback


def _plc_endpoint(conn: dict[str, Any]) -> tuple[str, int]:
    # PLC_IP / PLC_PORT en .env tienen prioridad sobre plant_config.json
    env_ip = (os.getenv("PLC_IP") or "").strip()
    plc_ip = env_ip if env_ip else str(conn.get("ip", "127.0.0.1"))
    env_port = (os.getenv("PLC_PORT") or "").strip()
    if env_port:
        try:
            plc_port = int(env_port)
        except ValueError:
            plc_port = int(conn.get("port", 50200))
    else:
        plc_port = int(conn.get("port", 50200))
    return plc_ip, plc_port


def _modbus_error_detail(res: Any) -> str:
    if hasattr(res, "exception_code") and res.exception_code is not None:
        name = ModbusExceptions.decode(res.exception_code) or "desconocido"
        return f"ModbusException 0x{int(res.exception_code):02X} ({name})"
    return repr(res)


def _entry_register_count(entry: dict[str, Any]) -> int:
    dtype = str(entry.get("data_type", "uint16")).lower()
    if dtype in ("uint32", "dword", "int32"):
        return max(2, int(entry.get("register_count", 2)))
    return max(1, int(entry.get("register_count", 1)))


def _manifest_register_span(manifest: dict[str, Any]) -> int:
    end = 0
    for entry in manifest["telemetry_map"]:
        addr = int(entry["address"])
        end = max(end, addr + _entry_register_count(entry))
    return end


def _decode_raw_value(regs: list[int], entry: dict[str, Any]) -> int | None:
    addr = int(entry["address"])
    dtype = str(entry.get("data_type", "uint16")).lower()
    if addr >= len(regs):
        return None
    if dtype in ("uint32", "dword", "int32"):
        if addr + 1 >= len(regs):
            return None
        w0 = int(regs[addr]) & 0xFFFF
        w1 = int(regs[addr + 1]) & 0xFFFF
        order = str(entry.get("word_order", "low_high")).lower()
        if order in ("msw_first", "high_low", "logo", "siemens"):
            raw = (w0 << 16) | w1
        else:
            raw = (w1 << 16) | w0
        if dtype == "int32" and raw >= 0x80000000:
            raw -= 0x100000000
        return raw
    return int(regs[addr]) & 0xFFFF


def _read_modbus_block(
    client: ModbusTcpClient, manifest: dict[str, Any], plant: dict[str, Any]
) -> tuple[list[int] | None, bool, str]:
    """Lee holding registers 0..n-1 con el unit id de plant_config (sin inventar slave=0)."""
    n = _manifest_register_span(manifest)
    if n > 125:
        return (
            None,
            False,
            f"solicitud de {n} registros > 125 (límite Modbus); acortá el manifest o implementá lecturas en bloques",
        )
    slave_cfg = int(
        plant.get("connectivity", {}).get(
            "slave_id", manifest.get("connectivity", {}).get("slave_id", 1)
        )
    )
    try:
        res = client.read_holding_registers(0, count=n, slave=slave_cfg)
        if not res.isError():
            return list(res.registers), True, ""
        bulk_detail = _modbus_error_detail(res)
        # Lectura en bloque a veces falla (IllegalAddress) con ciertas combinaciones
        # pymodbus servidor/cliente; leer registro a registro es lento pero compatible.
        if getattr(res, "exception_code", None) == ModbusExceptions.IllegalAddress:
            regs_chunk: list[int] = []
            last_err = ""
            for addr in range(n):
                r1 = client.read_holding_registers(addr, count=1, slave=slave_cfg)
                if r1.isError():
                    last_err = _modbus_error_detail(r1)
                    break
                regs_chunk.append(int(r1.registers[0]) & 0xFFFF)
            else:
                print(
                    f"   [Modbus] Lectura por registro OK ({n} lecturas) — "
                    f"bloque único falló: {bulk_detail}"
                )
                return regs_chunk, True, ""
            hint8 = ""
            if addr == 8 and n > 8:
                hint8 = (
                    " | Muy probable: en este puerto NO está nuestro simulador (18 regs) sino "
                    "otra app Modbus típica con solo 8 holding registers (0–7). "
                    "Cerrá Modbus Poll/similares o usá plant_config connectivity.port distinto (p.ej. 50200)."
                )
            return (
                None,
                False,
                f"slave_id={slave_cfg} · bloque: {bulk_detail} · por registro addr={addr}: {last_err}{hint8}",
            )
        hint = ""
        if getattr(res, "exception_code", None) == ModbusExceptions.IllegalValue:
            hint = " | Comprobar cantidad de registros (1..125) y dirección inicial."
        return None, False, f"slave_id={slave_cfg} · {bulk_detail}{hint}"
    except Exception as ex:
        return None, False, f"slave_id={slave_cfg} · excepción: {ex!s}"


def _log_modbus_raw_block(regs: list[int]) -> None:
    parts = [f"#{i}={v} (0x{v:04X})" for i, v in enumerate(regs)]
    print(f"   [Modbus RAW] holding 0-{len(regs) - 1}: " + " · ".join(parts))


def _log_modbus_ingenieria(
    regs: list[int], eng: dict[str, float], manifest: dict[str, Any]
) -> None:
    """Consola: registros crudos, DWORD decodificado (dec/hex) y valor de ingeniería."""
    _log_modbus_raw_block(regs)
    parts: list[str] = []
    for entry in sorted(manifest["telemetry_map"], key=lambda e: e["address"]):
        tag = entry["tag"]
        raw = _decode_raw_value(regs, entry)
        if raw is None:
            continue
        v = eng.get(tag)
        if v is None:
            continue
        u = str(entry.get("unit", ""))
        addr = int(entry["address"])
        width = 8 if _entry_register_count(entry) > 1 else 4
        mask = (1 << (width * 4)) - 1
        hex_s = f"0x{raw & mask:0{width}X}"
        reg_note = (
            f"DWORD@{addr} (regs {addr}-{addr + 1})"
            if _entry_register_count(entry) > 1
            else f"reg@{addr}"
        )
        suf = f" {u}" if u else ""
        parts.append(f"{tag}: raw={raw} {hex_s} {reg_note} → {float(v):g}{suf}")
    print(f"   [Modbus] {len(parts)} señal(es) decodificada(s):")
    for line in parts:
        print(f"            {line}")


def _log_azure_plc_entities(entities: list[dict[str, Any]], manifest: dict[str, Any]) -> None:
    """Consola: filas Azure generadas desde el manifest (Variable, Valor, Unit)."""
    tags = {e["tag"] for e in manifest["telemetry_map"]}
    plc_rows = [ent for ent in entities if str(ent.get("Variable", "")) in tags]
    if not plc_rows:
        return
    print(f"   [Azure PLC] {len(plc_rows)} entidad(es) → tabla TelemetriaSunchales:")
    for ent in plc_rows:
        var = ent.get("Variable", "?")
        val = ent.get("Valor", "?")
        unit = ent.get("Unit", "")
        rk = ent.get("RowKey", "")
        print(f"            {var}: Valor={val} Unit={unit} RowKey={rk}")


def _regs_to_engineering(regs: list[int], manifest: dict[str, Any]) -> dict[str, float]:
    """Decodifica holdings según asset_manifest (uint16, uint32/DWORD, escala o booleano)."""
    out: dict[str, float] = {}
    for entry in manifest["telemetry_map"]:
        raw = _decode_raw_value(regs, entry)
        if raw is None:
            continue
        tag = entry["tag"]
        if "mapping" in entry:
            out[tag] = float(raw)
        else:
            sc = float(entry.get("scale", 1.0))
            out[tag] = float(raw) * sc
    return out


def _compute_kpis(eng: dict[str, float]) -> tuple[float, float]:
    """rechazo_pct (o -1 inválido), delta_p."""
    ce = max(0.0, eng.get("cond_entrada", 0.0))
    cp = max(0.0, eng.get("cond_permeado", 0.0))
    pb = eng.get("presion_bomba", 0.0)
    pr = eng.get("presion_rechazo", 0.0)

    pb = _sanitize_float(pb)
    pr = _sanitize_float(pr)
    ce = _sanitize_float(ce)
    cp = _sanitize_float(cp)

    delta_p = _sanitize_float(pb - pr)

    if ce <= EPS_COND:
        rechazo = -1.0
    else:
        rechazo = _sanitize_float((1.0 - cp / ce) * 100.0)

    return rechazo, delta_p


def _alert_active(
    plant: dict,
    runtime: EdgeRuntimeState,
    rechazo_pct: float,
    delta_p: float,
    estado_id: int,
) -> int:
    th = plant.get("thresholds", {})
    lim_dp = float(th.get("delta_p_limit_increase", 1.15))
    r_crit = float(th.get("rechazo_critico", 90.0))

    cond_rechazo = rechazo_pct >= 0.0 and rechazo_pct < r_crit
    cond_dp = False
    if runtime.delta_p_baseline is not None and math.isfinite(runtime.delta_p_baseline):
        cond_dp = delta_p > runtime.delta_p_baseline * lim_dp

    if estado_id != 2:
        return 0
    if cond_dp or cond_rechazo:
        return 1
    return 0


def _update_baseline(runtime: EdgeRuntimeState, estado_id: int, tiempo_estado: float, delta_p: float, comm_ok: bool):
    if estado_id != 2:
        runtime.delta_p_baseline = None
        runtime.last_estado = estado_id
        return
    if not comm_ok:
        return
    # Nueva entrada a PRODUCTION: recalibrar baseline más adelante
    if runtime.last_estado is not None and runtime.last_estado != 2:
        runtime.delta_p_baseline = None
    runtime.last_estado = estado_id
    if tiempo_estado > 300.0 and runtime.delta_p_baseline is None:
        runtime.delta_p_baseline = _sanitize_float(delta_p)


def _build_modbus_views(
    regs: list[int], manifest: dict[str, Any]
) -> tuple[dict[str, str], dict[str, int], dict[str, float]]:
    """Por tag: hex, raw uint16, ingeniería (asset_manifest)."""
    hex_map: dict[str, str] = {}
    raw_map: dict[str, int] = {}
    eng = _regs_to_engineering(regs, manifest)
    for entry in manifest["telemetry_map"]:
        raw = _decode_raw_value(regs, entry)
        if raw is None:
            continue
        tag = entry["tag"]
        raw_u = int(raw)
        width = 8 if _entry_register_count(entry) > 1 else 4
        hex_map[tag] = f"0x{raw_u & ((1 << (width * 4)) - 1):0{width}X}"
        raw_map[tag] = raw_u
    return hex_map, raw_map, eng


def _natural_language_snapshot(
    plant: dict,
    estado_id: int,
    p_entrada: float,
    p_bomba: float,
    rechazo: float,
    delta_p: float,
    alerta: int,
    comm_ok: bool,
) -> dict[str, str]:
    """Texto legible para panel (español)."""
    states = plant.get("states", {})
    nombre_estado = str(states.get(str(estado_id), "Sin dato" if estado_id < 0 else f"Código {estado_id}"))
    lines = {
        "estado_proceso": f"Fase actual del tratamiento: {nombre_estado}.",
        "comunicacion": (
            "Enlace Modbus con el simulador PLC: OK."
            if comm_ok
            else "Sin comunicación con el PLC (revisar que el simulador esté en marcha)."
        ),
        "presiones": (
            f"Presión alimentación {p_entrada:.2f} bar; bomba alta {p_bomba:.2f} bar. "
            f"Diferencial bomba−rechazo (ΔP) = {delta_p:.2f} bar, calculado en el edge."
            if comm_ok
            else "Presiones no disponibles."
        ),
        "calidad": (
            f"Rechazo de sales estimado: {rechazo:.2f} % (comparando conductividades permeado y alimentación)."
            if rechazo >= 0.0
            else "Rechazo de sales: no calculable (conductividad de entrada nula o dato inválido)."
        ),
        "alarma": (
            "Condición de alarma activa en el gateway (ΔP vs línea base o rechazo bajo en producción)."
            if alerta
            else "Sin alerta de proceso según umbrales configurados."
        ),
    }
    return lines


def _diagnostico_critico(comm_ok: bool, alerta: int, estado_id: int) -> str:
    if not comm_ok:
        return "Crítico operativo: pérdida de comunicación OT."
    if alerta:
        return "Atención: condición anómala detectada (alarma activa)."
    if estado_id == 2:
        return "Operación en producción dentro de parámetros monitoreados."
    return "Proceso en fase distinta de producción o en transición."


class AzureTableTagTelemetry:
    """Una fila Azure por variable: PartitionKey=AssetId, RowKey=ts_utc+tag."""

    def __init__(self):
        self.storage_conn_str = (os.getenv("STORAGE_CONNECTION_STRING") or "").strip()
        if self.storage_conn_str and "TU_LLAVE_AQUI" in self.storage_conn_str:
            self.storage_conn_str = ""
        self.table_name = os.getenv("AZURE_TABLE_NAME", "TelemetriaSunchales")
        self.table_client: TableClient | None = None
        if self.storage_conn_str:
            try:
                self.table_client = TableClient.from_connection_string(
                    conn_str=self.storage_conn_str,
                    table_name=self.table_name,
                )
                print(f"[CLOUD] Table Storage (tag-based): {self.table_name}")
                print(
                    f"[CLOUD] Timeout HTTP por entidad: {_azure_http_timeout_s()}s "
                    f"(ajustable con AZURE_HTTP_TIMEOUT_S en .env)"
                )
            except Exception as e:
                print(f"[CLOUD] Error Table Storage: {e}")

    def build_tag_entities(
        self,
        plant: dict[str, Any],
        manifest: dict[str, Any],
        eng: dict[str, float],
        extra_meta: dict[str, tuple[str, str]] | None = None,
        ts_utc: datetime | None = None,
    ) -> list[dict[str, Any]]:
        meta = manifest.get("asset_metadata", {})
        aid = str(meta.get("id", plant.get("asset_metadata", {}).get("id", "asset")))
        now = ts_utc if ts_utc is not None else datetime.now(timezone.utc)
        ts = now.strftime("%Y%m%dT%H%M%S%f")[:-3] + "Z"
        entities: list[dict[str, Any]] = []
        manifest_tags = {e["tag"] for e in manifest["telemetry_map"]}
        for entry in manifest["telemetry_map"]:
            tag = entry["tag"]
            raw = eng.get(tag)
            if raw is None:
                continue
            v = float(raw) if isinstance(raw, (int, float)) else 0.0
            if not math.isfinite(v):
                v = 0.0
            unit = str(entry.get("unit", ""))[:128]
            desc = str(entry.get("description", ""))[:500]
            rk = f"{ts}_{_sanitize_tag_key(tag)}"
            if len(rk) > 1024:
                rk = rk[:1024]
            entities.append(
                {
                    "PartitionKey": aid[:512],
                    "RowKey": rk,
                    "Variable": tag[:255],
                    "Valor": v,
                    "Unit": unit,
                    "Description": desc,
                    "AssetId": aid[:255],
                }
            )
        extra_meta = extra_meta or {}
        for tag, val in eng.items():
            if tag in manifest_tags:
                continue
            if tag not in extra_meta and not tag.startswith("status_"):
                continue
            v = float(val) if isinstance(val, (int, float)) else 0.0
            if not math.isfinite(v):
                v = 0.0
            unit, desc = extra_meta.get(tag, ("scalar", "edge alarm / ack"))
            unit = str(unit)[:128]
            desc = str(desc)[:500]
            rk = f"{ts}_{_sanitize_tag_key(tag)}"
            if len(rk) > 1024:
                rk = rk[:1024]
            entities.append(
                {
                    "PartitionKey": aid[:512],
                    "RowKey": rk,
                    "Variable": tag[:255],
                    "Valor": v,
                    "Unit": unit,
                    "Description": desc,
                    "AssetId": aid[:255],
                }
            )
        return entities

    def send_all_tags(
        self,
        plant: dict[str, Any],
        manifest: dict[str, Any],
        eng: dict[str, float],
        extra_meta: dict[str, tuple[str, str]] | None = None,
    ) -> tuple[int, int, list[dict[str, Any]]]:
        """Devuelve (ok_count, fail_count, entidades intentadas)."""
        entities = self.build_tag_entities(plant, manifest, eng, extra_meta=extra_meta)
        if not self.table_client:
            return 0, len(entities), entities
        ok, fail = 0, 0
        t_azure = _azure_http_timeout_s()
        for ent in entities:
            try:
                self.table_client.create_entity(entity=ent, timeout=t_azure)
                ok += 1
            except Exception as e:
                fail += 1
                print(f"   [Table] Error Variable={ent.get('Variable')}: {e}")
        if ok:
            print(f"   [Table Storage] {ok} entidades guardadas ({fail} errores)")
        return ok, fail, entities

    def send_backlog_row(
        self,
        plant: dict[str, Any],
        manifest: dict[str, Any],
        row: dict[str, Any],
        extra_meta: dict[str, tuple[str, str]] | None = None,
    ) -> tuple[bool, str]:
        """Reenvía una fila pendiente de SQLite a Table Storage. Devuelve (éxito, mensaje error)."""
        if not self.table_client:
            return False
        meta = manifest.get("asset_metadata", {})
        aid = str(meta.get("id", plant.get("asset_metadata", {}).get("id", "asset")))
        tag = str(row["tag"])
        raw_v = row.get("value")
        v = float(raw_v) if isinstance(raw_v, (int, float)) else 0.0
        if not math.isfinite(v):
            v = 0.0
        unit = str(row.get("unit") or "")[:128]
        extra_meta = extra_meta or {}
        manifest_by_tag = {e["tag"]: e for e in manifest["telemetry_map"]}
        if tag in manifest_by_tag:
            desc = str(manifest_by_tag[tag].get("description", ""))[:500]
            if not unit:
                unit = str(manifest_by_tag[tag].get("unit", ""))[:128]
        elif tag in extra_meta or tag.startswith("status_"):
            unit_m, desc_m = extra_meta.get(tag, ("scalar", "edge alarm / ack"))
            if not unit:
                unit = str(unit_m)[:128]
            desc = str(desc_m)[:500]
        else:
            desc = ""

        note = (row.get("note") or "").strip()
        if note:
            desc = f"{desc} | {note}" if desc else note
            desc = desc[:500]

        ts_key = _rowkey_ts_for_backlog(row.get("timestamp"))
        rid = int(row["id"])
        rk = f"{ts_key}_{_sanitize_tag_key(tag)}_{rid}"
        if len(rk) > 1024:
            rk = rk[:1024]

        ent: dict[str, Any] = {
            "PartitionKey": aid[:512],
            "RowKey": rk,
            "Variable": tag[:255],
            "Valor": v,
            "Unit": unit,
            "Description": desc,
            "AssetId": aid[:255],
        }
        try:
            self.table_client.create_entity(entity=ent, timeout=_azure_http_timeout_s())
            return True, ""
        except Exception as e:
            msg = str(e)
            print(f"   [Table] backlog id={rid} Variable={tag}: {e}")
            return False, msg


_BACKLOG_BATCH = 50


def _drain_unsynced_to_azure(
    db: DatabaseManager,
    azure: AzureTableTagTelemetry,
    plant: dict[str, Any],
    manifest: dict[str, Any],
    extra_meta: dict[str, tuple[str, str]] | None,
) -> tuple[int, int, str]:
    """Reintenta cola SQLite; si el envío OK, elimina la fila (solo quedan pendientes)."""
    extra_meta = {**(extra_meta or {}), **_cloud_extra_meta()}
    if not azure.table_client:
        return 0, 0, "Azure Table Storage no configurado (STORAGE_CONNECTION_STRING)"
    total_ok = 0
    total_fail = 0
    while True:
        rows = db.get_unsynced_data(limit=_BACKLOG_BATCH)
        if not rows:
            break
        for row in rows:
            ok, err = azure.send_backlog_row(plant, manifest, row, extra_meta=extra_meta)
            if ok:
                db.delete_row(row["id"])
                total_ok += 1
            else:
                total_fail += 1
                last = err or "Error desconocido"
                print(f"   [Azure] Cola detenida: {last}")
                return total_ok, total_fail, last
    return total_ok, total_fail, ""


def _failed_rows_from_eng_offline_azure(
    manifest: dict[str, Any], eng: dict[str, float], note: str
) -> list[tuple[str, float, str, str | None]]:
    """Si no hay Table Storage, todas las muestras van a SQLite con la misma nota."""
    out: list[tuple[str, float, str, str | None]] = []
    for t in _sql_rows_from_manifest(manifest, eng) + _sql_rows_alarm_extra(eng, manifest):
        out.append((t[0], t[1], t[2], note))
    return out


def _try_send_eng_to_azure(
    azure: AzureTableTagTelemetry,
    plant: dict[str, Any],
    manifest: dict[str, Any],
    eng: dict[str, float],
    extra_meta: dict[str, tuple[str, str]],
    cycle_dt: datetime,
) -> tuple[int, int, list[tuple[str, float, str, str | None]], str]:
    """
    Intenta subir todas las entidades del dict a Azure con timestamp cycle_dt.
    Devuelve (ok, fail, filas_solo_fallidas_para_sqlite, último_error).
    """
    if not azure.table_client:
        note = "Azure no configurado (STORAGE_CONNECTION_STRING)"
        failed = _failed_rows_from_eng_offline_azure(manifest, eng, note)
        return 0, len(failed), failed, note

    ents = azure.build_tag_entities(
        plant, manifest, eng, extra_meta=extra_meta, ts_utc=cycle_dt
    )
    ok_c = fail_c = 0
    failed_rows: list[tuple[str, float, str, str | None]] = []
    last_err = ""
    t_azure = _azure_http_timeout_s()
    for ent in ents:
        try:
            azure.table_client.create_entity(entity=ent, timeout=t_azure)
            ok_c += 1
        except Exception as e:
            fail_c += 1
            msg = str(e)[:2000]
            last_err = msg
            var = str(ent.get("Variable", "?"))
            print(f"   [Table] Error Variable={var}: {e}")
            failed_rows.append(
                (
                    var,
                    float(ent.get("Valor", 0.0)),
                    str(ent.get("Unit", "")),
                    msg,
                )
            )
    if ok_c and fail_c:
        print(f"   [Azure] {ok_c} enviadas, {fail_c} pendientes en SQLite")
    elif ok_c:
        print(f"   [Azure] {ok_c} entidades enviadas (timestamp muestra en RowKey)")
    return ok_c, fail_c, failed_rows, last_err


def _write_last_snapshot(payload: dict[str, Any]) -> None:
    try:
        with open(LAST_SNAPSHOT_PATH, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
    except OSError as e:
        print(f"[WARN] No se pudo escribir last_edge_snapshot.json: {e}")


def _sql_rows_from_manifest(manifest: dict[str, Any], eng: dict[str, float]) -> list[tuple[str, float, str]]:
    rows: list[tuple[str, float, str]] = []
    for entry in manifest["telemetry_map"]:
        tag = entry["tag"]
        if tag not in eng:
            continue
        v = float(eng[tag])
        if not math.isfinite(v):
            v = 0.0
        rows.append((tag, v, str(entry.get("unit", ""))))
    return rows


def _sql_rows_alarm_extra(eng: dict[str, float], manifest: dict[str, Any]) -> list[tuple[str, float, str]]:
    mtags = {e["tag"] for e in manifest["telemetry_map"]}
    rows: list[tuple[str, float, str]] = []
    for tag, raw in eng.items():
        if tag in mtags:
            continue
        if not str(tag).startswith("status_"):
            continue
        v = float(raw) if isinstance(raw, (int, float)) else 0.0
        if not math.isfinite(v):
            v = 0.0
        rows.append((tag, v, "scalar"))
    return rows


def _snapshot_payload(
    plant: dict,
    manifest: dict[str, Any],
    azure: AzureTableTagTelemetry,
    comm_ok: bool,
    regs: list[int] | None,
    eng: dict[str, float],
    rechazo: float,
    delta_p: float,
    estado_id: int,
    alerta: int,
    p_entrada: float,
    p_bomba: float,
    azure_tag_ok: int,
    azure_tag_fail: int,
    azure_entidades: list[dict[str, Any]],
    sqlite_filas_ciclo: int,
    sqlite_db_path: str,
    alarm_snapshot: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Vista PLC (hex/raw), telemetría por tag y entidades Azure (una por variable)."""
    if comm_ok and regs is not None:
        hex_map, raw_map, eng_tags = _build_modbus_views(regs, manifest)
    else:
        hex_map, raw_map, eng_tags = {}, {}, {}

    nl = _natural_language_snapshot(
        plant, estado_id, p_entrada, p_bomba, rechazo, delta_p, alerta, comm_ok
    )
    diag = _diagnostico_critico(comm_ok, alerta, estado_id)
    azure_cfg_ok = bool(azure.table_client)

    n = len(azure_entidades)
    azure_ok = azure_cfg_ok and azure_tag_fail == 0 and azure_tag_ok > 0

    return {
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "P_Entrada": p_entrada,
        "P_Bomba": p_bomba,
        "Rechazo_Pct": rechazo if rechazo >= 0.0 else -1.0,
        "Delta_P": delta_p,
        "Estado": estado_id,
        "Alerta_Activa": alerta,
        "Comm_Status": comm_ok,
        "telemetria_completa": eng,
        "modbus_registros_hex": hex_map,
        "modbus_registros_raw": raw_map,
        "modbus_ingenieria": eng_tags if eng_tags else dict(eng),
        "texto_procesado": nl,
        "diagnostico": diag,
        "azure_tabla": manifest.get("asset_metadata", {}).get("id", "RO") + " / " + azure.table_name,
        "azure_entidades": azure_entidades,
        "azure_tag_count": n,
        "azure_tag_ok": azure_tag_ok,
        "azure_tag_fail": azure_tag_fail,
        "azure_enviado_ok": azure_ok,
        "azure_configurado": azure_cfg_ok,
        "sqlite_filas_ciclo": sqlite_filas_ciclo,
        "sqlite_db_path": sqlite_db_path,
        "alarm_manager": alarm_snapshot or {},
    }


def main():
    plant = _load_plant()
    manifest = _load_manifest(plant)
    conn = plant["connectivity"]
    interval = float(plant.get("simulation_settings", {}).get("update_interval_seconds", 30))
    asset_id = plant.get("asset_metadata", {}).get("id", "RO-001")

    db = DatabaseManager()
    azure = AzureTableTagTelemetry()
    runtime = EdgeRuntimeState()
    alarm_mgr = AlarmManager(plant, interval)

    tg_queue: Queue[TelegramCallbackEvent] = Queue()

    def handle_tg(ev: TelegramCallbackEvent) -> None:
        if not ev.data.startswith("ack:"):
            return
        key = ev.data.split(":", 1)[1].strip()
        ac = ALARM_BY_CALLBACK.get(key)
        if not ac:
            return
        alarm_mgr.answer_callback_query(ev.callback_id, "Registrado")
        label = ev.user_first
        if ev.user_username:
            label = f"{label} (@{ev.user_username})"
        if alarm_mgr.apply_ack(ac, label, ev.message_id):
            alarm_mgr.edit_message_ack(ev.chat_id, ev.message_id, label, ac)

    poller = TelegramUpdatesPoller(os.getenv("TELEGRAM_BOT_TOKEN", ""), tg_queue)
    poller.start()

    plc_ip, plc_port = _plc_endpoint(conn)

    client = ModbusTcpClient(plc_ip, port=plc_port, timeout=10, retries=2)
    print(f"--- GATEWAY EDGE: {asset_id} ---")
    print(f"plant_config: {PLANT_CONFIG_PATH}")
    print(f"Modbus TCP → {plc_ip}:{plc_port} (timeout=10s)")
    print(f"asset_manifest: {len(manifest['telemetry_map'])} señales · ciclo {interval}s (lectura bloque completa)")

    while True:
        try:
            plant = _load_plant()
            alarm_mgr.configure_from_plant(plant)
            mono = time.monotonic()
            drain_callbacks(tg_queue, os.getenv("TELEGRAM_CHAT_ID", ""), handle_tg)

            connected = client.connect()
            if not connected:
                print(f"[Modbus] Sin conexión a {plc_ip}:{plc_port} — ¿simulador PLC activo en esa IP/puerto?")
                regs, comm_ok, mb_err = None, False, ""
            else:
                regs, comm_ok, mb_err = _read_modbus_block(client, manifest, plant)

            if not comm_ok or regs is None:
                if connected and mb_err:
                    print(f"[Modbus] Fallo lectura: {mb_err}")
                try:
                    client.close()
                except Exception:
                    pass
                alarm_mgr.process_comm_failure()
                alarm_mgr.maybe_heartbeat(mono)
                alarm_mgr.drain_outbound_queue()
                p_e = p_b = dp = 0.0
                est = -1
                alert = 0
                rechazo = -1.0
                eng_empty: dict[str, float] = {}
                extra_meta = {**alarm_mgr.extra_telemetry_meta(), **_cloud_extra_meta()}
                at = alarm_mgr.get_alarm_telemetry(False)
                eng_cloud = {**eng_empty, **at}
                cycle_dt = datetime.now(timezone.utc)
                cycle_ts = cycle_dt.strftime("%Y-%m-%d %H:%M:%S")
                print(
                    f"[EDGE] {cycle_ts} · PLC=OFF · "
                    f"alarmas/estado → Azure o SQLite local (HTTP {_azure_http_timeout_s()}s/entidad)"
                )

                ok_b, _fail_b, err_drain = _drain_unsynced_to_azure(
                    db, azure, plant, manifest, extra_meta
                )
                if ok_b:
                    print(f"   [Azure] Cola SQLite: {ok_b} muestras reenviadas y eliminadas de la BD local")

                ok1, _fail1, failed1, err1 = _try_send_eng_to_azure(
                    azure, plant, manifest, eng_cloud, extra_meta, cycle_dt
                )
                sqlite_n = 0
                if failed1:
                    db.save_cycle_tags(failed1, cycle_ts=cycle_ts)
                    sqlite_n += len(failed1)
                    print(
                        f"   [SQLite] {len(failed1)} filas pendientes (solo fallos Azure) · {db.db_path}"
                    )

                telemetry_ok = bool(azure.table_client and not err_drain and not failed1)
                if not azure.table_client:
                    err_note = "Azure no configurado (STORAGE_CONNECTION_STRING)"
                elif err_drain:
                    err_note = err_drain
                elif failed1:
                    err_note = (err1 or "Error al enviar telemetría/alarmas")[:2000]
                else:
                    err_note = "OK"

                extra_meta_cloud = {
                    **extra_meta,
                    TAG_CLOUD_LAST_ERROR: ("text", err_note[:500]),
                }
                status_eng = {
                    TAG_CLOUD_CONNECTED: 1.0 if telemetry_ok else 0.0,
                    TAG_CLOUD_LAST_ERROR: 0.0,
                }
                ok2, _fail2, failed2, err2 = _try_send_eng_to_azure(
                    azure, plant, manifest, status_eng, extra_meta_cloud, cycle_dt
                )
                if failed2:
                    db.save_cycle_tags(failed2, cycle_ts=cycle_ts)
                    sqlite_n += len(failed2)
                    print(f"   [SQLite] {len(failed2)} filas estado nube pendientes")

                cloud_ok = telemetry_ok and not failed2
                connected = 1.0 if cloud_ok else 0.0
                err_snap = (err2 or err_note) if (failed2 or not telemetry_ok) else "OK"
                ents: list[dict[str, Any]] = []
                snap_alarm = {
                    "telemetry": at,
                    "plc_online": False,
                    "cloud_connected": connected,
                    "cloud_last_error": err_snap,
                    "sqlite_cycle_utc": cycle_ts,
                }
                _write_last_snapshot(
                    _snapshot_payload(
                        plant,
                        manifest,
                        azure,
                        False,
                        None,
                        eng_cloud,
                        rechazo,
                        dp,
                        est,
                        alert,
                        p_e,
                        p_b,
                        ok_b + ok1 + ok2,
                        (1 if err_drain else 0) + len(failed1) + len(failed2),
                        ents,
                        sqlite_n,
                        str(db.db_path),
                        snap_alarm,
                    )
                )
                print(
                    f"[EDGE] Fin ciclo · PLC=OFF · +{sqlite_n} fila(s) en SQLite este ciclo · {db.db_path}"
                )
                time.sleep(interval)
                continue

            eng = _regs_to_engineering(regs, manifest)
            _log_modbus_ingenieria(regs, eng, manifest)
            alarm_mgr.process_comm_success(eng)
            alarm_mgr.evaluate(eng, mono)
            alarm_mgr.maybe_heartbeat(mono)
            alarm_mgr.drain_outbound_queue()
            rechazo, delta_p = _compute_kpis(eng)
            estado_id = int(round(eng.get("etapa_proceso", eng.get("estado_fsm", 0))))
            tiempo_estado = float(eng.get("tiempo_en_estado_sim_s", 0.0))
            p_entrada = _sanitize_float(eng.get("presion_entrada", 0.0))
            p_bomba = _sanitize_float(eng.get("presion_bomba", 0.0))

            _update_baseline(runtime, estado_id, tiempo_estado, delta_p, True)
            alert = _alert_active(plant, runtime, rechazo, delta_p, estado_id)

            extra_meta = {**alarm_mgr.extra_telemetry_meta(), **_cloud_extra_meta()}
            at = alarm_mgr.get_alarm_telemetry(True)
            eng_cloud = {**eng, **at}
            cycle_dt = datetime.now(timezone.utc)
            cycle_ts = cycle_dt.strftime("%Y-%m-%d %H:%M:%S")
            print(
                f"[EDGE] {cycle_ts} · PLC=ON · "
                f"telemetría → Azure o cola SQLite si falla (HTTP {_azure_http_timeout_s()}s/entidad)"
            )

            ok_b, _fail_b, err_drain = _drain_unsynced_to_azure(
                db, azure, plant, manifest, extra_meta
            )
            if ok_b:
                print(f"   [Azure] Cola SQLite: {ok_b} muestras reenviadas y eliminadas de la BD local")

            plc_azure_ents = azure.build_tag_entities(
                plant, manifest, eng_cloud, extra_meta=extra_meta, ts_utc=cycle_dt
            )
            _log_azure_plc_entities(plc_azure_ents, manifest)

            ok1, _fail1, failed1, err1 = _try_send_eng_to_azure(
                azure, plant, manifest, eng_cloud, extra_meta, cycle_dt
            )
            sqlite_n = 0
            if failed1:
                db.save_cycle_tags(failed1, cycle_ts=cycle_ts)
                sqlite_n += len(failed1)
                print(
                    f"   [SQLite] {len(failed1)} filas pendientes (solo fallos Azure) · {db.db_path}"
                )

            telemetry_ok = bool(azure.table_client and not err_drain and not failed1)
            if not azure.table_client:
                err_note = "Azure no configurado (STORAGE_CONNECTION_STRING)"
            elif err_drain:
                err_note = err_drain
            elif failed1:
                err_note = (err1 or "Error al enviar telemetría/alarmas")[:2000]
            else:
                err_note = "OK"

            extra_meta_cloud = {
                **extra_meta,
                TAG_CLOUD_LAST_ERROR: ("text", err_note[:500]),
            }
            status_eng = {
                TAG_CLOUD_CONNECTED: 1.0 if telemetry_ok else 0.0,
                TAG_CLOUD_LAST_ERROR: 0.0,
            }
            ok2, _fail2, failed2, err2 = _try_send_eng_to_azure(
                azure, plant, manifest, status_eng, extra_meta_cloud, cycle_dt
            )
            if failed2:
                db.save_cycle_tags(failed2, cycle_ts=cycle_ts)
                sqlite_n += len(failed2)
                print(f"   [SQLite] {len(failed2)} filas estado nube pendientes")

            cloud_ok = telemetry_ok and not failed2
            connected = 1.0 if cloud_ok else 0.0
            err_snap = (err2 or err_note) if (failed2 or not telemetry_ok) else "OK"
            ents: list[dict[str, Any]] = []

            snap_alarm = {
                "telemetry": at,
                "plc_online": True,
                "cloud_connected": connected,
                "cloud_last_error": err_snap,
                "sqlite_cycle_utc": cycle_ts,
            }
            _write_last_snapshot(
                _snapshot_payload(
                    plant,
                    manifest,
                    azure,
                    True,
                    regs,
                    eng,
                    rechazo,
                    delta_p,
                    estado_id,
                    alert,
                    p_entrada,
                    p_bomba,
                    ok_b + ok1 + ok2,
                    (1 if err_drain else 0) + len(failed1) + len(failed2),
                    ents,
                    sqlite_n,
                    str(db.db_path),
                    snap_alarm,
                )
            )
            print(
                f"[EDGE] Fin ciclo · PLC=ON · +{sqlite_n} fila(s) en SQLite este ciclo · {db.db_path}"
            )

        except KeyboardInterrupt:
            break
        except Exception as ex:
            print(f"[ERROR] Gateway: {ex}")

        time.sleep(interval)

    try:
        client.close()
    except Exception:
        pass
    print("\nGateway detenido.")


if __name__ == "__main__":
    main()
