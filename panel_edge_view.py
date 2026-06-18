"""
Panel Streamlit — Vista edge: lo que el gateway sensa (Modbus) y estado de alarmas ACK.
Solo lectura de last_edge_snapshot.json en esta carpeta. Ejecutar desde edge_gateway:
streamlit run panel_edge_view.py
"""

from __future__ import annotations

import json
from datetime import timedelta
from pathlib import Path

import streamlit as st

EDGE_HOME = Path(__file__).resolve().parent
SNAPSHOT_PATH = EDGE_HOME / "last_edge_snapshot.json"
PLANT_PATH = EDGE_HOME / "plant_config.json"

TAG_LABELS_ES = {
    "presion_entrada": "Presión alimentación",
    "presion_bomba": "Presión bomba alta",
    "presion_rechazo": "Presión rechazo",
    "caudal_permeado": "Caudal permeado",
    "caudal_rechazo": "Caudal rechazo",
    "cond_entrada": "Conductividad alimentación",
    "cond_permeado": "Conductividad permeado",
    "temperatura": "Temperatura",
    "bomba_booster": "Bomba booster",
    "bomba_alta": "Bomba alta",
    "presostato_ok": "Presostato OK",
    "tanque_lleno": "Tanque lleno",
    "falta_agua": "Falta agua",
    "alarma_general": "Alarma general (PLC)",
    "etapa_proceso": "Etapa proceso (FSM)",
    "tiempo_en_estado_sim_s": "Tiempo en estado (sim.)",
    "modo_simulacion": "Modo simulación",
    "valvula_dump": "Válvula dump",
    "status_cloud_connected": "Nube Azure conectada (1=OK)",
    "status_cloud_last_error": "Último error Azure (texto en nota)",
}


def _read_snapshot() -> dict | None:
    try:
        with open(SNAPSHOT_PATH, encoding="utf-8") as f:
            return json.load(f)
    except OSError:
        return None


def _fmt_table_cell(v) -> str:
    if v is None:
        return "—"
    if isinstance(v, bool):
        return "Sí" if v else "No"
    if isinstance(v, float):
        return f"{v:g}"
    if isinstance(v, int):
        return str(v)
    return str(v)


def _state_name(cod: int) -> str:
    try:
        with open(PLANT_PATH, encoding="utf-8") as f:
            plant = json.load(f)
        return str(plant.get("states", {}).get(str(cod), f"— ({cod})"))
    except OSError:
        return str(cod)


st.set_page_config(page_title="RO — Vista Edge", layout="wide", initial_sidebar_state="collapsed")

st.markdown(
    """
    <style>
        .block-container { padding-top: 1rem; max-width: 1200px; }
        .status-ok { color: #6bcb77; font-weight: 600; }
        .status-warn { color: #ffd93d; font-weight: 600; }
        .status-bad { color: #ff6b6b; font-weight: 600; }
        .muted { color: #888; font-size: 0.85rem; }
    </style>
    """,
    unsafe_allow_html=True,
)

st.title("Gateway edge — sensado y alarmas")
st.caption(
    "Fuente: `last_edge_snapshot.json` (generado por `gateway.py`). "
    "Modo e inyección de fallas: panel del simulador PLC."
)


@st.fragment(run_every=timedelta(seconds=4))
def _dashboard() -> None:
    snap = _read_snapshot()
    if not snap:
        st.warning(
            "No hay snapshot. Ejecutá el simulador PLC y `gateway_main.py` / `gateway.py`."
        )
        return

    comm = snap.get("Comm_Status", False)
    alert = bool(snap.get("Alerta_Activa", 0))
    diag = snap.get("diagnostico", "—")
    ts = snap.get("timestamp_utc", "—")

    m1, m2, m3 = st.columns(3)
    m1.metric("Último ciclo (UTC)", str(ts)[:19] if len(str(ts)) > 10 else ts)
    m2.metric("Modbus", "OK" if comm else "Sin PLC")
    m3.metric(
        "Azure último ciclo",
        "OK" if snap.get("azure_enviado_ok") else ("Sin PLC" if not comm else "No / N/A"),
    )

    if not comm:
        st.markdown(f'<p class="status-bad">● {diag}</p>', unsafe_allow_html=True)
    elif alert:
        st.markdown(f'<p class="status-warn">● {diag}</p>', unsafe_allow_html=True)
    else:
        st.markdown(f'<p class="status-ok">● {diag}</p>', unsafe_allow_html=True)

    est = int(snap.get("Estado", -1))
    st.caption(
        f"Estado · {_state_name(est)} · "
        f"{'Modbus OK' if comm else 'sin lectura'}"
        f"{' · alarma proceso (ΔP/rechazo)' if alert else ''}"
    )

    am = snap.get("alarm_manager") or {}
    if am:
        st.subheader("AlarmManager (edge)")
        plc_on = am.get("plc_online")
        st.caption(f"PLC online (último ciclo snapshot): **{plc_on}**")
        tel = am.get("telemetry") or {}
        if tel:
            rows = [{"Tag": k, "Valor": _fmt_table_cell(v)} for k, v in sorted(tel.items())]
            st.dataframe(rows, hide_index=True, width="stretch")

    st.divider()
    st.subheader("Holdings (como los leyó el gateway)")
    left, right = st.columns(2, gap="large")

    with left:
        hex_map = snap.get("modbus_registros_hex") or {}
        raw_map = snap.get("modbus_registros_raw") or {}
        eng = snap.get("modbus_ingenieria") or {}
        if not hex_map and comm:
            st.info("Snapshot sin mapa hex.")
        elif not comm:
            st.info("Sin lectura Modbus en el último ciclo.")
        else:
            rows = []
            for tag in sorted(hex_map.keys()):
                lab = TAG_LABELS_ES.get(tag, tag)
                rows.append(
                    {
                        "Señal": str(lab),
                        "Tag": tag,
                        "Hex": str(hex_map.get(tag, "—")),
                        "Raw": _fmt_table_cell(raw_map.get(tag)),
                        "Ingeniería": _fmt_table_cell(eng.get(tag)),
                    }
                )
            st.dataframe(rows, hide_index=True, width="stretch")

        txt = snap.get("texto_procesado") or {}
        if txt:
            st.markdown("**Texto interpretado**")
            for line in txt.values():
                st.markdown(f"- {line}")

    with right:
        st.markdown("##### Azure (payload del último ciclo)")
        cfg = snap.get("azure_configurado", False)
        ok = snap.get("azure_enviado_ok", False)
        tab = snap.get("azure_tabla", "—")
        if not comm:
            st.warning("Sin PLC: el gateway no envía tags de proceso en ese ciclo.")
        elif not cfg:
            st.info("Sin STORAGE_CONNECTION_STRING: vista del payload generado.")
        elif ok:
            st.success(f"Escritura OK → `{tab}`")
        else:
            st.error(
                f"Fallos al escribir · OK={snap.get('azure_tag_ok', 0)} "
                f"· err={snap.get('azure_tag_fail', 0)}"
            )
        ents = snap.get("azure_entidades") or []
        if ents:
            disp = []
            for ent in ents:
                disp.append(
                    {
                        "Variable": _fmt_table_cell(ent.get("Variable")),
                        "Valor": _fmt_table_cell(ent.get("Valor")),
                        "Unit": _fmt_table_cell(ent.get("Unit")),
                    }
                )
            st.dataframe(disp, hide_index=True, width="stretch")

    sf = snap.get("sqlite_filas_ciclo")
    dbp = snap.get("sqlite_db_path", "")
    if dbp:
        st.caption(f"SQLite último ciclo: **{sf if sf is not None else '—'}** filas · `{dbp}`")


_dashboard()

st.markdown(
    '<p class="muted">Actualización cada ~4 s · `last_edge_snapshot.json`</p>',
    unsafe_allow_html=True,
)
