import sqlite3
from pathlib import Path

_DB = Path(__file__).resolve().parent / "gateway_storage.db"


def auditar_sistema():
    if not _DB.is_file():
        print(f"No existe {_DB}")
        return
    conn = sqlite3.connect(str(_DB))
    cursor = conn.cursor()

    cursor.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='telemetry'"
    )
    if cursor.fetchone() is None:
        print("Tabla telemetry no existe aún (arrancá el gateway al menos una vez con PLC OK).")
        conn.close()
        return

    cursor.execute("SELECT COUNT(*) FROM telemetry")
    total = cursor.fetchone()[0]

    cursor.execute("SELECT id FROM telemetry")
    ids = [row[0] for row in cursor.fetchall()]
    saltos = []
    if len(ids) > 1:
        saltos = [i for i in range(ids[0], ids[-1] + 1) if i not in ids]

    print("\n--- [REPORTE DE AUDITORÍA DE INTEGRIDAD] ---")
    print(f"Base: {_DB}")
    print(f"Registros totales (variable/valor/unidad): {total}")
    print(f"¿Se detectaron pérdidas de paquetes?: {'SÍ' if saltos else 'NO'}")
    if saltos:
        print(f"IDs faltantes: {saltos}")
    print("-------------------------------------------\n")
    conn.close()


if __name__ == "__main__":
    auditar_sistema()
