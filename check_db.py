import sqlite3
from pathlib import Path

_DB = Path(__file__).resolve().parent / "gateway_storage.db"


def check_data():
    try:
        conn = sqlite3.connect(str(_DB))
        cursor = conn.cursor()

        cursor.execute(
            "SELECT id, timestamp, variable, valor, unidad, note FROM telemetry "
            "ORDER BY id DESC LIMIT 10"
        )
        rows = cursor.fetchall()

        print("\n--- [INSPECCIÓN DE BASE DE DATOS LOCAL] ---")
        print(f"Archivo: {_DB}")
        print(f"{'ID':<4} | {'TIMESTAMP':<22} | {'VARIABLE':<28} | {'VALOR':<10} | {'UNIT'}")
        print("-" * 85)

        for row in rows:
            note = row[5] if len(row) > 5 else ""
            extra = f" | {note[:40]}..." if note else ""
            print(
                f"{row[0]:<4} | {str(row[1]):<22} | {str(row[2]):<28} | {row[3]:<10} | {row[4]}{extra}"
            )

        conn.close()
    except Exception as e:
        print(f"Error al leer la base de datos: {e}")


if __name__ == "__main__":
    check_data()
