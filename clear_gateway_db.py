"""
Vacía la tabla `telemetry` en gateway_storage.db junto a este script (mantiene esquema).
Uso: python clear_gateway_db.py (cwd = carpeta edge_gateway)
"""

from database_manager import DatabaseManager


def main() -> None:
    db = DatabaseManager()
    db.clear_all_telemetry()
    print(f"[OK] Tabla telemetry vaciada: {db.db_path}")


if __name__ == "__main__":
    main()
