import sqlite3
from pathlib import Path

# Junto al paquete edge (despliegue autocontenido)
_DB_PATH = Path(__file__).resolve().parent / "gateway_storage.db"


class DatabaseManager:
    """SQLite: cola local solo para muestras que aún no se pudieron enviar a Azure (synced=0 pendiente)."""

    def __init__(self, db_name: str | Path | None = None):
        path = Path(db_name) if db_name else _DB_PATH
        self.db_path = path
        self.conn = sqlite3.connect(str(path), check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.cursor = self.conn.cursor()
        jm = self.conn.execute("PRAGMA journal_mode").fetchone()
        if jm and str(jm[0]).upper() != "WAL":
            print(f"[DISK] SQLite: journal_mode={jm[0]} (se esperaba WAL)")
        self._ensure_schema()

    def _ensure_schema(self):
        self.cursor.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='telemetry'"
        )
        exists = self.cursor.fetchone() is not None
        if not exists:
            self._create_flat_telemetry()
            self.conn.commit()
            print(f"[DISK] SQLite (nuevo): {self.db_path} · tabla telemetry (variable, valor, unidad)")
            return

        self.cursor.execute("PRAGMA table_info(telemetry)")
        cols = {row[1] for row in self.cursor.fetchall()}
        if "variable" in cols and "valor" in cols:
            if "note" not in cols:
                self.cursor.execute("ALTER TABLE telemetry ADD COLUMN note TEXT")
                self.conn.commit()
                print(f"[DISK] SQLite: columna note añadida en {self.db_path}")
            self.conn.commit()
            return

        # Esquema antiguo (tag/value/unit o columnas KPI): archivar y crear tabla simple
        self.cursor.execute("ALTER TABLE telemetry RENAME TO telemetry_legacy_backup")
        self._create_flat_telemetry()
        self.conn.commit()
        print(
            f"[DISK] SQLite: esquema anterior renombrado a telemetry_legacy_backup; "
            f"nueva tabla telemetry en {self.db_path}"
        )

    def _create_flat_telemetry(self):
        self.cursor.execute(
            """
            CREATE TABLE telemetry (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp DATETIME DEFAULT (datetime('now', 'localtime')),
                variable TEXT NOT NULL,
                valor REAL,
                unidad TEXT,
                synced INTEGER DEFAULT 0,
                note TEXT
            )
            """
        )
        self.cursor.execute(
            "CREATE INDEX IF NOT EXISTS idx_telemetry_synced ON telemetry(synced)"
        )
        self.cursor.execute(
            "CREATE INDEX IF NOT EXISTS idx_telemetry_ts ON telemetry(timestamp)"
        )

    def save_cycle_tags(
        self,
        rows: list[tuple[str, float, str] | tuple[str, float, str, str | None]],
        cycle_ts: str | None = None,
    ) -> None:
        """N filas por ciclo: (variable, valor, unidad) o (variable, valor, unidad, note opcional)."""
        batch: list[tuple] = []
        for r in rows:
            if len(r) >= 4:
                tag, val, unit, note = r[0], r[1], r[2], r[3]
            else:
                tag, val, unit, note = r[0], r[1], r[2], None
            batch.append((tag, val, unit, note))
        if cycle_ts:
            q = """
                INSERT INTO telemetry (timestamp, variable, valor, unidad, synced, note)
                VALUES (?, ?, ?, ?, 0, ?)
            """
            self.cursor.executemany(
                q, [(cycle_ts, t, v, u, n) for (t, v, u, n) in batch]
            )
        else:
            q = "INSERT INTO telemetry (variable, valor, unidad, synced, note) VALUES (?, ?, ?, 0, ?)"
            self.cursor.executemany(q, [(t, v, u, n) for (t, v, u, n) in batch])
        self.conn.commit()

    def get_unsynced_data(self, limit=5):
        query = """
            SELECT id, timestamp, variable, valor, unidad, note
            FROM telemetry WHERE synced = 0 ORDER BY id ASC LIMIT ?
        """
        self.cursor.execute(query, (limit,))
        rows = self.cursor.fetchall()
        return [
            {
                "id": r[0],
                "timestamp": r[1],
                "tag": r[2],
                "value": r[3],
                "unit": r[4],
                "note": r[5],
            }
            for r in rows
        ]

    def mark_as_synced(self, record_id):
        query = "UPDATE telemetry SET synced = 1 WHERE id = ?"
        self.cursor.execute(query, (record_id,))
        self.conn.commit()

    def delete_row(self, record_id: int) -> None:
        """Elimina una fila ya enviada correctamente a Azure (cola solo guarda pendientes)."""
        self.cursor.execute("DELETE FROM telemetry WHERE id = ?", (record_id,))
        self.conn.commit()

    def clear_all_telemetry(self) -> None:
        """Vacía la tabla telemetry (mantiene esquema e índices)."""
        self.cursor.execute("DELETE FROM telemetry")
        self.conn.commit()
