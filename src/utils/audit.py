"""
Audit trail — logs every pipeline run to SQLite for tracking.
"""
import sqlite3
import json
from datetime import datetime, timezone
from pathlib import Path


class AuditLogger:
    """Records pipeline run metadata to SQLite."""

    def __init__(self, db_path: str):
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS pipeline_runs (
                    run_id TEXT PRIMARY KEY,
                    started_at TEXT NOT NULL,
                    finished_at TEXT,
                    status TEXT DEFAULT 'running',
                    layer TEXT,
                    source_name TEXT,
                    row_count_in INTEGER,
                    row_count_out INTEGER,
                    quality_score REAL,
                    metrics JSON,
                    error_message TEXT
                )
            """)
            conn.commit()

    def start_run(self, run_id: str, layer: str, source_name: str = None) -> None:
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                "INSERT INTO pipeline_runs (run_id, started_at, layer, source_name) VALUES (?, ?, ?, ?)",
                (run_id, datetime.now(timezone.utc).isoformat(), layer, source_name),
            )
            conn.commit()

    def finish_run(
        self,
        run_id: str,
        status: str = "success",
        row_count_in: int = None,
        row_count_out: int = None,
        quality_score: float = None,
        metrics: dict = None,
        error_message: str = None,
    ) -> None:
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """UPDATE pipeline_runs
                   SET finished_at=?, status=?, row_count_in=?, row_count_out=?,
                       quality_score=?, metrics=?, error_message=?
                   WHERE run_id=?""",
                (
                    datetime.now(timezone.utc).isoformat(),
                    status,
                    row_count_in,
                    row_count_out,
                    quality_score,
                    json.dumps(metrics) if metrics else None,
                    error_message,
                    run_id,
                ),
            )
            conn.commit()

    def get_recent_runs(self, limit: int = 10) -> list[dict]:
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT * FROM pipeline_runs ORDER BY started_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(row) for row in rows]
