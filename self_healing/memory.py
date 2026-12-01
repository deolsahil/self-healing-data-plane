"""SQLite-backed failure memory — replaces Delta FAILURE_MEMORY_TABLE."""
import hashlib
import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Optional



class FailureMemory:
    def __init__(self, db_path: str = "self_healing.db"):
        self.db_path = Path(db_path)
        self._init_db()

    @contextmanager
    def _conn(self):
        con = sqlite3.connect(self.db_path)
        con.row_factory = sqlite3.Row
        try:
            yield con
            con.commit()
        finally:
            con.close()

    def _init_db(self):
        with self._conn() as con:
            con.executescript("""
                CREATE TABLE IF NOT EXISTS failure_memory (
                    event_ts      TEXT,
                    run_id        TEXT,
                    pipeline_name TEXT,
                    target_table  TEXT,
                    failure_type  TEXT,
                    drift_type    TEXT,
                    failure_signature TEXT,
                    action_taken  TEXT,
                    outcome       TEXT,
                    details       TEXT
                );
                CREATE TABLE IF NOT EXISTS healing_log (
                    healing_ts    TEXT,
                    run_id        TEXT,
                    pipeline_name TEXT,
                    target_table  TEXT,
                    failure_type  TEXT,
                    drift_type    TEXT,
                    action_taken  TEXT,
                    healing_status TEXT,
                    details       TEXT
                );
                CREATE TABLE IF NOT EXISTS schema_registry (
                    table_name  TEXT,
                    column_name TEXT,
                    data_type   TEXT,
                    recorded_ts TEXT,
                    PRIMARY KEY (table_name, column_name)
                );
                CREATE TABLE IF NOT EXISTS schema_approvals (
                    approval_id   TEXT PRIMARY KEY,
                    pipeline_name TEXT,
                    target_table  TEXT,
                    drift_type    TEXT,
                    details       TEXT,
                    status        TEXT,
                    requested_ts  TEXT,
                    approved_ts   TEXT,
                    run_id        TEXT
                );
            """)

    @staticmethod
    def build_signature(pipeline_name, target_table, failure_type, drift_type, details: dict) -> str:
        payload = {
            "pipeline_name": pipeline_name,
            "target_table": target_table,
            "failure_type": failure_type,
            "drift_type": drift_type,
            "new_columns": details.get("new_columns", {}),
            "type_mismatches": details.get("type_mismatches", {}),
            "data_anomalies": details.get("data_anomalies", {}),
        }
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, default=str).encode()
        ).hexdigest()

    def write(
        self,
        pipeline_name: str,
        target_table: str,
        failure_type: str,
        drift_type: Optional[str],
        action_taken: str,
        outcome: str,
        details: dict,
        run_id: Optional[str] = None,
    ):
        sig = self.build_signature(pipeline_name, target_table, failure_type, drift_type, details)
        with self._conn() as con:
            con.execute(
                """INSERT INTO failure_memory VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (
                    datetime.utcnow().isoformat(),
                    run_id or details.get("run_id", ""),
                    pipeline_name,
                    target_table,
                    failure_type,
                    drift_type or "",
                    sig,
                    action_taken,
                    outcome,
                    json.dumps(details, default=str),
                ),
            )

    def get_prior(self, pipeline_name: str, target_table: str, limit: int = 10) -> list[dict]:
        with self._conn() as con:
            rows = con.execute(
                """SELECT * FROM failure_memory
                   WHERE pipeline_name=? AND target_table=?
                   ORDER BY event_ts DESC LIMIT ?""",
                (pipeline_name, target_table, limit),
            ).fetchall()
        return [dict(r) for r in rows]

    def log_healing(self, run_id, pipeline_name, target_table, failure_type, drift_type, action, status, details):
        with self._conn() as con:
            con.execute(
                "INSERT INTO healing_log VALUES (?,?,?,?,?,?,?,?,?)",
                (
                    datetime.utcnow().isoformat(),
                    run_id, pipeline_name, target_table,
                    failure_type, drift_type or "", action, status,
                    json.dumps(details, default=str),
                ),
            )

    # ── schema registry ──────────────────────────────────────────────────────

    def get_registered_schema(self, table_name: str) -> dict:
        """Returns {col_name: dtype}."""
        with self._conn() as con:
            rows = con.execute(
                "SELECT column_name, data_type FROM schema_registry WHERE table_name=?",
                (table_name,),
            ).fetchall()
        return {r["column_name"]: r["data_type"] for r in rows}

    def register_schema(self, table_name: str, schema: dict):
        """Upsert {col_name: dtype} into registry."""
        ts = datetime.utcnow().isoformat()
        with self._conn() as con:
            con.executemany(
                """INSERT INTO schema_registry VALUES (?,?,?,?)
                   ON CONFLICT(table_name, column_name) DO UPDATE SET data_type=excluded.data_type""",
                [(table_name, col, dtype, ts) for col, dtype in schema.items()],
            )

    # ── approvals ────────────────────────────────────────────────────────────

    def create_approval(self, approval_id, pipeline_name, target_table, drift_type, details, run_id) -> str:
        with self._conn() as con:
            con.execute(
                "INSERT INTO schema_approvals VALUES (?,?,?,?,?,?,?,?,?)",
                (
                    approval_id, pipeline_name, target_table, drift_type or "",
                    json.dumps(details, default=str), "AWAITING_APPROVAL",
                    datetime.utcnow().isoformat(), None, run_id,
                ),
            )
        return approval_id

    def get_approved(self, target_table: str, drift_type: Optional[str]) -> Optional[str]:
        with self._conn() as con:
            row = con.execute(
                """SELECT approval_id FROM schema_approvals
                   WHERE target_table=? AND drift_type=? AND status='APPROVED'
                   ORDER BY approved_ts DESC LIMIT 1""",
                (target_table, drift_type or ""),
            ).fetchone()
        return row["approval_id"] if row else None

    def consume_approval(self, approval_id: str):
        with self._conn() as con:
            con.execute(
                "UPDATE schema_approvals SET status='CONSUMED' WHERE approval_id=? AND status='APPROVED'",
                (approval_id,),
            )
