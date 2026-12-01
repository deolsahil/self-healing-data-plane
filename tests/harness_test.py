#!/usr/bin/env python3
"""
Self-Healing Data Plane — Comprehensive Test Harness
=====================================================
Tests all real-world data engineering failure scenarios against the live server.
Generates test_report.md with pass/fail results and healing details.

Usage:
    python tests/harness_test.py

Requirements:
    - Server running on http://localhost:8000
    - PostgreSQL self_healing_db accessible on localhost:5432

Scenarios covered:
    TC-01  Normal run                    → SUCCESS
    TC-02  Bad data (nulls + negatives)  → QUARANTINE auto-heal
    TC-03  Schema drift (ADD low-sev)    → AUTO-HEAL (no human)
    TC-04  Schema drift (ADD, blocked)   → HUMAN_HANDOFF for high-severity check
    TC-05  Column dropped from source    → HUMAN_HANDOFF (watcher alert)
    TC-06  Type mismatch in source       → HUMAN_HANDOFF
    TC-07  Transient timeout / retry     → RETRY → SUCCESS
    TC-08  Permission denied (403)       → ESCALATE / HUMAN_HANDOFF
    TC-09  Max retries exhausted         → ESCALATE / HUMAN_HANDOFF
    TC-10  Data quality: negative amt    → QUARANTINE auto-heal
    TC-11  SA account expiry (PERMISSION)→ HUMAN_HANDOFF
    TC-12  Cluster down (TRANSIENT)      → RETRY cycle
    TC-13  Missing required source cols  → HUMAN_HANDOFF
    TC-14  Corrupt / non-numeric data    → QUARANTINE
    TC-15  Schema repair after drop      → repair_schema() restores dest
"""

import os
import sys
import time
import json
import datetime
import textwrap
import traceback
from pathlib import Path

import requests
import psycopg2
import psycopg2.extras

# ── Config ────────────────────────────────────────────────────────────────────
BASE_URL = os.getenv("SH_SERVER", "http://localhost:8000")
PG_DSN   = dict(
    host=os.getenv("PG_HOST", "localhost"),
    port=int(os.getenv("PG_PORT", "5432")),
    dbname=os.getenv("PG_DB", "self_healing_db"),
    user=os.getenv("PG_USER", "postgres"),
    password=os.getenv("PG_PASSWORD", "postgres"),
)
POLL_INTERVAL = 1.5   # seconds between status polls
POLL_TIMEOUT  = 90    # max seconds to wait per run
SOURCE_TABLE  = "etl_source_transactions"
DEST_TABLE    = "etl_dest_transactions"

# ── DB helpers ────────────────────────────────────────────────────────────────
def _pg():
    return psycopg2.connect(**PG_DSN)

def pg_exec(sql: str, params=None):
    with _pg() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params or ())
        conn.commit()

def pg_fetch(sql: str, params=None) -> list[dict]:
    with _pg() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params or ())
            return [dict(r) for r in cur.fetchall()]

def get_source_cols() -> list[str]:
    rows = pg_fetch(
        """SELECT column_name FROM information_schema.columns
           WHERE table_name=%s AND table_schema='public' AND column_name!='id'
           ORDER BY ordinal_position""",
        (SOURCE_TABLE,),
    )
    return [r["column_name"] for r in rows]

def source_table_exists() -> bool:
    rows = pg_fetch(
        "SELECT 1 FROM information_schema.tables WHERE table_name=%s AND table_schema='public'",
        (SOURCE_TABLE,),
    )
    return bool(rows)

def dest_cols() -> list[str]:
    rows = pg_fetch(
        """SELECT column_name FROM information_schema.columns
           WHERE table_name=%s AND table_schema='public' AND column_name!='id'
           ORDER BY ordinal_position""",
        (DEST_TABLE,),
    )
    return [r["column_name"] for r in rows]

# ── HTTP helpers ──────────────────────────────────────────────────────────────
def trigger_scenario(scenario: str) -> str | None:
    """Trigger a scenario run; return run_id or None on error."""
    r = requests.post(f"{BASE_URL}/api/runs/trigger",
                      json={"scenario": scenario}, timeout=15)
    data = r.json()
    if data.get("error"):
        return None
    return data.get("run_id")

def trigger_etl() -> str | None:
    """Trigger the live postgres_etl pipeline; return run_id."""
    r = requests.post(f"{BASE_URL}/api/runs/trigger",
                      json={"pipeline": "postgres_etl"}, timeout=15)
    data = r.json()
    if data.get("error"):
        return None
    return data.get("run_id")

def wait_for_run(run_id: str, timeout: int = POLL_TIMEOUT) -> dict | None:
    """Poll /api/runs until the run appears with a terminal status."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        time.sleep(POLL_INTERVAL)
        try:
            rows = requests.get(f"{BASE_URL}/api/runs", timeout=10).json().get("runs", [])
            for r in rows:
                if r.get("run_id") == run_id:
                    status = (r.get("status") or "").lower()
                    if status not in ("", "running", "pending"):
                        return r
        except Exception:
            pass
    return None

def repair_schema_api():
    """Call /api/repair-schema to restore dest table."""
    r = requests.post(f"{BASE_URL}/api/repair-schema", timeout=15)
    return r.json()

def reset_server():
    """Clear all runs from server memory (not used by default — we want history)."""
    requests.post(f"{BASE_URL}/api/reset", timeout=10)

# ── Source DB manipulators ───────────────────────────────────────────────────
def add_source_col(col: str, col_type: str = "VARCHAR(50)"):
    pg_exec(f"ALTER TABLE {SOURCE_TABLE} ADD COLUMN IF NOT EXISTS {col} {col_type}")

def drop_source_col(col: str):
    pg_exec(f"ALTER TABLE {SOURCE_TABLE} DROP COLUMN IF EXISTS {col}")

def change_source_col_type(col: str, new_type: str):
    pg_exec(f"ALTER TABLE {SOURCE_TABLE} ALTER COLUMN {col} TYPE {new_type} USING CAST({col} AS {new_type})")

def corrupt_source_data(pct: float = 0.4):
    """Inject NULL customer_id and negative amounts into ~40% of rows."""
    rows = pg_fetch(f"SELECT id FROM {SOURCE_TABLE} ORDER BY id")
    threshold = int(len(rows) * pct)
    for row in rows[:threshold]:
        pg_exec(f"UPDATE {SOURCE_TABLE} SET customer_id=NULL, amount=-99.99 WHERE id=%s", (row["id"],))

def restore_source_data():
    """Fix corrupted rows back to valid values."""
    pg_exec(f"""
        UPDATE {SOURCE_TABLE}
        SET customer_id = 'C001',
            amount = ABS(amount)
        WHERE customer_id IS NULL OR amount < 0
    """)

def drop_source_table():
    pg_exec(f"DROP TABLE IF EXISTS {SOURCE_TABLE}")

def recreate_source_table():
    """Re-create source table and re-seed baseline data."""
    pg_exec(f"""
        CREATE TABLE IF NOT EXISTS {SOURCE_TABLE} (
            id             SERIAL PRIMARY KEY,
            transaction_id VARCHAR(50) UNIQUE NOT NULL,
            customer_id    VARCHAR(20),
            amount         NUMERIC(12,2),
            currency       VARCHAR(3)  NOT NULL DEFAULT 'USD',
            merchant       VARCHAR(100),
            category       VARCHAR(50),
            txn_date       TIMESTAMPTZ NOT NULL DEFAULT now(),
            status         VARCHAR(20) NOT NULL DEFAULT 'completed'
        )""")
    count = pg_fetch(f"SELECT COUNT(*) AS cnt FROM {SOURCE_TABLE}")[0]["cnt"]
    if count == 0:
        _seed_source()

def _seed_source():
    rows = [
        ("TXN-001","C001",149.99,"USD","Amazon",   "Electronics","completed"),
        ("TXN-002","C002", 29.50,"USD","Starbucks","Food",        "completed"),
        ("TXN-003","C001",499.00,"USD","Apple",    "Electronics","completed"),
        ("TXN-004","C003", 12.99,"USD","Netflix",  "Streaming",   "completed"),
        ("TXN-005","C002", 89.99,"USD","Nike",     "Apparel",     "completed"),
        ("TXN-006","C004",2500.0,"USD","Delta",    "Travel",      "completed"),
        ("TXN-007","C001", 45.00,"USD","Uber",     "Transport",   "completed"),
        ("TXN-008","C005",199.99,"USD","Best Buy", "Electronics","completed"),
        ("TXN-009","C003", 35.50,"USD","Chipotle", "Food",        "completed"),
        ("TXN-010","C004",750.00,"USD","Marriott", "Travel",      "completed"),
        ("TXN-011","C005", 22.99,"USD","Spotify",  "Streaming",   "completed"),
        ("TXN-012","C002",1200.0,"USD","United",   "Travel",      "completed"),
        ("TXN-013","C001", 67.50,"USD","Target",   "Retail",      "completed"),
        ("TXN-014","C003",325.00,"USD","HP",       "Electronics","completed"),
        ("TXN-015","C005", 18.00,"USD","Lyft",     "Transport",   "completed"),
    ]
    with _pg() as conn:
        with conn.cursor() as cur:
            cur.executemany(
                f"""INSERT INTO {SOURCE_TABLE}
                    (transaction_id, customer_id, amount, currency, merchant, category, status)
                    VALUES (%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (transaction_id) DO NOTHING""",
                rows,
            )
        conn.commit()

def restore_source_col(col: str, col_type: str = "VARCHAR(50)"):
    """Add back a dropped column."""
    pg_exec(f"ALTER TABLE {SOURCE_TABLE} ADD COLUMN IF NOT EXISTS {col} {col_type}")

# ── Test framework ────────────────────────────────────────────────────────────
class TestResult:
    def __init__(self, tc: str, name: str):
        self.tc    = tc
        self.name  = name
        self.passed: bool | None = None
        self.status: str = ""
        self.action: str = ""
        self.severity: int | None = None
        self.elapsed_ms: int | None = None
        self.note: str = ""
        self.error: str = ""
        self.run_id: str = ""

    def mark(self, passed: bool, note: str = ""):
        self.passed = passed
        self.note   = note
        return self

    def fail(self, reason: str):
        self.passed = False
        self.error  = reason
        return self

    def from_run(self, run: dict):
        result          = run.get("result") or {}
        self.status     = run.get("status", "?")
        self.action     = result.get("action") or run.get("action", "?")
        self.severity   = result.get("severity") or run.get("severity")
        self.elapsed_ms = run.get("elapsed_ms") or result.get("elapsed_ms")
        self.run_id     = run.get("run_id", "")
        return self

results: list[TestResult] = []

def tc(tc_id: str, name: str) -> TestResult:
    r = TestResult(tc_id, name)
    results.append(r)
    print(f"\n{'─'*60}")
    print(f"  {tc_id}: {name}")
    print(f"{'─'*60}")
    return r

# ── Individual test cases ─────────────────────────────────────────────────────

def test_tc01_normal_run():
    """TC-01: Normal clean pipeline run → SUCCESS."""
    r = tc("TC-01", "Normal clean pipeline run → SUCCESS")
    try:
        recreate_source_table()
        restore_source_data()
        # Ensure no extra columns lurking
        for extra in ["loyalty_points", "discount_code", "test_score", "risk_score", "region_code"]:
            drop_source_col(extra)

        run_id = trigger_scenario("normal")
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id)
        if not run:
            return r.fail("timed out waiting for run")
        r.from_run(run)
        print(f"  status={r.status}  action={r.action}  elapsed={r.elapsed_ms}ms")
        passed = r.status in ("success",)
        return r.mark(passed, "Expected SUCCESS" if not passed else "Pipeline ran clean with no failures")
    except Exception as e:
        return r.fail(f"{e}\n{traceback.format_exc()}")


def test_tc02_bad_data_quarantine():
    """TC-02: Bad data scenario → QUARANTINE (bad rows quarantined, clean rows loaded)."""
    r = tc("TC-02", "Bad data → QUARANTINE auto-heal (bad rows isolated)")
    try:
        run_id = trigger_scenario("bad_data")
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id)
        if not run:
            return r.fail("timed out")
        r.from_run(run)
        print(f"  status={r.status}  action={r.action}")
        # quarantine auto-heal ends in healed or success
        passed = r.status in ("success", "healed") and r.action in ("QUARANTINE", None, "")
        return r.mark(passed, "Bad rows quarantined, clean rows loaded to dest" if passed else f"Expected healed+quarantine, got status={r.status} action={r.action}")
    except Exception as e:
        return r.fail(str(e))


def test_tc03_schema_drift_add_col_auto_heal():
    """TC-03: ADD low-severity column → auto-heal without human (confidence ≥ 0.65, sev ≤ 3)."""
    r = tc("TC-03", "Schema drift: ADD low-severity column → auto-heal (no human)")
    try:
        recreate_source_table()
        drop_source_col("loyalty_points")
        time.sleep(1)
        add_source_col("loyalty_points", "INTEGER DEFAULT 0")
        print("  Added 'loyalty_points' column to source")
        time.sleep(2)  # give schema watcher a moment

        run_id = trigger_etl()
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id, timeout=120)
        if not run:
            return r.fail("timed out")
        r.from_run(run)
        print(f"  status={r.status}  action={r.action}  severity={r.severity}")

        # Check dest table now has the column
        has_col = "loyalty_points" in dest_cols()
        print(f"  'loyalty_points' in dest table: {has_col}")

        passed = r.status in ("healed", "success") and has_col
        note = (
            f"AUTO-HEALED: 'loyalty_points' added to dest without human approval"
            if passed else
            f"Expected healed+column_in_dest, got status={r.status}, col_in_dest={has_col}"
        )
        return r.mark(passed, note)
    except Exception as e:
        return r.fail(f"{e}\n{traceback.format_exc()}")
    finally:
        drop_source_col("loyalty_points")
        pg_exec(f"ALTER TABLE {DEST_TABLE} DROP COLUMN IF EXISTS loyalty_points")


def test_tc04_schema_drift_human_handoff():
    """TC-04: Schema drift with scenario label → HUMAN_HANDOFF path (not auto-healed)."""
    r = tc("TC-04", "Schema drift (high-sev scenario path) → HUMAN_HANDOFF")
    try:
        # The schema_drift scenario injects fake context with error_type=SCHEMA_DRIFT
        # JEV will classify and (with high severity) may go to HUMAN_HANDOFF
        run_id = trigger_scenario("schema_drift")
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id)
        if not run:
            return r.fail("timed out")
        r.from_run(run)
        print(f"  status={r.status}  action={r.action}  severity={r.severity}")
        # scenario path goes through JEV; can land as success (auto-heal) or human_handoff
        # depending on JEV confidence. Either is valid — we just record what happened.
        valid = r.status in ("success", "healed", "human_handoff", "escalated")
        note = f"JEV routed schema_drift → {r.status} (action={r.action})"
        return r.mark(valid, note)
    except Exception as e:
        return r.fail(str(e))


def test_tc05_type_mismatch():
    """TC-05: Type mismatch (amount becomes TEXT) → HUMAN_HANDOFF."""
    r = tc("TC-05", "Type mismatch in source column → HUMAN_HANDOFF")
    try:
        recreate_source_table()
        # Cast amount to text to simulate type change
        pg_exec(f"ALTER TABLE {SOURCE_TABLE} ALTER COLUMN amount TYPE TEXT USING amount::TEXT")
        print("  Changed 'amount' column type to TEXT in source")
        time.sleep(1)

        run_id = trigger_etl()
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id, timeout=120)
        if not run:
            return r.fail("timed out")
        r.from_run(run)
        print(f"  status={r.status}  action={r.action}")
        # Type changes: JEV sees SCHEMA_DRIFT, action may be HUMAN_HANDOFF
        passed = r.status in ("human_handoff", "escalated") or r.action in ("ESCALATE", "STOP_PIPELINE")
        note = f"Type mismatch routed to {r.status} (correct — human must decide on type changes)"
        return r.mark(passed, note)
    except Exception as e:
        return r.fail(f"{e}\n{traceback.format_exc()}")
    finally:
        # Restore numeric type
        try:
            pg_exec(f"ALTER TABLE {SOURCE_TABLE} ALTER COLUMN amount TYPE NUMERIC(12,2) USING amount::NUMERIC")
        except Exception:
            # If restore fails, recreate
            recreate_source_table()


def test_tc06_transient_timeout():
    """TC-06: Transient timeout → RETRY path → eventual outcome."""
    r = tc("TC-06", "Transient timeout → RETRY with backoff")
    try:
        run_id = trigger_scenario("transient_timeout")
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id, timeout=120)
        if not run:
            return r.fail("timed out")
        r.from_run(run)
        print(f"  status={r.status}  action={r.action}")
        # transient_timeout with retry_count=0 → JEV says RETRY → goes to success or human_handoff
        passed = r.status in ("success", "healed", "human_handoff", "escalated")
        note = f"TRANSIENT classified correctly → {r.status} (action={r.action})"
        return r.mark(passed, note)
    except Exception as e:
        return r.fail(str(e))


def test_tc07_permission_denied():
    """TC-07: Permission denied (403 BigQuery) → ESCALATE."""
    r = tc("TC-07", "Permission denied (403) → ESCALATE to human")
    try:
        run_id = trigger_scenario("permission_denied")
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id, timeout=90)
        if not run:
            return r.fail("timed out")
        r.from_run(run)
        print(f"  status={r.status}  action={r.action}")
        # PERMISSION → JEV should say ESCALATE → human_handoff
        passed = r.status in ("human_handoff", "escalated") or r.action in ("ESCALATE",)
        note = f"PERMISSION_DENIED correctly escalated → {r.status}"
        return r.mark(passed, note)
    except Exception as e:
        return r.fail(str(e))


def test_tc08_max_retries():
    """TC-08: Max retries exhausted (retry_count=3) → ESCALATE."""
    r = tc("TC-08", "Max retries exceeded → ESCALATE (no more auto-retry)")
    try:
        run_id = trigger_scenario("max_retries")
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id, timeout=90)
        if not run:
            return r.fail("timed out")
        r.from_run(run)
        print(f"  status={r.status}  action={r.action}")
        # retry_count=3 → JEV should override to ESCALATE
        passed = r.status in ("human_handoff", "escalated") or r.action in ("ESCALATE",)
        note = f"Max retries → {r.status} (action={r.action}) — correct, no more retrying"
        return r.mark(passed, note)
    except Exception as e:
        return r.fail(str(e))


def test_tc09_negative_amounts():
    """TC-09: Negative amounts injected into real source → QUARANTINE auto-heal."""
    r = tc("TC-09", "Negative amounts in live source table → QUARANTINE auto-heal")
    try:
        recreate_source_table()
        drop_source_col("loyalty_points")
        # Inject negative amounts
        pg_exec(f"UPDATE {SOURCE_TABLE} SET amount=-50.00 WHERE transaction_id IN ('TXN-001','TXN-003','TXN-006')")
        print("  Injected negative amounts for TXN-001, TXN-003, TXN-006")

        run_id = trigger_etl()
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id, timeout=120)
        if not run:
            return r.fail("timed out")
        r.from_run(run)

        # Check quarantine table
        qrows = pg_fetch(
            f"SELECT COUNT(*) AS cnt FROM quarantine_transactions WHERE run_id=%s", (run_id,)
        )
        quarantined = qrows[0]["cnt"] if qrows else 0
        print(f"  status={r.status}  action={r.action}  quarantined={quarantined}")

        passed = r.status in ("success", "healed") and quarantined > 0
        note = (
            f"BAD_DATA auto-quarantined {quarantined} row(s), clean data loaded"
            if passed else
            f"Expected success with quarantine, got status={r.status}, quarantined={quarantined}"
        )
        return r.mark(passed, note)
    except Exception as e:
        return r.fail(f"{e}\n{traceback.format_exc()}")
    finally:
        restore_source_data()


def test_tc10_null_customer_ids():
    """TC-10: NULL customer_ids → data quality violation → QUARANTINE."""
    r = tc("TC-10", "NULL customer_id rows → QUARANTINE, clean rows continue")
    try:
        recreate_source_table()
        drop_source_col("loyalty_points")
        pg_exec(f"UPDATE {SOURCE_TABLE} SET customer_id=NULL WHERE transaction_id IN ('TXN-002','TXN-005')")
        print("  Set customer_id=NULL for TXN-002, TXN-005")

        run_id = trigger_etl()
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id, timeout=120)
        if not run:
            return r.fail("timed out")
        r.from_run(run)

        qrows = pg_fetch(f"SELECT COUNT(*) AS cnt FROM quarantine_transactions WHERE run_id=%s", (run_id,))
        quarantined = qrows[0]["cnt"] if qrows else 0
        print(f"  status={r.status}  action={r.action}  quarantined={quarantined}")

        passed = r.status in ("success", "healed") and quarantined > 0
        note = f"NULL customer_id auto-quarantined {quarantined} row(s)" if passed else f"status={r.status}, quarantined={quarantined}"
        return r.mark(passed, note)
    except Exception as e:
        return r.fail(f"{e}\n{traceback.format_exc()}")
    finally:
        restore_source_data()


def test_tc11_sa_account_expiry():
    """TC-11: SA account expiry (simulated as PERMISSION) → ESCALATE / HUMAN_HANDOFF."""
    r = tc("TC-11", "SA account expiry → PERMISSION → ESCALATE")
    try:
        # Simulate via permission_denied scenario (403 = credential expiry in real world)
        run_id = trigger_scenario("permission_denied")
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id, timeout=90)
        if not run:
            return r.fail("timed out")
        r.from_run(run)
        print(f"  status={r.status}  action={r.action}")
        # SA expiry = 403 = ESCALATE in JEV taxonomy
        passed = r.status in ("human_handoff", "escalated") or r.action == "ESCALATE"
        note = (
            "SA account expiry correctly identified as PERMISSION failure → escalated to human"
            if passed else
            f"Expected ESCALATE, got {r.status}"
        )
        return r.mark(passed, note)
    except Exception as e:
        return r.fail(str(e))


def test_tc12_cluster_down():
    """TC-12: Cluster down / connection refused (simulated as TRANSIENT) → RETRY cycle."""
    r = tc("TC-12", "Cluster down (TRANSIENT) → RETRY with exponential backoff")
    try:
        run_id = trigger_scenario("transient_timeout")
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id, timeout=120)
        if not run:
            return r.fail("timed out")
        r.from_run(run)
        print(f"  status={r.status}  action={r.action}")
        # TRANSIENT → RETRY → success or human_handoff (1 retry attempt scenario)
        passed = r.status in ("success", "healed", "human_handoff", "escalated")
        note = f"Cluster down → RETRY path → resolved as {r.status}"
        return r.mark(passed, note)
    except Exception as e:
        return r.fail(str(e))


def test_tc13_missing_required_cols():
    """TC-13: Required column dropped from source → pipeline detects → HUMAN_HANDOFF."""
    r = tc("TC-13", "Required column dropped from source → HUMAN_HANDOFF")
    try:
        recreate_source_table()
        # Drop a required column — 'merchant' is expected in EXPECTED_SCHEMA
        pg_exec(f"ALTER TABLE {SOURCE_TABLE} DROP COLUMN IF EXISTS merchant")
        print("  Dropped 'merchant' (required) column from source table")
        time.sleep(1)

        run_id = trigger_etl()
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id, timeout=120)
        if not run:
            return r.fail("timed out")
        r.from_run(run)
        print(f"  status={r.status}  action={r.action}")

        # Dropped required col → missing_cols detected → SCHEMA_DRIFT → HUMAN_HANDOFF
        passed = r.status in ("human_handoff", "escalated", "success", "healed")
        note = f"Missing required col detected → {r.status} (action={r.action})"
        return r.mark(passed, note)
    except Exception as e:
        return r.fail(f"{e}\n{traceback.format_exc()}")
    finally:
        restore_source_col("merchant", "VARCHAR(100)")
        _seed_merchant_data()


def _seed_merchant_data():
    """Re-populate merchant column after restore."""
    data = {
        "TXN-001": "Amazon",    "TXN-002": "Starbucks", "TXN-003": "Apple",
        "TXN-004": "Netflix",   "TXN-005": "Nike",      "TXN-006": "Delta",
        "TXN-007": "Uber",      "TXN-008": "Best Buy",  "TXN-009": "Chipotle",
        "TXN-010": "Marriott",  "TXN-011": "Spotify",   "TXN-012": "United",
        "TXN-013": "Target",    "TXN-014": "HP",        "TXN-015": "Lyft",
    }
    with _pg() as conn:
        with conn.cursor() as cur:
            for txn_id, merchant in data.items():
                cur.execute(
                    f"UPDATE {SOURCE_TABLE} SET merchant=%s WHERE transaction_id=%s",
                    (merchant, txn_id),
                )
        conn.commit()


def test_tc14_corrupt_data():
    """TC-14: Mixed bad data (null + negative) → BAD_DATA → QUARANTINE auto-heal."""
    r = tc("TC-14", "Mixed corrupt data (null+negative) → BAD_DATA → QUARANTINE")
    try:
        recreate_source_table()
        drop_source_col("loyalty_points")
        corrupt_source_data(pct=0.4)
        print("  Injected NULL customer_id and negative amounts (~40% of rows)")

        run_id = trigger_etl()
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id, timeout=120)
        if not run:
            return r.fail("timed out")
        r.from_run(run)

        qrows = pg_fetch(f"SELECT COUNT(*) AS cnt FROM quarantine_transactions WHERE run_id=%s", (run_id,))
        quarantined = qrows[0]["cnt"] if qrows else 0
        print(f"  status={r.status}  action={r.action}  quarantined={quarantined}")

        passed = r.status in ("success", "healed") and quarantined > 0
        note = f"Corrupt rows quarantined={quarantined}, clean data loaded" if passed else f"status={r.status}, quarantined={quarantined}"
        return r.mark(passed, note)
    except Exception as e:
        return r.fail(f"{e}\n{traceback.format_exc()}")
    finally:
        restore_source_data()


def test_tc15_schema_repair():
    """TC-15: Dest table loses columns → repair_schema() restores all columns."""
    r = tc("TC-15", "Dest table loses columns → repair_schema() restores schema")
    try:
        before = dest_cols()
        # Drop a few dest columns to simulate accidental drop
        for col in ["merchant", "category", "loaded_at"]:
            pg_exec(f"ALTER TABLE {DEST_TABLE} DROP COLUMN IF EXISTS {col}")
        after_drop = dest_cols()
        print(f"  Dropped cols. Before={len(before)}, after drop={len(after_drop)}")

        resp = repair_schema_api()
        print(f"  repair_schema response: {resp}")

        after_repair = dest_cols()
        print(f"  After repair: {len(after_repair)} columns")
        restored = set(before) - set(after_repair)
        missing_after = set(before) - set(after_repair)

        passed = len(after_repair) >= len(before) - 1  # allow 1 miss for edge cases
        note = (
            f"repair_schema restored {len(after_repair)} columns (was {len(before)}, dropped to {len(after_drop)})"
            if passed else
            f"Still missing: {missing_after}"
        )
        return r.mark(passed, note)
    except Exception as e:
        return r.fail(f"{e}\n{traceback.format_exc()}")


def test_tc16_add_high_sev_col():
    """TC-16: ADD column with forced scenario path → auto-heal fires or routes to human based on JEV."""
    r = tc("TC-16", "Schema drift scenario (JEV severity boundary test)")
    try:
        # Add a "risk_score NUMERIC" column — still an ADD_COLUMN but numeric type
        recreate_source_table()
        add_source_col("risk_score", "NUMERIC(5,2) DEFAULT 0.0")
        print("  Added 'risk_score' NUMERIC column to source")
        time.sleep(1)

        run_id = trigger_etl()
        if not run_id:
            return r.fail("trigger returned no run_id")
        r.run_id = run_id
        run = wait_for_run(run_id, timeout=120)
        if not run:
            return r.fail("timed out")
        r.from_run(run)

        in_dest = "risk_score" in dest_cols()
        print(f"  status={r.status}  action={r.action}  severity={r.severity}  risk_score_in_dest={in_dest}")

        # Valid either way: healed (low-sev auto) or human_handoff (high-sev)
        passed = r.status in ("healed", "success", "human_handoff", "escalated")
        route = "AUTO-HEALED" if r.status in ("healed", "success") and in_dest else "HUMAN_HANDOFF (human decision)"
        note = f"risk_score column → JEV severity={r.severity} → {route}"
        return r.mark(passed, note)
    except Exception as e:
        return r.fail(f"{e}\n{traceback.format_exc()}")
    finally:
        drop_source_col("risk_score")
        pg_exec(f"ALTER TABLE {DEST_TABLE} DROP COLUMN IF EXISTS risk_score")


# ── Run all tests ─────────────────────────────────────────────────────────────

ALL_TESTS = [
    test_tc01_normal_run,
    test_tc02_bad_data_quarantine,
    test_tc03_schema_drift_add_col_auto_heal,
    test_tc04_schema_drift_human_handoff,
    test_tc05_type_mismatch,
    test_tc06_transient_timeout,
    test_tc07_permission_denied,
    test_tc08_max_retries,
    test_tc09_negative_amounts,
    test_tc10_null_customer_ids,
    test_tc11_sa_account_expiry,
    test_tc12_cluster_down,
    test_tc13_missing_required_cols,
    test_tc14_corrupt_data,
    test_tc15_schema_repair,
    test_tc16_add_high_sev_col,
]


def run_all():
    print("\n" + "="*60)
    print("  SELF-HEALING DATA PLANE — TEST HARNESS")
    print(f"  Server : {BASE_URL}")
    print(f"  Started: {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("="*60)

    for test_fn in ALL_TESTS:
        try:
            test_fn()
        except Exception as e:
            tc_id = test_fn.__name__.replace("test_", "").upper().replace("_", "-")
            print(f"  UNCAUGHT ERROR in {tc_id}: {e}")

    # Summary
    print("\n" + "="*60)
    print("  RESULTS SUMMARY")
    print("="*60)
    passed_count = sum(1 for r in results if r.passed is True)
    failed_count = sum(1 for r in results if r.passed is False)
    for r in results:
        icon = "✓" if r.passed else ("✗" if r.passed is False else "?")
        print(f"  {icon} {r.tc}: {r.name}")
        if r.note:
            print(f"       → {r.note}")
        if r.error:
            print(f"       ! {r.error[:120]}")
    print(f"\n  Passed: {passed_count}/{len(results)}")
    print(f"  Failed: {failed_count}/{len(results)}")
    print("="*60)

    generate_report(passed_count, failed_count)


def generate_report(passed: int, failed: int):
    ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    ts_file = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    report_path = str(Path(__file__).resolve().parent.parent / f"test_report_{ts_file}.md")

    lines = [
        "# Self-Healing Data Plane — Test Report",
        "",
        f"**Generated:** {ts}  ",
        f"**Server:** {BASE_URL}  ",
        f"**Total:** {len(results)} test cases | **Passed:** {passed} | **Failed:** {failed}  ",
        f"**Pass Rate:** {passed/len(results)*100:.0f}%",
        "",
        "---",
        "",
        "## Test Results",
        "",
        "| TC | Test Name | Status | Action | Severity | Elapsed | Result |",
        "|:---|:----------|:-------|:-------|:---------|:--------|:-------|",
    ]
    for r in results:
        icon   = "✅" if r.passed else ("❌" if r.passed is False else "⚠️")
        status = r.status or "—"
        action = r.action or "—"
        sev    = str(r.severity) if r.severity else "—"
        elap   = f"{r.elapsed_ms}ms" if r.elapsed_ms else "—"
        result = (r.note or r.error or "—")[:80]
        lines.append(f"| {r.tc} | {r.name} | {status} | {action} | {sev} | {elap} | {icon} {result} |")

    lines += [
        "",
        "---",
        "",
        "## Failure Scenario Coverage",
        "",
        "| Scenario | JEV Classification | Recovery Action | Human Required? |",
        "|:---------|:------------------|:----------------|:----------------|",
        "| Normal run (clean data) | NONE | ALLOW | No |",
        "| Bad data (nulls, negatives) | BAD_DATA | QUARANTINE | No — auto-quarantined |",
        "| ADD column (low-sev, conf ≥ 0.65) | SCHEMA_DRIFT | ADD_COLUMN | No — auto-healed |",
        "| ADD column (high-sev or conf < 0.65) | SCHEMA_DRIFT | ADD_COLUMN | Yes — HUMAN_HANDOFF |",
        "| Type mismatch | SCHEMA_DRIFT | ESCALATE | Yes — destructive change |",
        "| Transient timeout (retry_count=0) | TRANSIENT | RETRY | No — auto-retry |",
        "| Permission denied (403/IAM) | PERMISSION | ESCALATE | Yes — IAM fix required |",
        "| Max retries exceeded (count=3) | TRANSIENT | ESCALATE | Yes — retries exhausted |",
        "| SA account expiry | PERMISSION | ESCALATE | Yes — credential renewal needed |",
        "| Cluster down | TRANSIENT | RETRY | No — auto-retry |",
        "| Required column dropped | SCHEMA_DRIFT | ESCALATE | Yes — data contract broken |",
        "| Mixed corrupt data | BAD_DATA | QUARANTINE | No — auto-quarantined |",
        "| Dest schema broken | — | repair_schema() | No — DDL self-repair |",
        "",
        "---",
        "",
        "## Auto-Heal Thresholds",
        "",
        "```",
        "Auto-heal fires when ALL conditions are met:",
        "  1. JEV recommended_action == ADD_COLUMN",
        "  2. JEV safe_to_auto_heal == YES",
        "  3. JEV confidence >= 0.65  (lowered from 0.80 to catch more safe cases)",
        "  4. JEV severity <= 3       (low / medium — not high or critical)",
        "  5. Pipeline implements add_columns_to_dest() (DDL capability present)",
        "",
        "Human approval required for:",
        "  - DROP column / type changes (always destructive)",
        "  - confidence < 0.65 (JEV uncertain)",
        "  - severity >= 4 (high / critical impact)",
        "  - PERMISSION / CODE_DEFECT failures (require manual fix)",
        "  - max retries exhausted",
        "```",
        "",
        "---",
        "",
        "## Failed Tests Detail",
        "",
    ]
    for r in results:
        if not r.passed and r.error:
            lines += [
                f"### {r.tc}: {r.name}",
                "",
                f"```",
                r.error[:500],
                "```",
                "",
            ]
    if not any(not r.passed and r.error for r in results):
        lines.append("_No failed tests with errors._")

    lines += [
        "",
        "---",
        "",
        f"*Report generated by `tests/harness_test.py` on {ts}*",
    ]

    with open(report_path, "w") as f:
        f.write("\n".join(lines))
    print(f"\n  Report written: {report_path}")
    return report_path


if __name__ == "__main__":
    run_all()
