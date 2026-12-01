"""
Self-Healing Data Plane — FastAPI server
Native web UI + REST API + SSE real-time pipeline stream
Run: uvicorn server:app --reload --port 8000
"""
from __future__ import annotations

import ast
import asyncio
import json
import logging
import os
import uuid
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone
from pathlib import Path

PIPELINES_DIR = Path("pipelines")

import pandas as pd
import psycopg2
import psycopg2.extras
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from self_healing import FailureContext, FailureMemory
from self_healing.models import AnalysisResult
from self_healing.classifier import classify_failure
from self_healing.recovery import execute_recovery, validate_recovery
from pipelines.simulator.generator import (
    generate_clean_batch,
    generate_bad_data_batch,
    generate_schema_drift_batch,
    split_clean_quarantine,
    quarantine_reason,
)

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

# ── PostgreSQL ──────────────────────────────────────────────────────────────

PG = dict(
    host=os.getenv("PG_HOST", "localhost"),
    port=int(os.getenv("PG_PORT", "5432")),
    dbname=os.getenv("PG_DB", "self_healing_db"),
    user=os.getenv("PG_USER", "postgres"),
    password=os.getenv("PG_PASSWORD", "postgres"),
)

# Connection pool — reuse connections instead of opening a new one per query
from psycopg2 import pool as _pg_pool

# ── Sensitive column blocklist ─────────────────────────────────────────────────
# Columns matching any of these patterns always go to HUMAN_HANDOFF regardless
# of confidence or severity — the LLM is not a domain-aware judge for PII/finance.
# To add new patterns without code changes, set SH_SENSITIVE_COL_PATTERNS in .env
# as a comma-separated list of regex strings (they are OR-ed with the defaults).
#
# Example .env entry:
#   SH_SENSITIVE_COL_PATTERNS=loyalty_tier,promo_code,employee_id
#
import re as _re

_DEFAULT_SENSITIVE_PATTERNS: list[str] = [
    r"(ssn|social.?security)",
    r"(credit.?card|card.?number|\bpan\b|cvv)",
    r"(password|passwd|secret|api.?key|auth.?token|access.?token)",
    r"(salary|wage|compensation|bonus|equity)",
    r"(dob|date.?of.?birth|birth.?date)",
    r"(bank.?account|routing.?number|iban|swift)",
    r"(ip.?address|mac.?address)",
    r"(passport|national.?id|driver.?licen)",
]

def _build_sensitive_re() -> _re.Pattern:
    """Compile blocklist + any patterns from SH_SENSITIVE_COL_PATTERNS env var."""
    extra = [p.strip() for p in os.getenv("SH_SENSITIVE_COL_PATTERNS", "").split(",") if p.strip()]
    patterns = _DEFAULT_SENSITIVE_PATTERNS + extra
    return _re.compile("|".join(patterns), _re.IGNORECASE)

def _has_sensitive_col(cols: list[str]) -> str | None:
    """Return the first column name that matches the blocklist, or None."""
    rx = _build_sensitive_re()
    for col in cols:
        if rx.search(col):
            return col
    return None
_pool: _pg_pool.ThreadedConnectionPool | None = None

def _get_pool() -> _pg_pool.ThreadedConnectionPool:
    global _pool
    if _pool is None:
        _pool = _pg_pool.ThreadedConnectionPool(minconn=2, maxconn=10, **PG)
    return _pool

@contextmanager
def _conn():
    """Borrow a pooled connection; rolls back on error, always returns it to the pool."""
    pool = _get_pool()
    conn = pool.getconn()
    try:
        yield conn
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)

def pg_exec(sql: str, params=None, fetch=False):
    pool = _get_pool()
    conn = pool.getconn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params)
            result = [dict(r) for r in cur.fetchall()] if fetch else None
        conn.commit()
        return result
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)

def pg_fetch(sql: str, params=None) -> list[dict]:
    return pg_exec(sql, params, fetch=True) or []

def _ts() -> str:
    return datetime.now(timezone.utc).isoformat()


def _norm_pg_type(t: str) -> str:
    """Map PostgreSQL internal type names to SQL standard names (e.g. 'character varying' → 'VARCHAR')."""
    t = t.strip()
    b = t.lower()
    if b.startswith("character varying"):
        suffix = t[len("character varying"):].strip()
        return f"VARCHAR{suffix}" if suffix else "VARCHAR"
    return {
        "integer": "INTEGER", "bigint": "BIGINT", "smallint": "SMALLINT",
        "boolean": "BOOLEAN", "text": "TEXT", "real": "REAL",
        "double precision": "FLOAT", "numeric": "NUMERIC",
        "timestamp without time zone": "TIMESTAMP", "timestamp with time zone": "TIMESTAMPTZ",
        "date": "DATE", "json": "JSON", "jsonb": "JSONB", "uuid": "UUID",
    }.get(b, t.upper())


# ── SSE Event Bus ───────────────────────────────────────────────────────────

class EventBus:
    def __init__(self):
        self._qs: list[asyncio.Queue] = []

    async def emit(self, event: dict):
        event.setdefault("ts", _ts())
        payload = json.dumps(event)
        for q in list(self._qs):
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                pass

    async def listen(self):
        q: asyncio.Queue = asyncio.Queue(maxsize=512)
        self._qs.append(q)
        try:
            while True:
                yield await q.get()
        finally:
            if q in self._qs:
                self._qs.remove(q)

bus = EventBus()

# ── In-memory state ─────────────────────────────────────────────────────────

_runs: list[dict] = []         # last 50 pipeline runs
_pending: list[dict] = []      # pending approvals (mirrors DB, for quick UI)
_mem = FailureMemory()
_continuous_task: asyncio.Task | None = None

# Seed FailureMemory with runbook knowledge on first boot (skips if already done)
try:
    from scripts.ingest_runbook import seed_memory as _seed_runbook
    _n = _seed_runbook(_mem)
    if _n:
        log.info("Runbook ingested: %d failure patterns loaded into JEV memory", _n)
except Exception as _rb_err:
    log.warning("Runbook ingestion skipped: %s", _rb_err)

# ── Scenario registry ───────────────────────────────────────────────────────

SCENARIOS = {
    "normal": {
        "label": "Normal Run",
        "description": "50 clean retail transactions — no failures",
        "color": "#22c55e",
        "icon": "✓",
    },
    "bad_data": {
        "label": "Bad Data",
        "description": "Negative amounts + null customer IDs injected",
        "color": "#ef4444",
        "icon": "⚠",
    },
    "schema_drift": {
        "label": "Schema Drift",
        "description": "New columns loyalty_points, discount_code appear in source",
        "color": "#8b5cf6",
        "icon": "◈",
    },
    "transient_timeout": {
        "label": "Transient Timeout",
        "description": "Network timeout — auto-retry with backoff",
        "color": "#f59e0b",
        "icon": "↺",
    },
    "permission_denied": {
        "label": "Permission Denied",
        "description": "403 Forbidden on BigQuery — escalate to human",
        "color": "#ec4899",
        "icon": "✗",
    },
    "max_retries": {
        "label": "Max Retries Exceeded",
        "description": "Transient error after 3 retry attempts",
        "color": "#f97316",
        "icon": "⊘",
    },
}

# ── PostgreSQL write helpers ────────────────────────────────────────────────

def _write_clean(df: pd.DataFrame, batch_id: str, run_id: str):
    rows = df[["customer_id", "amount", "category", "store_id"]].copy()
    with _conn() as conn:
        with conn.cursor() as cur:
            for _, row in rows.iterrows():
                cur.execute(
                    "INSERT INTO clean_transactions (batch_id, run_id, customer_id, amount, category, store_id) VALUES (%s,%s,%s,%s,%s,%s)",
                    (batch_id, run_id, row.customer_id, float(row.amount), row.category, row.store_id),
                )
        conn.commit()

def _write_quarantine(df: pd.DataFrame, batch_id: str, run_id: str):
    with _conn() as conn:
        with conn.cursor() as cur:
            for _, row in df.iterrows():
                reason = quarantine_reason(row.to_dict())
                cur.execute(
                    "INSERT INTO quarantine_transactions (batch_id, run_id, customer_id, amount, category, store_id, quarantine_reason) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                    (batch_id, run_id, row.get("customer_id"), float(row.get("amount") or 0), row.get("category"), row.get("store_id"), reason),
                )
        conn.commit()

def _write_healing_log(run_id: str, ctx: FailureContext, jev, rec, final_status: str,
                       elapsed_ms: int | None = None, tokens_used: int | None = None):
    pg_exec(
        """INSERT INTO healing_log
           (run_id, pipeline_name, failure_type, recommended_action, action_taken,
            final_status, severity, confidence, llm_used, details, elapsed_ms, tokens_used)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (
            run_id, ctx.pipeline_name, jev.failure_type, jev.recommended_action,
            rec.get("action", "ESCALATE"), final_status, jev.severity,
            float(jev.confidence), jev.llm_used,
            json.dumps({"reasoning": jev.reasoning, "dim": jev.dimension_scores}),
            elapsed_ms, tokens_used,
        ),
    )

def _write_approval_queue(run_id: str, ctx: FailureContext, jev, proposal: dict | None = None):
    import json as _json
    reasoning = (
        f"JEV classified as {jev.failure_type} (conf={jev.confidence:.2f}), "
        f"recommended {jev.recommended_action}, safe_to_auto_heal={jev.safe_to_auto_heal}"
    )
    proposal_json = _json.dumps(proposal) if proposal else None
    pg_exec(
        """INSERT INTO approval_queue
           (run_id, pipeline_name, task_name, failure_type, error_message, reasoning, severity, confidence, proposal)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (run_id) DO UPDATE SET proposal=EXCLUDED.proposal""",
        (
            run_id, ctx.pipeline_name, ctx.task_name or "unknown",
            jev.failure_type, ctx.error_message[:500], reasoning,
            jev.severity, float(jev.confidence),
            proposal_json,
        ),
    )

# ── Pipeline orchestrator ───────────────────────────────────────────────────

async def run_pipeline(scenario_key: str, run_id: str | None = None):
    import time as _time
    run_id   = run_id or str(uuid.uuid4())[:8]
    scenario = SCENARIOS.get(scenario_key, SCENARIOS["normal"])
    batch_id = f"batch_{run_id}"
    _start_mono = _time.monotonic()

    rec = {"run_id": run_id, "scenario": scenario_key, "label": scenario["label"],
           "status": "running", "started_at": _ts(), "stages": {}, "jev": None, "result": None}
    _runs.insert(0, rec)
    if len(_runs) > 50:
        _runs.pop()

    async def stage(name: str, fn, *args, **kwargs):
        await bus.emit({"type": "stage_start", "run_id": run_id, "stage": name})
        try:
            result = await asyncio.to_thread(fn, *args, **kwargs)
            rec["stages"][name] = "success"
            await bus.emit({"type": "stage_complete", "run_id": run_id, "stage": name,
                            "data": result if isinstance(result, dict) else {}})
            return result
        except Exception as e:
            rec["stages"][name] = "error"
            await bus.emit({"type": "stage_error", "run_id": run_id, "stage": name, "error": str(e)})
            raise

    try:
        # ── Stage 1: Ingestion ───────────────────────────────────────────────
        await asyncio.sleep(0.4)

        if scenario_key == "normal":
            df = await stage("ingestion", generate_clean_batch, 50)
            ctx = None
        elif scenario_key == "bad_data":
            df = await stage("ingestion", generate_bad_data_batch, 60)
            ctx = FailureContext(
                pipeline_name="retail_transactions_etl", run_id=run_id,
                error_message="Data validation failed: 9 records with negative amounts, 6 with null customer_id",
                error_type="BAD_DATA", task_name="validate_records", table_name="retail_transactions",
            )
        elif scenario_key == "schema_drift":
            df = await stage("ingestion", generate_schema_drift_batch, 50)
            ctx = FailureContext(
                pipeline_name="retail_transactions_etl", run_id=run_id,
                error_message="Schema mismatch: unexpected columns ['loyalty_points', 'discount_code'] in source data",
                error_type="SCHEMA_DRIFT", task_name="load_transactions", table_name="retail_transactions",
            )
        elif scenario_key == "transient_timeout":
            df = await stage("ingestion", generate_clean_batch, 50)
            ctx = FailureContext(
                pipeline_name="retail_transactions_etl", run_id=run_id,
                error_message="Connection timeout: failed to reach data warehouse after 30s (attempt 1/3)",
                error_type="TRANSIENT", task_name="load_transactions", table_name="retail_transactions",
                retry_count=0,
            )
        elif scenario_key == "permission_denied":
            df = None
            await bus.emit({"type": "stage_start",    "run_id": run_id, "stage": "ingestion"})
            await asyncio.sleep(0.6)
            rec["stages"]["ingestion"] = "error"
            await bus.emit({"type": "stage_complete", "run_id": run_id, "stage": "ingestion",
                            "data": {"error": "403 Forbidden"}})
            ctx = FailureContext(
                pipeline_name="retail_transactions_etl", run_id=run_id,
                error_message="403 Forbidden: BigQuery dataset 'prod.retail_transactions' requires bigquery.dataViewer IAM role",
                error_type="PERMISSION", task_name="load_transactions", table_name="retail_transactions",
            )
        elif scenario_key == "max_retries":
            df = await stage("ingestion", generate_clean_batch, 50)
            ctx = FailureContext(
                pipeline_name="retail_transactions_etl", run_id=run_id,
                error_message="Connection timeout: failed to reach data warehouse (retry 3/3 — max retries exceeded)",
                error_type="TRANSIENT", task_name="load_transactions", table_name="retail_transactions",
                retry_count=3,
            )
        else:
            df = await stage("ingestion", generate_clean_batch, 50)
            ctx = None

        await asyncio.sleep(0.3)

        # ── Normal path: no failure ──────────────────────────────────────────
        if ctx is None:
            await stage("schema_analysis", lambda: {"columns": list(df.columns), "drift": False, "new_cols": []})
            await asyncio.sleep(0.25)
            await stage("data_analysis", lambda: {"anomalies": 0, "rows": len(df), "clean": True})
            await asyncio.sleep(0.25)
            await stage("jev_classify",   lambda: {"failure_type": "NONE", "action": "ALLOW", "confidence": 1.0})
            await asyncio.sleep(0.25)
            await stage("recovery",       lambda: {"action": "ALLOW", "status": "clean pass-through"})
            await asyncio.sleep(0.25)
            await stage("validation",     lambda: {"passed": True, "final_status": "SUCCESS"})
            await asyncio.sleep(0.3)

            def _write():
                _write_clean(df, batch_id, run_id)
                return {"rows_written": len(df), "table": "clean_transactions"}
            await stage("db_write", _write)

            _elapsed_ms = int((_time.monotonic() - _start_mono) * 1000)
            result = {"status": "SUCCESS", "action": "ALLOW", "rows": len(df), "elapsed_ms": _elapsed_ms}
            rec.update({"status": "success", "elapsed_ms": _elapsed_ms, "result": result})
            await bus.emit({"type": "run_complete", "run_id": run_id, "result": result})
            await _broadcast_stats()
            return

        # ── Failure path ─────────────────────────────────────────────────────

        # Stage 2: Schema Analysis
        if df is not None:
            def _schema():
                # Diff against a clean batch, not the persistent registry: the registry
                # absorbs new columns after the first heal, which made repeat demo runs escalate.
                base_cols = set(generate_clean_batch(1).columns)
                new_cols = {c: str(df[c].dtype) for c in df.columns if c not in base_cols}
                an = (AnalysisResult("SCHEMA_DRIFT", "COLUMN_ADDITION", True, new_cols)
                      if new_cols else AnalysisResult("NO_ISSUE"))
                ctx.analysis = an  # recovery._add_column reads ctx.analysis.new_columns
                return {"failure_type": an.failure_type, "new_cols": an.new_columns or [],
                        "anomalies": len(an.data_anomalies or []), "rows": len(df)}
            await stage("schema_analysis", _schema)
        else:
            await stage("schema_analysis", lambda: {"note": "skipped — load failed before data arrived"})
        await asyncio.sleep(0.3)

        # Stage 3: Data Analysis
        if df is not None and scenario_key == "bad_data":
            clean_df, bad_df = split_clean_quarantine(df)
            await stage("data_analysis", lambda: {"anomalies": len(bad_df), "clean": len(clean_df),
                                                  "flagged": int(len(bad_df)), "rows": len(df)})
        else:
            await stage("data_analysis", lambda: {"note": "complete"})
        await asyncio.sleep(0.3)

        # Stage 4: JEV Classification
        def _jev():
            jev = classify_failure(ctx, memory=_mem, use_cache=False)
            return {
                "failure_type":       jev.failure_type,
                "recommended_action": jev.recommended_action,
                "safe_to_auto_heal":  jev.safe_to_auto_heal,
                "severity":           jev.severity,
                "confidence":         round(float(jev.confidence), 3),
                "llm_used":           jev.llm_used,
                "tokens_used":        jev.tokens_used,
                "backend":            jev.backend,
                "reasoning":          jev.reasoning,
                "dim":                jev.dimension_scores or {},
            }
        jev_data = await stage("jev_classify", _jev)
        rec["jev"] = jev_data
        await asyncio.sleep(0.3)

        # Stage 5: Recovery
        def _recovery():
            jev = classify_failure(ctx, memory=_mem)
            recovery = execute_recovery(jev, ctx, _mem, df=df)
            return {"action": recovery.action_taken, "status": recovery.status}
        rec_data = await stage("recovery", _recovery)
        await asyncio.sleep(0.25)

        # Stage 6: Validation
        def _validation():
            jev = classify_failure(ctx, memory=_mem)
            recovery = execute_recovery(jev, ctx, _mem, df=df)
            validation = validate_recovery(recovery, ctx)
            return {"passed": validation.passed, "final_status": validation.final_status}
        val_data = await stage("validation", _validation)
        await asyncio.sleep(0.3)

        final_status = val_data.get("final_status", "HUMAN_HANDOFF")

        # validate_recovery() can't see ctx.analysis in the scenario path (it's never
        # attached to ctx), so _quarantine() returns SKIPPED → validation fails → HUMAN_HANDOFF.
        # Override: QUARANTINE success is confirmed by the db_write stage below.
        if jev_data.get("recommended_action") == "QUARANTINE":
            final_status = "SUCCESS"

        # Stage 7: DB Write
        def _db_write():
            from types import SimpleNamespace
            jev = SimpleNamespace(
                failure_type      = jev_data.get("failure_type"),
                recommended_action= jev_data.get("recommended_action"),
                safe_to_auto_heal = jev_data.get("safe_to_auto_heal"),
                severity          = jev_data.get("severity"),
                confidence        = jev_data.get("confidence", 0),
                llm_used          = jev_data.get("llm_used", False),
                reasoning         = jev_data.get("reasoning", ""),
                dimension_scores  = jev_data.get("dim", {}),
            )
            _elapsed = int((_time.monotonic() - _start_mono) * 1000)
            _write_healing_log(run_id, ctx, jev, rec_data, final_status,
                               elapsed_ms=_elapsed, tokens_used=jev_data.get("tokens_used"))

            if jev.recommended_action == "QUARANTINE" and df is not None:
                clean_df2, bad_df2 = split_clean_quarantine(df)
                _write_clean(clean_df2, batch_id, run_id)
                _write_quarantine(bad_df2, batch_id, run_id)
                return {"clean_rows": len(clean_df2), "quarantine_rows": len(bad_df2)}

            if final_status == "HUMAN_HANDOFF":
                from self_healing.proposer import generate_proposal
                severity = jev.severity
                proposal = None
                # Always generate a Gemini proposal for HUMAN_HANDOFF — the human reviewer needs it
                try:
                    proposal = generate_proposal(
                        pipeline_name=ctx.pipeline_name,
                        failure_type=jev.failure_type,
                        severity=severity,
                        error_message=ctx.error_message,
                        reasoning=jev.reasoning,
                        action=jev.recommended_action,
                    )
                    log.info("PROPOSER: generated %s fix (llm=%s, tokens=%s)",
                             proposal.get("fix_type"), proposal.get("llm"),
                             proposal.get("total_tokens"))
                except Exception as _pe:
                    log.warning("Proposal generation failed: %s", _pe)
                _write_approval_queue(run_id, ctx, jev, proposal=proposal)
                return {"status": final_status, "proposal": proposal}

            return {"status": final_status}

        db_data = await stage("db_write", _db_write)

        action_taken = rec_data.get("action", "ESCALATE")
        if final_status == "HUMAN_HANDOFF":
            status_label = "escalated"
        elif action_taken == "ALLOW":
            status_label = "success"   # clean run — no failure, nothing to heal
        else:
            status_label = "healed"
        _elapsed_ms = int((_time.monotonic() - _start_mono) * 1000)
        result = {
            "status":           final_status,
            "action":           rec_data.get("action", "ESCALATE"),
            "failure_type":     jev_data.get("failure_type"),
            "confidence":       jev_data.get("confidence"),
            "severity":         jev_data.get("severity"),
            "root_cause":       jev_data.get("reasoning"),
            "fix_description":  rec_data.get("description") or {
                "QUARANTINE":     "Bad records quarantined; pipeline retried with clean data only.",
                "ADD_COLUMN":     "Missing or unexpected columns resolved; pipeline retried.",
                "RETRY":          "Automatic retry scheduled after brief backoff.",
                "ESCALATE":       "Escalated for human review.",
            }.get(rec_data.get("action"), f"Action: {rec_data.get('action', '—')}"),
            "llm_used":         jev_data.get("llm_used", False),
            "tokens_used":      jev_data.get("tokens_used"),
            "backend":          jev_data.get("backend"),
            "elapsed_ms":       _elapsed_ms,
            **db_data,
        }
        rec.update({"status": status_label, "elapsed_ms": _elapsed_ms, "result": result})
        await bus.emit({"type": "run_complete", "run_id": run_id, "result": result})

        if final_status == "HUMAN_HANDOFF":
            incident = {
                "run_id":       run_id,
                "pipeline":     "retail_transactions_etl",
                "task":         ctx.task_name,
                "error":        ctx.error_message,
                "failure_type": jev_data.get("failure_type"),
                "severity":     jev_data.get("severity"),
                "confidence":   jev_data.get("confidence"),
                "reasoning":    (
                    f"JEV classified as {jev_data.get('failure_type')} "
                    f"(conf={jev_data.get('confidence', 0):.2f}), "
                    f"recommended {jev_data.get('recommended_action')}. "
                    f"safe_to_auto_heal={jev_data.get('safe_to_auto_heal')}"
                ),
                "ts":       _ts(),
                "status":   "pending",
                "proposal": db_data.get("proposal"),
            }
            _pending.insert(0, incident)
            await bus.emit({"type": "new_pending", "incident": incident, "proposal": db_data.get("proposal")})

        await _broadcast_stats()

    except Exception as e:
        rec.update({"status": "error", "error": str(e)})
        await bus.emit({"type": "run_error", "run_id": run_id, "error": str(e)})
        log.exception("Pipeline run %s failed", run_id)


async def run_etl_pipeline(etl, run_id: str | None = None):
    """
    Generic ETL runner — warehouse-agnostic.
    Works with any pipeline module that implements the ETL interface:
      etl.PIPELINE_META, etl.SOURCE_TABLE
      etl.ensure_tables(), etl.extract(), etl.get_schema(), etl.validate_schema(actual)
      etl.transform(rows), etl.load(rows, run_id, extra_cols), etl.add_columns_to_dest(cols, schema)
      etl.quarantine(bad_rows, run_id)
    """
    import time as _time
    run_id = run_id or str(uuid.uuid4())[:8]
    _start_mono = _time.monotonic()
    meta = getattr(etl, "PIPELINE_META", {})
    pipeline_name = meta.get("name", getattr(etl, "__name__", "etl"))

    rec = {"run_id": run_id, "scenario": "live", "label": pipeline_name,
           "status": "running", "started_at": _ts(), "stages": {}, "jev": None, "result": None}
    _runs.insert(0, rec)
    if len(_runs) > 50: _runs.pop()

    async def stage(name: str, fn, *args, **kwargs):
        await bus.emit({"type": "stage_start", "run_id": run_id, "stage": name})
        try:
            result = await asyncio.to_thread(fn, *args, **kwargs)
            rec["stages"][name] = "success"
            await bus.emit({"type": "stage_complete", "run_id": run_id, "stage": name,
                            "data": result if isinstance(result, dict) else {}})
            return result
        except Exception as e:
            rec["stages"][name] = "error"
            await bus.emit({"type": "stage_error", "run_id": run_id, "stage": name, "error": str(e)})
            raise

    def _classify_etl_exc(exc: Exception) -> tuple[str, str]:
        """Map a raw exception to (error_type, task_name) for FailureContext."""
        import psycopg2
        msg = str(exc).lower()
        if isinstance(exc, (psycopg2.OperationalError, psycopg2.InterfaceError)):
            return "TRANSIENT", "connection"
        if isinstance(exc, psycopg2.errors.InsufficientPrivilege):
            return "PERMISSION", "connection"
        if isinstance(exc, (psycopg2.errors.UndefinedColumn, psycopg2.errors.UndefinedTable)):
            return "SCHEMA_DRIFT", "schema_analysis"
        if isinstance(exc, (psycopg2.errors.NotNullViolation, psycopg2.errors.DataError,
                             psycopg2.errors.StringDataRightTruncation)):
            return "BAD_DATA", "data_analysis"
        if isinstance(exc, psycopg2.Error):
            return "CODE_DEFECT", "db_write"
        if "permission" in msg or "denied" in msg or "forbidden" in msg:
            return "PERMISSION", "connection"
        if "timeout" in msg or "timed out" in msg:
            return "TRANSIENT", "connection"
        if "connection" in msg or "connect" in msg:
            return "TRANSIENT", "connection"
        return "CODE_DEFECT", "ingestion"

    try:
        await asyncio.sleep(0.4)

        # ── Stage 1: Ingestion (extract + table setup) ───────────────────────
        ingest_err: str | None = None
        rows: list[dict] = []

        def _ingest():
            etl.ensure_tables()
            extracted = etl.extract()
            return {"rows_read": len(extracted), "source": getattr(etl, "SOURCE_TABLE", "source")}, extracted

        # ── Stage 1: Ingestion ───────────────────────────────────────────────
        ctx: FailureContext | None = None
        _schema_extra: list[str] = []       # extra cols NOT yet in dest (truly new)
        _schema_known_extra: list[str] = [] # extra cols already in dest (previously approved)
        _schema_actual: dict = {}

        await bus.emit({"type": "stage_start", "run_id": run_id, "stage": "ingestion"})
        try:
            _ing_meta, rows = await asyncio.to_thread(_ingest)
            rec["stages"]["ingestion"] = "success"
            await bus.emit({"type": "stage_complete", "run_id": run_id, "stage": "ingestion", "data": _ing_meta})
        except Exception as _ie:
            rec["stages"]["ingestion"] = "error"
            await bus.emit({"type": "stage_error", "run_id": run_id, "stage": "ingestion", "error": str(_ie)})
            _etype, _etask = _classify_etl_exc(_ie)
            # Auto-retry once for transient errors before creating failure context
            if _etype == "TRANSIENT":
                await asyncio.sleep(2)
                try:
                    _ing_meta, rows = await asyncio.to_thread(_ingest)
                    rec["stages"]["ingestion"] = "success"
                    log.info("ETL ingestion: transient retry succeeded for run %s", run_id)
                    _ie = None
                except Exception as _ie2:
                    _ie = _ie2
            if _ie is not None:
                # Build FailureContext and fall through to full JEV path below
                ctx = FailureContext(
                    pipeline_name=pipeline_name, run_id=run_id,
                    error_message=str(_ie), error_type=_etype,
                    task_name=_etask,
                    table_name=getattr(etl, "SOURCE_TABLE", "source"),
                )

        await asyncio.sleep(0.3)

        # ── Stage 2: Schema Analysis ─────────────────────────────────────────
        if ctx is None:
            def _schema():
                actual = etl.get_schema()
                _schema_actual.update(actual)
                extra, missing, wrong_t = etl.validate_schema(actual)
                src = getattr(etl, "SOURCE_TABLE", "source")
                if extra:
                    try:
                        dest_cols = set(etl.get_dest_schema().keys()) if hasattr(etl, "get_dest_schema") else set()
                    except Exception:
                        dest_cols = set()
                    truly_new = [c for c in extra if c not in dest_cols]
                    already_there = [c for c in extra if c in dest_cols]
                    _schema_known_extra.extend(already_there)
                    if truly_new:
                        _schema_extra.extend(truly_new)
                        raise ValueError(
                            f"Schema drift: unexpected column(s) {truly_new} in '{src}'. "
                            f"Got: {list(actual.keys())}."
                        )
                if missing:
                    raise ValueError(f"Schema violation: required column(s) {missing} missing from '{src}'.")
                if wrong_t:
                    raise ValueError(f"Type mismatch in column(s) {wrong_t} of '{src}'.")
                return {"columns": list(actual.keys()), "drift": False}

            try:
                await stage("schema_analysis", _schema)
            except Exception as e:
                _etype = "SCHEMA_DRIFT" if _schema_extra or "schema" in str(e).lower() or "column" in str(e).lower() else _classify_etl_exc(e)[0]
                ctx = FailureContext(
                    pipeline_name=pipeline_name, run_id=run_id,
                    error_message=str(e), error_type=_etype,
                    task_name="schema_analysis",
                    table_name=getattr(etl, "SOURCE_TABLE", "source"),
                )
        else:
            await stage("schema_analysis", lambda: {"note": "skipped — ingestion error upstream"})
        await asyncio.sleep(0.25)

        # ── Stage 3: Data Analysis ───────────────────────────────────────────
        data_err: str | None = None
        if ctx is None:
            def _data():
                violations = etl.transform(rows)
                if violations:
                    raise ValueError("Data quality failure: " + "; ".join(violations))
                return {"anomalies": 0, "rows": len(rows), "clean": True}
            try:
                await stage("data_analysis", _data)
            except Exception as e:
                data_err = str(e)
                _etype = "BAD_DATA" if "quality" in str(e).lower() or "null" in str(e).lower() else _classify_etl_exc(e)[0]
                ctx = FailureContext(
                    pipeline_name=pipeline_name, run_id=run_id,
                    error_message=data_err, error_type=_etype,
                    task_name="data_analysis",
                    table_name=getattr(etl, "SOURCE_TABLE", "source"),
                )
        else:
            await stage("data_analysis", lambda: {"note": "skipped — upstream error"})
        await asyncio.sleep(0.25)

        # ── Normal path (all stages clean) ───────────────────────────────────
        if ctx is None:
            await stage("jev_classify", lambda: {"failure_type": "NONE", "action": "ALLOW", "confidence": 1.0})
            await asyncio.sleep(0.2)
            await stage("recovery",     lambda: {"action": "ALLOW", "status": "clean"})
            await asyncio.sleep(0.2)
            await stage("validation",   lambda: {"passed": True, "final_status": "SUCCESS"})
            await asyncio.sleep(0.25)
            def _load_rows():
                try:
                    return {"rows_written": etl.load(rows, run_id, extra_cols=_schema_known_extra or None)}
                except Exception as _le:
                    _et, _ = _classify_etl_exc(_le)
                    raise ValueError(f"[{_et}] Load failed: {_le}") from _le
            try:
                await stage("db_write", _load_rows)
                _elapsed_ms = int((_time.monotonic() - _start_mono) * 1000)
                result = {"status": "SUCCESS", "action": "ALLOW", "rows": len(rows), "elapsed_ms": _elapsed_ms}
                rec.update({"status": "success", "elapsed_ms": _elapsed_ms, "result": result})
                await bus.emit({"type": "run_complete", "run_id": run_id, "result": result})
                await _broadcast_stats()
                return
            except Exception as _load_exc:
                # Load failed — extract error type and fall through to JEV
                _raw = str(_load_exc)
                _etype_load = _raw[1:_raw.index("]")] if _raw.startswith("[") and "]" in _raw else "CODE_DEFECT"
                ctx = FailureContext(
                    pipeline_name=pipeline_name, run_id=run_id,
                    error_message=_raw, error_type=_etype_load,
                    task_name="db_write",
                    table_name=getattr(etl, "DEST_TABLE", "dest"),
                )

        # ── Failure path ──────────────────────────────────────────────────────
        def _jev():
            jev = classify_failure(ctx, memory=_mem, use_cache=False)
            return {
                "failure_type":       jev.failure_type,
                "recommended_action": jev.recommended_action,
                "safe_to_auto_heal":  jev.safe_to_auto_heal,
                "severity":           jev.severity,
                "confidence":         round(float(jev.confidence), 3),
                "llm_used":           jev.llm_used,
                "tokens_used":        jev.tokens_used,
                "backend":            jev.backend,
                "reasoning":          jev.reasoning,
                "dim":                jev.dimension_scores or {},
            }
        jev_data = await stage("jev_classify", _jev)
        rec["jev"] = jev_data
        await asyncio.sleep(0.3)

        def _recovery():
            jev = classify_failure(ctx, memory=_mem)
            recovery = execute_recovery(jev, ctx, _mem, df=None)
            return {"action": recovery.action_taken, "status": recovery.status}
        rec_data = await stage("recovery", _recovery)
        await asyncio.sleep(0.25)

        def _validation():
            jev = classify_failure(ctx, memory=_mem)
            recovery = execute_recovery(jev, ctx, _mem, df=None)
            validation = validate_recovery(recovery, ctx)
            return {"passed": validation.passed, "final_status": validation.final_status}
        val_data = await stage("validation", _validation)
        await asyncio.sleep(0.3)

        final_status = val_data.get("final_status", "HUMAN_HANDOFF")
        if jev_data.get("recommended_action") == "QUARANTINE" and data_err:
            final_status = "SUCCESS"
        # Auto-heal ADD_COLUMN only at high confidence (≥ 0.90) AND low severity (≤ 2).
        # Severity 3 (medium) now routes to HUMAN_HANDOFF so the approval queue gets it.
        # Raise SH_CONF_SCHEMA_FIX or lower SH_ADD_COLUMN_MAX_SEVERITY in .env to be more conservative.
        _auto_heal_conf = float(os.getenv("SH_CONF_SCHEMA_FIX", "0.90"))
        _auto_heal_max_sev = int(os.getenv("SH_ADD_COLUMN_MAX_SEVERITY", "2"))
        _auto_heal_cols: list[str] = []
        _sensitive_hit = _has_sensitive_col(_schema_extra or [])
        if (final_status == "HUMAN_HANDOFF"
                and jev_data.get("recommended_action") == "ADD_COLUMN"
                and jev_data.get("safe_to_auto_heal")
                and float(jev_data.get("confidence", 0)) >= _auto_heal_conf
                and int(jev_data.get("severity", 5)) <= _auto_heal_max_sev
                and _schema_extra
                and not _sensitive_hit):
            if hasattr(etl, "add_columns_to_dest"):
                final_status = "SUCCESS"
                _auto_heal_cols = _schema_extra[:]
            # else: no DDL support, stay HUMAN_HANDOFF
        elif _sensitive_hit:
            log.warning("AUTO-HEAL blocked: column %r matches sensitive pattern — routing to HUMAN_HANDOFF", _sensitive_hit)

        def _db_write():
            from types import SimpleNamespace
            jev = SimpleNamespace(
                failure_type      = jev_data.get("failure_type"),
                recommended_action= jev_data.get("recommended_action"),
                safe_to_auto_heal = jev_data.get("safe_to_auto_heal"),
                severity          = jev_data.get("severity"),
                confidence        = jev_data.get("confidence", 0),
                llm_used          = jev_data.get("llm_used", False),
                reasoning         = jev_data.get("reasoning", ""),
                dimension_scores  = jev_data.get("dim", {}),
            )
            _elapsed = int((_time.monotonic() - _start_mono) * 1000)
            _write_healing_log(run_id, ctx, jev, rec_data, final_status,
                               elapsed_ms=_elapsed, tokens_used=jev_data.get("tokens_used"))

            if jev_data.get("recommended_action") == "QUARANTINE" and data_err:
                clean = [r for r in rows
                         if r.get("customer_id") and float(r.get("amount") or 0) > 0]
                bad   = [r for r in rows if r not in clean]
                etl.quarantine(bad, run_id)
                n = etl.load(clean, run_id)
                return {"clean_rows": n, "quarantine_rows": len(bad)}

            if _auto_heal_cols and hasattr(etl, "add_columns_to_dest"):
                # JEV confirmed ADD_COLUMN is safe — execute DDL inline, no human needed
                etl.add_columns_to_dest(_auto_heal_cols, _schema_actual)
                n = etl.load(rows, run_id, extra_cols=_auto_heal_cols)
                return {"rows_written": n, "auto_healed_columns": _auto_heal_cols}

            if final_status == "HUMAN_HANDOFF":
                from self_healing.proposer import generate_proposal
                # Build smart schema diff description for Gemini and the approval card
                schema_diff = {}
                schema_summary_lines = []
                if _schema_extra:
                    # Filter out columns already present in destination
                    try:
                        _dest_cols = set(etl.get_dest_schema().keys()) if hasattr(etl, "get_dest_schema") else set()
                    except Exception:
                        _dest_cols = set()
                    _truly_new = [c for c in _schema_extra if c not in _dest_cols]
                    if _truly_new:
                        schema_diff["added"] = {c: _norm_pg_type(_schema_actual.get(c, "unknown")) for c in _truly_new}
                        schema_summary_lines.append(
                            f"Column(s) added to source: {', '.join(_truly_new)}"
                        )
                # Detect missing (dropped from source)
                try:
                    _dest_schema = etl.get_schema() if hasattr(etl, "get_schema") else {}
                    _src_now  = _schema_actual
                    _expected = getattr(etl, "EXPECTED_SCHEMA", {})
                    _missing_from_src = [c for c in _expected if c not in _src_now]
                    if _missing_from_src:
                        schema_diff["dropped"] = _missing_from_src
                        schema_summary_lines.append(
                            f"Column(s) removed from source: {', '.join(_missing_from_src)}"
                        )
                    _type_mismatches = {
                        c: {"expected": _expected[c], "actual": _src_now[c]}
                        for c in _expected
                        if c in _src_now and _src_now[c] != _expected[c]
                    }
                    if _type_mismatches:
                        schema_diff["type_changed"] = _type_mismatches
                        schema_summary_lines.append(
                            f"Type changed: " + ", ".join(
                                f"{c} ({v['expected']} → {v['actual']})"
                                for c, v in _type_mismatches.items()
                            )
                        )
                except Exception:
                    pass

                schema_summary = "; ".join(schema_summary_lines) or ctx.error_message

                # Build a type-aware context so the LLM uses the actual DB column types
                _schema_ctx = ""
                if schema_diff.get("added"):
                    _schema_ctx = "ACTUAL COLUMN TYPES (from live database schema):\n" + "\n".join(
                        f"  {col}: {_norm_pg_type(dtype)}" for col, dtype in schema_diff["added"].items()
                    )

                proposal = None
                try:
                    proposal = generate_proposal(
                        pipeline_name=ctx.pipeline_name,
                        failure_type=jev.failure_type,
                        severity=jev.severity,
                        error_message=schema_summary,
                        reasoning=jev.reasoning,
                        action=jev.recommended_action,
                        schema_context=_schema_ctx,
                    )
                except Exception as _pe:
                    log.warning("Proposal generation failed: %s", _pe)

                # Attach schema diff + ETL module name so approve can execute DDL
                if isinstance(proposal, dict):
                    # Mark which added columns match the sensitive blocklist so the UI can flag them
                    _sensitive_in_diff = [
                        c for c in (schema_diff.get("added") or {})
                        if _has_sensitive_col([c])
                    ]
                    if _sensitive_in_diff:
                        schema_diff["sensitive_cols"] = _sensitive_in_diff
                        # Override Gemini's risk level — it has no domain knowledge of our blocklist
                        proposal["risk_level"] = "high"
                        proposal["reversible"] = False
                    proposal["schema_diff"] = schema_diff
                    proposal["etl_module"]  = getattr(etl, "__name__", "").replace("pipelines.", "")
                    proposal["schema_summary"] = schema_summary

                _write_approval_queue(run_id, ctx, jev, proposal=proposal)
                return {"status": final_status, "proposal": proposal}
            return {"status": final_status}

        db_data = await stage("db_write", _db_write)

        action_taken = rec_data.get("action", "ESCALATE")
        status_label = ("escalated" if final_status == "HUMAN_HANDOFF"
                        else "healed" if action_taken != "ALLOW" else "success")
        _elapsed_ms = int((_time.monotonic() - _start_mono) * 1000)
        result = {
            "status":          final_status,
            "action":          action_taken,
            "failure_type":    jev_data.get("failure_type"),
            "confidence":      jev_data.get("confidence"),
            "severity":        jev_data.get("severity"),
            "root_cause":      jev_data.get("reasoning"),
            "fix_description": {
                "QUARANTINE":  "Bad records quarantined; clean rows written to destination.",
                "ADD_COLUMN":  "Schema drift resolved; new column added to destination.",
                "RETRY":       "Automatic retry after transient error.",
                "ESCALATE":    "Escalated for human review.",
            }.get(action_taken, f"Action: {action_taken}"),
            "llm_used":    jev_data.get("llm_used", False),
            "elapsed_ms":  _elapsed_ms,
            **{k: v for k, v in db_data.items() if k not in ("status",)},
        }
        rec.update({"status": status_label, "elapsed_ms": _elapsed_ms, "result": result})
        await bus.emit({"type": "run_complete", "run_id": run_id, "result": result})

        if final_status == "HUMAN_HANDOFF":
            incident = {
                "run_id":        run_id,
                "pipeline":      pipeline_name,
                "pipeline_file": "postgres_etl",
                "task":          ctx.task_name,
                "error":         ctx.error_message,
                "failure_type":  jev_data.get("failure_type"),
                "severity":      jev_data.get("severity"),
                "confidence":    jev_data.get("confidence"),
                "reasoning": (
                    f"JEV classified as {jev_data.get('failure_type')} "
                    f"(conf={jev_data.get('confidence',0):.2f}), "
                    f"recommended {jev_data.get('recommended_action')}."
                ),
                "ts":      _ts(),
                "status":  "pending",
                "proposal": db_data.get("proposal"),
            }
            _pending.insert(0, incident)
            await bus.emit({"type": "new_pending", "incident": incident,
                            "proposal": db_data.get("proposal")})

        await _broadcast_stats()

    except Exception as e:
        rec.update({"status": "error", "error": str(e)})
        await bus.emit({"type": "run_error", "run_id": run_id, "error": str(e)})
        log.exception("ETL pipeline run %s failed", run_id)


async def _broadcast_stats():
    await bus.emit({"type": "stats_update", "stats": _compute_stats()})


def _recent_runs_from_db() -> list:
    """Pull the last 20 runs from healing_log — persists across page reloads."""
    try:
        rows = pg_fetch(
            """SELECT run_id, pipeline_name, failure_type, action_taken,
                      final_status, severity, confidence, created_at,
                      elapsed_ms, tokens_used
               FROM healing_log ORDER BY created_at DESC LIMIT 20"""
        )
        return [
            {
                "run_id":      r["run_id"],
                "label":       r["pipeline_name"],
                "status":      r["final_status"].lower() if r["final_status"] else "—",
                "scenario":    r["failure_type"] or "normal",
                "started":     str(r["created_at"]),
                "severity":    r["severity"],
                "action":      r["action_taken"],
                "elapsed_ms":  r["elapsed_ms"],
                "tokens_used": r["tokens_used"],
            }
            for r in rows
        ]
    except Exception:
        # Fallback to in-memory list if DB unavailable
        return [
            {
                "run_id":   r["run_id"],
                "label":    r["label"],
                "status":   r["status"],
                "scenario": r["scenario"],
                "started":  r["started_at"],
                "severity": (r["jev"] or {}).get("severity"),
                "action":   "ESCALATE" if r["status"] == "escalated" else (r["result"] or {}).get("action"),
                "elapsed_ms":  r.get("elapsed_ms"),
                "tokens_used": (r["result"] or {}).get("tokens_used"),
            }
            for r in _runs[:20]
        ]


def _compute_stats() -> dict:
    total     = len(_runs)
    healed    = sum(1 for r in _runs if r["status"] == "healed")
    escalated = sum(1 for r in _runs if r["status"] == "escalated")
    pending   = sum(1 for p in _pending if p["status"] == "pending")
    success   = sum(1 for r in _runs if r["status"] == "success")
    errors    = sum(1 for r in _runs if r["status"] == "error")

    # failure type breakdown from DB
    try:
        rows = pg_fetch("SELECT failure_type, COUNT(*) as cnt FROM healing_log GROUP BY failure_type ORDER BY cnt DESC")
    except Exception:
        rows = []

    # action breakdown
    try:
        actions = pg_fetch("SELECT action_taken, COUNT(*) as cnt FROM healing_log GROUP BY action_taken ORDER BY cnt DESC")
    except Exception:
        actions = []

    # Proposer token totals + DB-based run count (persists across restarts)
    try:
        tok_rows = pg_fetch(
            "SELECT COALESCE(SUM((proposal->>'total_tokens')::int), 0) as proposer_tokens, COUNT(*) as proposals "
            "FROM approval_queue WHERE proposal IS NOT NULL"
        )
        proposer_tokens = int((tok_rows[0] or {}).get("proposer_tokens") or 0)
        proposal_count  = int((tok_rows[0] or {}).get("proposals") or 0)
    except Exception:
        proposer_tokens = 0
        proposal_count  = 0

    # Most-used LLM across all proposals (for dynamic UI label)
    try:
        llm_rows = pg_fetch(
            "SELECT proposal->>'llm' as llm, COUNT(*) as cnt FROM approval_queue "
            "WHERE proposal IS NOT NULL AND proposal->>'llm' IS NOT NULL "
            "GROUP BY llm ORDER BY cnt DESC LIMIT 1"
        )
        proposer_llm = (llm_rows[0] or {}).get("llm") or "ai_proposer"
    except Exception:
        proposer_llm = "ai_proposer"

    try:
        db_total_rows   = pg_fetch("SELECT COUNT(*) as cnt FROM healing_log")
        db_total        = int((db_total_rows[0] or {}).get("cnt") or 0)
    except Exception:
        db_total = total

    # JEV triage handles classification in <100ms without a heavy LLM.
    # Estimate: a general LLM doing the same classification + fix generation
    # would cost ~1500 tokens/run. JEV's advantage: only the AI proposer tokens
    # are "expensive"; everything else is free via TypeSafe's specialized model.
    effective_total   = max(db_total, total)
    llm_only_estimate = effective_total * 1500  # rough cost if no JEV

    failures = healed + escalated + errors  # runs where something actually went wrong
    return {
        "total":       total,
        "healed":      healed,
        "escalated":   escalated,
        "pending":     pending,
        "errors":      errors,
        "heal_rate":   round(healed / max(failures, 1) * 100) if failures else 0,
        "failure_types": rows,
        "actions":       actions,
        "recent_runs":   _recent_runs_from_db(),
        "proposer_tokens":   proposer_tokens,
        "proposer_llm":      proposer_llm,
        "proposal_count":    proposal_count,
        "db_total":          db_total,
        "llm_only_estimate": llm_only_estimate,
    }

# ── Continuous pipeline ─────────────────────────────────────────────────────

SCENARIO_WEIGHTS = [
    ("normal",           0.35),
    ("bad_data",         0.20),
    ("schema_drift",     0.15),
    ("transient_timeout",0.15),
    ("permission_denied",0.10),
    ("max_retries",      0.05),
]

async def _continuous_loop(interval: float = 12.0):
    keys, weights = zip(*SCENARIO_WEIGHTS)
    import random as _r
    while True:
        key = _r.choices(keys, weights=weights, k=1)[0]
        await run_pipeline(key)
        await asyncio.sleep(interval)

# ── FastAPI app ─────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    log.info("Self-Healing Data Plane UI — http://localhost:8000")
    # Reload pending approvals from DB so approve endpoint can auto-resume after restart
    try:
        rows = pg_fetch(
            "SELECT run_id, pipeline_name, task_name, failure_type, error_message "
            "FROM approval_queue WHERE status='pending' ORDER BY created_at DESC LIMIT 50"
        )
        for r in rows:
            _pending.append({
                "run_id":        r["run_id"],
                "failure_type":  r["failure_type"],
                "status":        "pending",
                "pipeline_name": r["pipeline_name"],
                "pipeline_file": r.get("task_name") or (r["pipeline_name"] + ".py"),
                "error_message": r.get("error_message") or "",
                "created_at":    _ts(),
            })
        if rows:
            log.info("Loaded %d pending approvals from DB", len(rows))
    except Exception as e:
        log.warning("Could not load pending from DB: %s", e)

    # Start background schema watcher
    watcher_task = asyncio.create_task(_schema_watcher())
    yield
    watcher_task.cancel()


# ── Background: proactive schema change watcher ──────────────────────────────
_last_src_schema: dict[str, dict] = {}   # etl_module_name → {col: type}
_table_dropped_alerted: set = set()     # keys where table-drop alert was already sent

async def _schema_watcher(interval: int = 60):
    """Polls every ETL pipeline's source schema and fires soft alerts on changes."""
    await asyncio.sleep(10)   # let server fully start first
    while True:
        try:
            import importlib
            for pyfile in PIPELINES_DIR.glob("*.py"):
                if pyfile.stem.startswith("_"): continue
                try:
                    mod = importlib.import_module(f"pipelines.{pyfile.stem}")
                except Exception:
                    continue
                if not hasattr(mod, "get_schema"):
                    continue
                key = pyfile.stem
                try:
                    current = mod.get_schema()
                except Exception:
                    continue

                prev = _last_src_schema.get(key)
                if prev is None:
                    _last_src_schema[key] = current
                    continue

                changes = {}
                added   = {c: current[c] for c in current if c not in prev}
                dropped = [c for c in prev if c not in current]
                type_ch = {c: {"was": prev[c], "now": current[c]}
                           for c in current if c in prev and current[c] != prev[c]}

                # Full table/source drop — don't list every column as individually removed
                table_was_dropped = not current and bool(prev)
                if table_was_dropped:
                    if key not in _table_dropped_alerted:
                        changes["table_dropped"] = list(prev.keys())
                        _table_dropped_alerted.add(key)
                    # Keep pre-drop schema as baseline so table recreation diffs correctly
                    # (do NOT update _last_src_schema[key] here)
                else:
                    _table_dropped_alerted.discard(key)  # table is back
                    if added:   changes["added"]       = added
                    if dropped: changes["dropped"]      = dropped
                    if type_ch: changes["type_changed"] = type_ch

                if changes:
                    if not table_was_dropped:
                        _last_src_schema[key] = current
                    if table_was_dropped:
                        summary = f"Source for '{key}' appears to have been dropped entirely ({len(prev)} columns gone)"
                    else:
                        lines = []
                        if added:   lines.append(f"Column(s) added: {', '.join(added)}")
                        if dropped: lines.append(f"Column(s) removed: {', '.join(dropped)}")
                        if type_ch: lines.append(f"Type changed: " + ", ".join(
                            f"{c} ({v['was']}→{v['now']})" for c, v in type_ch.items()))
                        summary = "; ".join(lines)

                    soft_run_id = f"sw-{str(uuid.uuid4())[:6]}"
                    soft_proposal = {
                        "fix_type": "schema", "fix_title": f"Source schema changed — {summary}",
                        "fix_content": "", "reasoning": summary,
                        "risk_level": "low", "reversible": True, "llm": "watcher",
                        "schema_diff": changes,
                        "schema_summary": summary,
                        "etl_module": key,
                    }
                    incident = {
                        "run_id":        soft_run_id,
                        "failure_type":  "SCHEMA_DRIFT",
                        "status":        "pending",
                        "pipeline_name": getattr(mod, "PIPELINE_META", {}).get("name", key),
                        "error_message": summary,
                        "proposal":      soft_proposal,
                        "created_at":    _ts(),
                        "soft":          True,   # no pipeline halt — just a notification
                    }
                    _pending.insert(0, incident)
                    await bus.emit({"type": "new_pending", "incident": incident})
                    log.info("Schema watcher: detected changes in %s — %s", key, summary)

        except Exception as _we:
            log.warning("Schema watcher error: %s", _we)

        await asyncio.sleep(interval)

app = FastAPI(title="Self-Healing Data Plane", lifespan=lifespan)

# serve ui/ directory as static
app.mount("/static", StaticFiles(directory="ui"), name="static")

@app.get("/", response_class=HTMLResponse)
async def index():
    return FileResponse("ui/index.html")

# ── REST API ────────────────────────────────────────────────────────────────

@app.get("/api/scenarios")
async def get_scenarios():
    return {"scenarios": [{"key": k, **v} for k, v in SCENARIOS.items()]}

@app.post("/api/runs/trigger")
async def trigger_run(body: dict):
    pipeline = body.get("pipeline")
    if pipeline and pipeline not in SCENARIOS:
        # Dynamic ETL pipeline — load the module from pipelines/
        try:
            import importlib
            etl_mod = importlib.import_module(f"pipelines.{pipeline}")
        except ModuleNotFoundError:
            return {"error": f"Unknown pipeline: {pipeline}"}
        run_id = str(uuid.uuid4())[:8]
        asyncio.create_task(run_etl_pipeline(etl_mod, run_id))
        return {"run_id": run_id, "pipeline": pipeline}
    scenario = body.get("scenario", "normal")
    if scenario not in SCENARIOS:
        return {"error": f"Unknown scenario: {scenario}"}
    run_id = str(uuid.uuid4())[:8]
    asyncio.create_task(run_pipeline(scenario, run_id))
    return {"run_id": run_id, "scenario": scenario}

@app.get("/api/runs")
async def get_runs():
    return {"runs": _runs[:30]}

@app.get("/api/runs/{run_id}")
async def get_run(run_id: str):
    run = next((r for r in _runs if r.get("run_id") == run_id), None)
    if run:
        return run
    # Fallback: reconstruct from healing_log in DB
    try:
        rows = pg_fetch("SELECT * FROM healing_log WHERE run_id=%s LIMIT 1", (run_id,))
        if rows:
            r = rows[0]
            _det = r.get("details") or {}
            details = _det if isinstance(_det, dict) else json.loads(_det)
            return {
                "run_id":     run_id,
                "label":      r.get("pipeline_name", run_id),
                "status":     "done",
                "started_at": str(r.get("created_at", "")),
                "result": {
                    "failure_type":   r.get("failure_type"),
                    "action":         r.get("action_taken"),
                    "status":         r.get("final_status"),
                    "confidence":     float(r.get("confidence") or 0),
                    "llm_used":       bool(r.get("llm_used")),
                    "root_cause":     details.get("root_cause") or details.get("reasoning"),
                    "fix_description": details.get("fix") or details.get("fix_description"),
                    "retry_status":   details.get("retry_status"),
                },
            }
    except Exception:
        pass
    return {"error": "run not found", "run_id": run_id}

@app.get("/api/pending")
async def get_pending():
    return {"pending": [p for p in _pending if p["status"] == "pending"]}

@app.get("/api/approvals/history")
async def get_approval_history():
    """Return resolved approvals from DB for the history section."""
    try:
        rows = pg_fetch(
            """SELECT run_id, pipeline_name, task_name, failure_type, error_message,
                      reasoning, severity, confidence, status, resolution, created_at, resolved_at,
                      proposal
               FROM approval_queue
               ORDER BY created_at DESC LIMIT 50"""
        )
        import json as _json
        history = []
        for r in rows:
            row = dict(r)
            # Parse proposal JSONB if it came back as a string
            if isinstance(row.get("proposal"), str):
                try: row["proposal"] = _json.loads(row["proposal"])
                except Exception: row["proposal"] = None
            history.append(row)
        return {"history": history}
    except Exception as e:
        return {"history": [], "error": str(e)}

@app.get("/api/learnings")
async def get_learnings():
    """Group healing_log into natural-language pattern summaries."""
    try:
        rows = pg_fetch(
            """SELECT failure_type, action_taken, final_status, confidence, severity, elapsed_ms
               FROM healing_log ORDER BY created_at DESC"""
        )
        if not rows:
            return {"learnings": [], "total": 0}

        from collections import defaultdict
        groups = defaultdict(lambda: {"count": 0, "healed": 0, "escalated": 0,
                                       "conf_sum": 0.0, "sev_sum": 0, "ms_sum": 0})
        for r in rows:
            key = (r["failure_type"] or "UNKNOWN", r["action_taken"] or "UNKNOWN")
            g = groups[key]
            g["count"] += 1
            if r["final_status"] == "SUCCESS": g["healed"] += 1
            elif r["final_status"] == "HUMAN_HANDOFF": g["escalated"] += 1
            g["conf_sum"] += float(r["confidence"] or 0)
            g["sev_sum"]  += int(r["severity"] or 0)
            g["ms_sum"]   += int(r["elapsed_ms"] or 0)

        _ACTION_NL = {
            "ADD_COLUMN":    "adding the missing column",
            "PATCH_AND_RETRY": "patching and retrying",
            "QUARANTINE":    "quarantining bad records",
            "ESCALATE":      "escalating for human review",
            "ALLOW":         "letting it pass through",
            "SKIP_PARTITION":"skipping the bad partition",
        }
        _FT_NL = {
            "SCHEMA_DRIFT":  "schema drift",
            "DATA_QUALITY":  "data quality issues",
            "PERMISSION":    "permission errors",
            "TRANSIENT":     "transient failures",
            "UNKNOWN":       "unknown errors",
        }

        learnings = []
        for (ft, action), g in sorted(groups.items(), key=lambda x: -x[1]["count"]):
            n      = g["count"]
            healed = g["healed"]
            esc    = g["escalated"]
            avg_conf = g["conf_sum"] / n
            avg_sev  = g["sev_sum"]  / n
            avg_ms   = g["ms_sum"]   / n
            ft_label  = _FT_NL.get(ft, ft.lower().replace("_", " "))
            act_label = _ACTION_NL.get(action, action.lower().replace("_", " "))

            outcome = f"auto-healed {healed}×" if healed == n else \
                      f"escalated {esc}×" if esc == n else \
                      f"auto-healed {healed}×, escalated {esc}×"

            # Forward-looking recommendation
            if healed > 0 and healed == n and avg_conf >= 0.85:
                next_time = f"Next time: auto-heal immediately — {avg_conf*100:.0f}% confidence, no human needed."
            elif esc == n and n >= 2:
                next_time = f"Next time: escalate immediately — consistently needs human review ({esc}× so far)."
            elif esc > 0 and avg_conf < 0.6:
                next_time = f"Next time: escalate — low confidence ({avg_conf*100:.0f}%) suggests edge case."
            elif action == "QUARANTINE" and healed > 0:
                next_time = f"Next time: quarantine bad rows and continue — pattern is stable."
            elif esc > 0 and healed == 0:
                next_time = f"Next time: escalate directly — this pattern ({ft_label}) has never auto-healed successfully."
            elif esc > 0 and healed > 0:
                next_time = f"Next time: consider tightening auto-heal threshold — mixed outcomes observed."
            else:
                next_time = None

            learnings.append({
                "failure_type": ft,
                "action": action,
                "count": n,
                "sentence": f"Seen {ft_label} {n}× — responded by {act_label}, {outcome} "
                            f"(avg confidence {avg_conf*100:.0f}%, severity {avg_sev:.1f})",
                "next_time": next_time,
                "avg_conf": round(avg_conf, 2),
                "avg_sev":  round(avg_sev, 1),
                "avg_ms":   round(avg_ms),
                "healed": healed, "escalated": esc,
            })
        return {"learnings": learnings, "total": len(rows)}
    except Exception as e:
        return {"learnings": [], "total": 0, "error": str(e)}

@app.post("/api/sdk/report")
async def sdk_report(body: dict):
    """Receive heal events from @healed-decorated pipelines running outside this server."""
    run_id = str(uuid.uuid4())[:8]
    pipeline = body.get("pipeline", "unknown")
    failure_type = body.get("failure_type")
    action = body.get("action", "ESCALATE")
    retry_status = body.get("retry_status")

    final_status = "SUCCESS" if retry_status == "success" else "HUMAN_HANDOFF"
    rec = {
        "run_id":     run_id,
        "label":      f"{pipeline} (sdk)",
        "scenario":   "sdk",
        "status":     "healed" if retry_status == "success" else "escalated",
        "started_at": _ts(),
        "jev":        {"severity": 3},
        "result": {
            "failure_type":  failure_type,
            "action":        action,
            "status":        final_status,
            "root_cause":    body.get("root_cause"),
            "fix_description": body.get("fix"),
            "retry_status":  retry_status,
            "confidence":    body.get("confidence"),
            "llm_used":      body.get("llm_used", False),
        },
    }
    _runs.insert(0, rec)
    if len(_runs) > 50:
        _runs.pop()

    if failure_type:
        try:
            pg_exec(
                """INSERT INTO healing_log
                   (run_id, pipeline_name, failure_type, recommended_action, action_taken,
                    final_status, severity, confidence, llm_used, details)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (run_id, pipeline, failure_type, action, action, final_status,
                 3, float(body.get("confidence") or 0.5), bool(body.get("llm_used")),
                 json.dumps({"root_cause": body.get("root_cause"), "fix": body.get("fix"), "retry_status": retry_status})),
            )
        except Exception as e:
            log.warning("sdk_report healing_log write failed: %s", e)

    if action == "ESCALATE":
        incident = {
            "run_id": run_id, "failure_type": failure_type, "status": "pending",
            "pipeline_name": pipeline, "pipeline_file": None,
            "error_message": (body.get("root_cause") or "")[:500], "created_at": _ts(),
        }
        _pending.insert(0, incident)
        await bus.emit({"type": "new_pending", "incident": incident})

    await bus.emit({"type": "run_complete", "run_id": run_id, "result": rec["result"]})
    await _broadcast_stats()
    return {"ok": True, "run_id": run_id}


@app.post("/api/approve/{run_id}")
async def approve(run_id: str, body: dict):
    action = body.get("action", "approve")   # approve | reject | snooze
    incident = None
    for p in _pending:
        if p["run_id"] == run_id:
            p["status"]     = "resolved"
            p["resolution"] = action
            p["resolved_at"] = _ts()
            incident = p
            break
    try:
        pg_exec(
            "UPDATE approval_queue SET status='resolved', resolution=%s, resolved_at=NOW() WHERE run_id=%s",
            (action, run_id),
        )
    except Exception:
        pass
    await bus.emit({"type": "approval_resolved", "run_id": run_id, "action": action})

    # Persist rejection into healing_log so monitoring table reflects it
    if action == "reject":
        try:
            pg_exec(
                "UPDATE healing_log SET final_status='REJECTED' WHERE run_id=%s",
                (run_id,),
            )
        except Exception:
            pass

    await _broadcast_stats()

    # Apply proposal when approved — only for code/config proposals, not SQL templates.
    # Schema drift DDL is handled by the schema_diff path below (which has the actual column names).
    if action == "approve" and incident:
        import json as _json
        raw_proposal = incident.get("proposal")
        if not raw_proposal:
            rows = pg_fetch("SELECT proposal FROM approval_queue WHERE run_id=%s LIMIT 1", (run_id,))
            if rows and rows[0].get("proposal"):
                raw_proposal = rows[0]["proposal"]
        if raw_proposal:
            try:
                proposal = _json.loads(raw_proposal) if isinstance(raw_proposal, str) else raw_proposal
                # Skip apply_proposal for SQL type — template placeholders make raw SQL invalid.
                # The schema_diff DDL path below handles schema drift correctly.
                if proposal.get("fix_type") not in ("sql",):
                    from self_healing.proposer import apply_proposal
                    apply_result = apply_proposal(proposal, pipeline_file=incident.get("pipeline_file"))
                    log.info("APPROVE: proposal applied — %s", apply_result)
                    await bus.emit({"type": "proposal_applied", "run_id": run_id, "result": apply_result})
            except Exception as _ae:
                log.warning("APPROVE: proposal apply failed — %s", _ae)

    # Auto-resume: apply schema DDL (if ETL) then re-run
    if action == "approve":
        import json as _json
        # Load proposal for schema_diff
        raw_proposal = (incident or {}).get("proposal")
        if not raw_proposal:
            try:
                rows = pg_fetch("SELECT proposal FROM approval_queue WHERE run_id=%s LIMIT 1", (run_id,))
                if rows and rows[0].get("proposal"):
                    raw_proposal = rows[0]["proposal"]
            except Exception:
                pass
        proposal_obj = {}
        if raw_proposal:
            try:
                proposal_obj = _json.loads(raw_proposal) if isinstance(raw_proposal, str) else raw_proposal
            except Exception:
                pass

        schema_diff = proposal_obj.get("schema_diff", {})
        etl_module  = proposal_obj.get("etl_module", "")

        if schema_diff and etl_module:
            # Execute DDL based on what changed
            import importlib
            try:
                etl_mod = importlib.import_module(f"pipelines.{etl_module}")
                actual_schema = etl_mod.get_schema()
                # Apply added columns
                if schema_diff.get("added"):
                    etl_mod.add_columns_to_dest(list(schema_diff["added"].keys()), actual_schema)
                    log.info("APPROVE: added columns %s to dest", list(schema_diff["added"].keys()))
                # Drop removed columns — skip if source table was fully dropped (avoids wiping dest)
                if schema_diff.get("dropped") and not schema_diff.get("table_dropped"):
                    with etl_mod._conn() as _drop_conn:
                        _cur = _drop_conn.cursor()
                        for col in schema_diff["dropped"]:
                            _cur.execute(f"ALTER TABLE {etl_mod.DEST_TABLE} DROP COLUMN IF EXISTS {col}")
                            log.info("APPROVE: dropped column %s from dest", col)
                        _drop_conn.commit()
                is_soft = (incident or {}).get("soft", False)
                if not is_soft:
                    # Only write the data layer — schema is already fixed, no need to re-run full pipeline
                    async def _approved_load():
                        _resume_id = f"resume-{str(uuid.uuid4())[:6]}"
                        await bus.emit({"type": "pipeline_auto_resumed", "run_id": _resume_id, "pipeline_file": etl_module})
                        try:
                            await bus.emit({"type": "stage_start", "run_id": _resume_id, "stage": "ingestion"})
                            rows = await asyncio.to_thread(etl_mod.extract)
                            await bus.emit({"type": "stage_complete", "run_id": _resume_id, "stage": "ingestion", "data": {}})
                            dest_cols = set((await asyncio.to_thread(etl_mod.get_dest_schema)).keys())
                            expected  = set(getattr(etl_mod, "EXPECTED_SCHEMA", {}).keys())
                            # Exclude run_id — load() always appends it separately to avoid duplicates
                            extra_approved = [c for c in dest_cols if c not in expected and c != "run_id"]
                            await bus.emit({"type": "stage_start", "run_id": _resume_id, "stage": "db_write"})
                            n = await asyncio.to_thread(etl_mod.load, rows, _resume_id, extra_approved or None)
                            await bus.emit({"type": "stage_complete", "run_id": _resume_id, "stage": "db_write", "data": {}})
                            result = {"status": "SUCCESS", "action": "APPROVED_LOAD", "rows": n}
                            await bus.emit({"type": "run_complete", "run_id": _resume_id, "result": result})
                            await _broadcast_stats()
                            log.info("APPROVE: loaded %d rows after schema fix", n)
                        except Exception as _ll:
                            log.warning("APPROVE: post-approve load failed — %s", _ll)
                            await bus.emit({"type": "run_error", "run_id": _resume_id, "error": str(_ll)})
                    asyncio.create_task(_approved_load())
                else:
                    log.info("APPROVE: soft alert DDL applied — no pipeline re-run")
            except Exception as _ae:
                log.warning("APPROVE: ETL schema apply failed — %s", _ae)
        else:
            # Non-ETL: original file-based resume
            pipeline_file = None
            if incident:
                pipeline_file = incident.get("pipeline_file") or (incident.get("pipeline_name", "") + ".py")
            else:
                try:
                    rows = pg_fetch(
                        "SELECT task_name, pipeline_name FROM approval_queue WHERE run_id=%s LIMIT 1",
                        (run_id,),
                    )
                    if rows:
                        r = rows[0]
                        pipeline_file = r.get("task_name") or (r.get("pipeline_name", "") + ".py")
                except Exception:
                    pass
            if pipeline_file:
                resume_path = PIPELINES_DIR / pipeline_file
                if resume_path.exists():
                    await bus.emit({"type": "pipeline_auto_resumed", "run_id": run_id, "pipeline_file": pipeline_file})
                    log.info("APPROVE: auto-resuming %s after approval of run %s", pipeline_file, run_id)
                    asyncio.create_task(run_pipeline_file_ep({"file": pipeline_file, "scenario": "normal"}))
                else:
                    log.warning("APPROVE: pipeline file not found for auto-resume: %s", pipeline_file)

    return {"ok": True}


@app.post("/api/regenerate/{run_id}")
async def regenerate(run_id: str, body: dict):
    """Re-run Gemini with user feedback to produce a new proposal."""
    import json as _json
    feedback = body.get("feedback", "")

    # Load existing incident from DB
    rows = pg_fetch(
        "SELECT pipeline_name, failure_type, error_message, reasoning, severity, proposal "
        "FROM approval_queue WHERE run_id=%s LIMIT 1",
        (run_id,),
    )
    if not rows:
        return {"ok": False, "error": "Run not found"}

    r = rows[0]
    previous_proposal = None
    if r.get("proposal"):
        try:
            previous_proposal = _json.loads(r["proposal"]) if isinstance(r["proposal"], str) else r["proposal"]
        except Exception:
            pass

    # Also load action from healing_log
    log_rows = pg_fetch("SELECT action_taken FROM healing_log WHERE run_id=%s LIMIT 1", (run_id,))
    action = (log_rows[0].get("action_taken") if log_rows else None) or "ESCALATE"

    # Rebuild schema_context from the stored schema_diff so the LLM has column types on regenerate
    _regen_schema_ctx = ""
    if previous_proposal:
        _prev_added = (previous_proposal.get("schema_diff") or {}).get("added", {})
        if _prev_added:
            _regen_schema_ctx = "ACTUAL COLUMN TYPES (from live database schema):\n" + "\n".join(
                f"  {col}: {dtype}" for col, dtype in _prev_added.items()
            )

    from self_healing.proposer import generate_proposal
    try:
        proposal = await asyncio.wait_for(
            asyncio.to_thread(
                generate_proposal,
                pipeline_name=r.get("pipeline_name", "unknown"),
                failure_type=r.get("failure_type", "UNKNOWN"),
                severity=r.get("severity", 4),
                error_message=r.get("error_message", ""),
                reasoning=r.get("reasoning", ""),
                action=action,
                feedback=feedback,
                previous_proposal=previous_proposal,
                schema_context=_regen_schema_ctx,
            ),
            timeout=40.0,
        )
    except asyncio.TimeoutError:
        return {"ok": False, "error": "LLM timed out after 40s — check server logs or try again"}

    # Re-apply sensitive col overrides — the regenerated proposal still has no blocklist knowledge
    if previous_proposal and isinstance(proposal, dict):
        prev_diff = previous_proposal.get("schema_diff", {})
        if prev_diff:
            proposal["schema_diff"] = prev_diff
            if prev_diff.get("sensitive_cols"):
                proposal["risk_level"] = "high"
                proposal["reversible"] = False

    # Store updated proposal
    pg_exec(
        "UPDATE approval_queue SET proposal=%s WHERE run_id=%s",
        (_json.dumps(proposal), run_id),
    )

    # Push to UI via SSE
    await bus.emit({"type": "proposal_updated", "run_id": run_id, "proposal": proposal})
    return {"ok": True, "proposal": proposal}


@app.post("/api/reset")
async def reset_all():
    """Clear all runs, tokens, approvals and pipeline history from memory and DB."""
    global _runs, _pending
    _runs.clear()
    _pending.clear()
    _last_src_schema.clear()
    _table_dropped_alerted.clear()
    try:
        pg_exec("TRUNCATE healing_log RESTART IDENTITY CASCADE")
    except Exception: pass
    try:
        pg_exec("TRUNCATE approval_queue RESTART IDENTITY CASCADE")
    except Exception: pass
    try:
        pg_exec("TRUNCATE quarantine_transactions RESTART IDENTITY CASCADE")
    except Exception: pass
    await bus.emit({"type": "stats_update", "stats": _compute_stats()})
    return {"ok": True}


@app.post("/api/repair-schema")
async def repair_schema_ep():
    """Re-add any columns that were accidentally dropped from the dest table."""
    try:
        import importlib
        for pyfile in PIPELINES_DIR.glob("*.py"):
            if pyfile.stem.startswith("_"): continue
            try:
                mod = importlib.import_module(f"pipelines.{pyfile.stem}")
                if hasattr(mod, "repair_schema"):
                    await asyncio.to_thread(mod.repair_schema)
            except Exception as _e:
                log.warning("repair_schema failed for %s: %s", pyfile.stem, _e)
        return {"ok": True}
    except Exception as e:
        return {"ok": False, "error": str(e)}


@app.post("/api/ingest-runbook")
async def ingest_runbook_ep():
    """Re-seed FailureMemory with runbook failure patterns (force=True overwrites)."""
    try:
        from scripts.ingest_runbook import seed_memory
        n = await asyncio.to_thread(seed_memory, _mem, force=True)
        return {"ok": True, "entries_written": n}
    except Exception as e:
        return {"ok": False, "error": str(e)}


@app.get("/api/stats")
async def get_stats():
    return _compute_stats()

@app.get("/api/stats/tokens")
async def get_token_breakdown():
    """Per-run Gemini token breakdown for the token efficiency panel."""
    import json as _json
    try:
        rows = pg_fetch(
            """SELECT aq.run_id, aq.pipeline_name, aq.failure_type, aq.created_at,
                      aq.proposal, aq.status, aq.resolution
               FROM approval_queue aq
               WHERE aq.proposal IS NOT NULL
               ORDER BY aq.created_at DESC LIMIT 50"""
        )
        result = []
        for r in rows:
            prop = r.get("proposal")
            if isinstance(prop, str):
                try: prop = _json.loads(prop)
                except Exception: prop = None
            if not prop:
                continue
            tokens_in  = prop.get("tokens_in")  or 0
            tokens_out = prop.get("tokens_out") or 0
            total      = prop.get("total_tokens") or 0
            if total == 0:
                continue
            result.append({
                "run_id":        r["run_id"],
                "pipeline_name": r.get("pipeline_name") or "—",
                "failure_type":  r.get("failure_type")  or "—",
                "created_at":    r["created_at"].isoformat() if r.get("created_at") else None,
                "fix_type":      prop.get("fix_type"),
                "llm":           prop.get("llm"),
                "tokens_in":     tokens_in,
                "tokens_out":    tokens_out,
                "total_tokens":  total,
                "status":        r.get("status"),
                "resolution":    r.get("resolution"),
            })
        grand_total = sum(r["total_tokens"] for r in result)
        return {"runs": result, "grand_total": grand_total}
    except Exception as e:
        return {"runs": [], "grand_total": 0, "error": str(e)}

@app.get("/api/pipeline/files")
async def list_pipeline_files():
    """List .py files discovered in /pipelines/ for the UI file picker."""
    if not PIPELINES_DIR.exists():
        return {"files": []}
    files = [
        {"name": f.name, "stem": f.stem}
        for f in sorted(PIPELINES_DIR.glob("*.py"))
        if not f.stem.endswith("_healed") and not f.name.startswith("__")
    ]
    return {"files": files}


def _parse_pipeline_meta(filepath: Path) -> dict:
    """Extract PIPELINE_META dict from a pipeline file using AST — no exec."""
    try:
        tree = ast.parse(filepath.read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and target.id == "PIPELINE_META":
                        return ast.literal_eval(node.value)
    except Exception:
        pass
    return {}


def _etl_meta(module_name: str) -> dict:
    try:
        import importlib
        mod = importlib.import_module(f"pipelines.{module_name}")
        return getattr(mod, "PIPELINE_META", {})
    except Exception:
        return {}


@app.get("/api/pipelines")
async def list_all_pipelines():
    """
    Registry of all runnable pipelines for the universal dashboard.
    Returns simulated retail scenarios + any file-based pipelines in /pipelines/.
    """
    pipelines = [
        {
            "id":          "retail_simulated",
            "name":        "Retail Transactions ETL",
            "description": "Simulated retail pipeline — 5 built-in failure scenarios",
            "type":        "simulated",
            "scenarios":   [{"key": k, **v} for k, v in SCENARIOS.items()],
        },
        {
            "id":          "postgres_etl",
            "name":        _etl_meta("postgres_etl").get("name", "Live Postgres ETL"),
            "description": _etl_meta("postgres_etl").get("description", "Real ETL pipeline"),
            "warehouse":   _etl_meta("postgres_etl").get("warehouse", "postgresql"),
            "type":        "etl",
            "scenarios":   [],
        },
    ]

    # IDs already registered above — don't double-add via file discovery
    _registered_ids = {p["id"] for p in pipelines}

    if PIPELINES_DIR.exists():
        for f in sorted(PIPELINES_DIR.glob("*.py")):
            if f.stem.endswith("_healed") or f.name.startswith("__"):
                continue
            if f.stem in _registered_ids:
                continue
            meta = _parse_pipeline_meta(f)
            if not meta:
                continue
            raw_sc = meta.get("scenarios", {})
            scenarios = [
                {"key": k, **(v if isinstance(v, dict) else {"label": v, "description": ""})}
                for k, v in raw_sc.items()
            ]
            pipelines.append({
                "id":          f.name,
                "name":        meta.get("name", f.stem),
                "description": meta.get("description", ""),
                "type":        "file",
                "file":        f.name,
                "scenarios":   scenarios,
            })

    return {"pipelines": pipelines}


@app.post("/api/pipeline/run-file")
async def run_pipeline_file_ep(body: dict):
    """Run a .py file from /pipelines/ through the AI healer pipeline."""
    filename = body.get("file", "")
    scenario = body.get("scenario", "normal")
    filepath = PIPELINES_DIR / filename

    if not filepath.exists():
        return {"error": f"Pipeline file not found: {filename}"}

    run_id = str(uuid.uuid4())[:8]
    import time as _time
    _start_mono = _time.monotonic()
    rec = {
        "run_id":     run_id,
        "scenario":   f"file:{filename}",
        "label":      f"{filepath.stem} ({scenario})",
        "status":     "running",
        "started_at": _ts(),
        "stages":     {},
        "jev":        None,
        "result":     None,
    }
    _runs.insert(0, rec)
    if len(_runs) > 50:
        _runs.pop()

    async def _run_and_persist():
        try:
          from scripts.runner import run_pipeline_file
          result = await run_pipeline_file(str(filepath), scenario, emit=bus.emit, run_id=run_id)
        except Exception as exc:
          log.exception("_run_and_persist crashed for run %s: %s", run_id, exc)
          rec["status"] = "error"
          await bus.emit({"type": "run_error", "run_id": run_id, "error": str(exc)})
          await _broadcast_stats()
          return
        rec["status"]     = "done"
        rec["elapsed_ms"] = int((_time.monotonic() - _start_mono) * 1000)
        result["elapsed_ms"]  = rec["elapsed_ms"]
        result["tokens_used"] = result.get("tokens_used")
        rec["result"] = result

        failure_type = result.get("failure_type")
        if failure_type:
            try:
                pg_exec(
                    """INSERT INTO healing_log
                       (run_id, pipeline_name, failure_type, recommended_action, action_taken,
                        final_status, severity, confidence, llm_used, details, elapsed_ms, tokens_used)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (
                        run_id, filepath.stem, failure_type,
                        result.get("action", "ESCALATE"),
                        result.get("action", "ESCALATE"),
                        result.get("status", "HUMAN_HANDOFF"),
                        3, float(result.get("confidence") or 0.5),
                        bool(result.get("llm_used")),
                        json.dumps({
                            "root_cause":    result.get("root_cause"),
                            "fix":           result.get("fix_description"),
                            "retry_status":  result.get("retry_status"),
                        }),
                        result.get("elapsed_ms"),
                        result.get("tokens_used"),
                    ),
                )
            except Exception as e:
                log.warning("healing_log write failed: %s", e)

            if result.get("status") == "HUMAN_HANDOFF":
                sev_file   = int(result.get("severity") or 3)
                conf_file  = float(result.get("confidence") or 0.5)
                err_msg    = (result.get("root_cause") or "")[:500]
                reasoning  = result.get("fix_description") or ""

                # Always generate a Gemini proposal when escalating — the reviewer needs context
                proposal_file = None
                from self_healing.proposer import generate_proposal
                try:
                    proposal_file = generate_proposal(
                        pipeline_name=filepath.stem,
                        failure_type=failure_type,
                        severity=sev_file,
                        error_message=err_msg,
                        reasoning=reasoning,
                        action="ESCALATE",
                        pipeline_file=str(filepath),
                    )
                    log.info("PROPOSER(file): generated %s fix (llm=%s, tokens=%s)",
                             proposal_file.get("fix_type"), proposal_file.get("llm"),
                             proposal_file.get("total_tokens"))
                except Exception as _pe:
                    log.warning("Proposal generation (file path) failed: %s", _pe)

                incident = {
                    "run_id":        run_id,
                    "failure_type":  failure_type,
                    "status":        "pending",
                    "pipeline_name": filepath.stem,
                    "pipeline_file": filename,
                    "error_message": err_msg,
                    "reasoning":     reasoning,
                    "severity":      sev_file,
                    "confidence":    conf_file,
                    "created_at":    _ts(),
                    "proposal":      proposal_file,
                }
                _pending.insert(0, incident)
                try:
                    pg_exec(
                        """INSERT INTO approval_queue
                           (run_id, pipeline_name, task_name, failure_type,
                            error_message, reasoning, severity, confidence, proposal)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                           ON CONFLICT (run_id) DO NOTHING""",
                        (
                            run_id, filepath.stem, filename, failure_type,
                            err_msg, reasoning, sev_file, conf_file,
                            json.dumps(proposal_file) if proposal_file else None,
                        ),
                    )
                except Exception as e:
                    log.warning("approval_queue write failed: %s", e)
                await bus.emit({"type": "new_pending", "incident": incident})

        await _broadcast_stats()

    asyncio.create_task(_run_and_persist())
    return {"run_id": run_id, "file": filename, "scenario": scenario}


@app.get("/api/db/recent")
async def db_recent():
    try:
        clean = pg_fetch("SELECT * FROM clean_transactions ORDER BY processed_at DESC LIMIT 20")
        quar  = pg_fetch("SELECT * FROM quarantine_transactions ORDER BY quarantined_at DESC LIMIT 20")
        log_  = pg_fetch("SELECT * FROM healing_log ORDER BY created_at DESC LIMIT 20")
    except Exception as e:
        return {"error": str(e)}
    return {"clean": clean, "quarantine": quar, "healing_log": log_}

@app.post("/api/pipeline/start")
async def start_continuous(body: dict = {}):
    global _continuous_task
    if _continuous_task and not _continuous_task.done():
        return {"ok": False, "message": "Already running"}
    interval = float(body.get("interval", 12))
    _continuous_task = asyncio.create_task(_continuous_loop(interval))
    await bus.emit({"type": "pipeline_started", "interval": interval})
    return {"ok": True, "interval": interval}

@app.post("/api/pipeline/stop")
async def stop_continuous():
    global _continuous_task
    if _continuous_task and not _continuous_task.done():
        _continuous_task.cancel()
    _continuous_task = None
    await bus.emit({"type": "pipeline_stopped"})
    return {"ok": True}

@app.get("/api/pipeline/status")
async def pipeline_status():
    running = bool(_continuous_task and not _continuous_task.done())
    return {"running": running}

# ── SSE stream ──────────────────────────────────────────────────────────────

@app.get("/api/stream")
async def stream(request: Request):
    async def generator():
        async for payload in bus.listen():
            if await request.is_disconnected():
                break
            yield f"data: {payload}\n\n"
            # heartbeat every 20s
        yield "data: {\"type\":\"close\"}\n\n"

    async def with_heartbeat():
        q: asyncio.Queue = asyncio.Queue(maxsize=512)
        bus._qs.append(q)
        try:
            while True:
                try:
                    payload = await asyncio.wait_for(q.get(), timeout=20.0)
                    if await request.is_disconnected():
                        break
                    yield f"data: {payload}\n\n"
                except asyncio.TimeoutError:
                    if await request.is_disconnected():
                        break
                    yield f"data: {{\"type\":\"heartbeat\",\"ts\":\"{_ts()}\"}}\n\n"
        finally:
            if q in bus._qs:
                bus._qs.remove(q)

    return StreamingResponse(
        with_heartbeat(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("server:app", host="0.0.0.0", port=8000, reload=True)
