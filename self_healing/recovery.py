"""
Deterministic recovery engine.

Design:
  JEV decides → recovery.py executes → validation confirms.

The recovery engine never calls an LLM. It receives a typed JEVResult
and applies one deterministic action. Every path is explicit.

Thresholds (tunable via env or config):
  CONFIDENCE_RETRY          0.95   — minimum to auto-retry
  CONFIDENCE_SCHEMA_FIX     0.98   — minimum to auto-evolve schema
  CONFIDENCE_QUARANTINE     0.90   — minimum to auto-quarantine
  CONFIDENCE_SKIP_PARTITION 0.90   — minimum to skip partition
"""
import logging
import os
import time
from typing import Callable, Optional

import pandas as pd

from .analyzer import analyze_failure
from .memory import FailureMemory
from .models import FailureContext, JEVResult, RecoveryResult, ValidationResult

log = logging.getLogger(__name__)

# Confidence thresholds — raise these to be more conservative
CONFIDENCE_RETRY          = float(os.getenv("SH_CONF_RETRY",          "0.95"))
CONFIDENCE_SCHEMA_FIX     = float(os.getenv("SH_CONF_SCHEMA_FIX",     "0.98"))
CONFIDENCE_QUARANTINE     = float(os.getenv("SH_CONF_QUARANTINE",      "0.90"))
CONFIDENCE_SKIP_PARTITION = float(os.getenv("SH_CONF_SKIP_PARTITION",  "0.90"))

MAX_RETRY_ATTEMPTS = int(os.getenv("SH_MAX_RETRY_ATTEMPTS", "3"))
RETRY_BACKOFF_BASE = float(os.getenv("SH_RETRY_BACKOFF_BASE", "2.0"))  # seconds


# ── individual action handlers ─────────────────────────────────────────────────

def _retry(ctx: FailureContext, pipeline_fn: Optional[Callable] = None) -> RecoveryResult:
    """
    Retry the failed pipeline function with exponential backoff.
    If pipeline_fn is provided, calls it directly.
    Otherwise records the intent (caller handles actual retry).
    """
    wait = RETRY_BACKOFF_BASE ** ctx.retry_count
    log.info("RETRY: attempt %d/%d, waiting %.1fs", ctx.retry_count + 1, MAX_RETRY_ATTEMPTS, wait)
    time.sleep(wait)

    if pipeline_fn:
        try:
            pipeline_fn()
            return RecoveryResult(
                action_taken="RETRY",
                status="SUCCESS",
                output={"attempt": ctx.retry_count + 1, "wait_seconds": wait},
            )
        except Exception as e:
            return RecoveryResult(
                action_taken="RETRY",
                status="FAILED",
                output={"attempt": ctx.retry_count + 1, "error": str(e)},
                error=str(e),
            )
    # No callable provided — caller handles re-triggering (e.g. Airflow API)
    return RecoveryResult(
        action_taken="RETRY",
        status="SUCCESS",
        output={"attempt": ctx.retry_count + 1, "wait_seconds": wait, "mode": "signal_only"},
    )


def _add_column(
    ctx: FailureContext,
    df: Optional[pd.DataFrame],
    memory: FailureMemory,
) -> RecoveryResult:
    """
    Schema evolution: register new columns from analysis.
    Actual DDL (ALTER TABLE) is the caller's responsibility — we record what
    needs to happen and update the schema registry.
    """
    analysis = ctx.analysis
    if not analysis or not analysis.new_columns:
        return RecoveryResult(
            action_taken="ADD_COLUMN",
            status="FAILED",
            error="No analysis or new_columns available",
        )

    try:
        memory.register_schema(ctx.table_name or ctx.pipeline_name, analysis.new_columns)
        memory.log_healing(
            ctx.run_id, ctx.pipeline_name, ctx.table_name or "",
            "SCHEMA_DRIFT", "COLUMN_ADDITION", "ADD_COLUMN", "SUCCESS",
            {"added": list(analysis.new_columns.keys())},
        )
        return RecoveryResult(
            action_taken="ADD_COLUMN",
            status="SUCCESS",
            output={"added_columns": list(analysis.new_columns.keys())},
        )
    except Exception as e:
        log.error("Schema evolution failed: %s", e)
        return RecoveryResult(action_taken="ADD_COLUMN", status="FAILED", error=str(e))


def _quarantine(
    ctx: FailureContext,
    df: Optional[pd.DataFrame],
    memory: FailureMemory,
) -> RecoveryResult:
    """
    Quarantine bad records, return clean set.
    Actual storage write is caller's responsibility.
    """
    if df is None or df.empty:
        return RecoveryResult(
            action_taken="QUARANTINE",
            status="SKIPPED",
            output={"reason": "no DataFrame provided"},
        )

    analysis = ctx.analysis
    if not analysis or not analysis.data_anomalies:
        return RecoveryResult(
            action_taken="QUARANTINE",
            status="SKIPPED",
            output={"reason": "no anomaly analysis available"},
        )

    col = analysis.data_anomalies.get("column")
    expected = analysis.data_anomalies.get("expected_range", "")
    try:
        lo, hi = [float(x) for x in expected.split("–")]
        mask_bad = (df[col] < lo) | (df[col] > hi)
        clean_df = df[~mask_bad].copy()
        bad_df = df[mask_bad].copy()
    except Exception as e:
        return RecoveryResult(action_taken="QUARANTINE", status="FAILED", error=str(e))

    memory.log_healing(
        ctx.run_id, ctx.pipeline_name, ctx.table_name or "",
        "BAD_DATA", None, "QUARANTINE", "SUCCESS",
        {"quarantine_rows": len(bad_df), "clean_rows": len(clean_df)},
    )

    return RecoveryResult(
        action_taken="QUARANTINE",
        status="SUCCESS",
        output={
            "clean_rows":      len(clean_df),
            "quarantine_rows": len(bad_df),
            "clean_df":        clean_df,
            "quarantine_df":   bad_df,
        },
    )


def _skip_partition(ctx: FailureContext, memory: FailureMemory) -> RecoveryResult:
    log.warning("SKIP_PARTITION: skipping %s", ctx.source_path or "unknown partition")
    memory.log_healing(
        ctx.run_id, ctx.pipeline_name, ctx.table_name or "",
        "BAD_DATA", None, "SKIP_PARTITION", "SUCCESS",
        {"skipped_partition": ctx.source_path},
    )
    return RecoveryResult(
        action_taken="SKIP_PARTITION",
        status="SUCCESS",
        output={"skipped_partition": ctx.source_path},
    )


def _escalate(ctx: FailureContext, memory: FailureMemory, reason: str) -> RecoveryResult:
    log.warning("ESCALATE: %s | reason=%s", ctx.pipeline_name, reason)
    memory.log_healing(
        ctx.run_id, ctx.pipeline_name, ctx.table_name or "",
        "ESCALATION", None, "ESCALATE", "SUCCESS",
        {"reason": reason},
    )
    return RecoveryResult(
        action_taken="ESCALATE",
        status="ESCALATED",
        needs_validation=False,
        output={
            "pipeline":  ctx.pipeline_name,
            "run_id":    ctx.run_id,
            "error":     ctx.error_message[:200],
            "reason":    reason,
        },
    )


def _stop_pipeline(ctx: FailureContext, memory: FailureMemory) -> RecoveryResult:
    log.error("STOP_PIPELINE: %s | %s", ctx.pipeline_name, ctx.error_message[:100])
    memory.log_healing(
        ctx.run_id, ctx.pipeline_name, ctx.table_name or "",
        "CRITICAL", None, "STOP_PIPELINE", "SUCCESS",
        {"error": ctx.error_message[:200]},
    )
    return RecoveryResult(
        action_taken="STOP_PIPELINE",
        status="ESCALATED",
        needs_validation=False,
        output={"pipeline": ctx.pipeline_name, "reason": "severity 5 / critical failure"},
    )


# ── main entry point ───────────────────────────────────────────────────────────

def execute_recovery(
    jev: JEVResult,
    ctx: FailureContext,
    memory: FailureMemory,
    df: Optional[pd.DataFrame] = None,
    pipeline_fn: Optional[Callable] = None,
) -> RecoveryResult:
    """
    Deterministic recovery engine.

    JEV decides → this function executes → validate_recovery confirms.

    Args:
        jev:         JEVResult from classifier.classify_failure()
        ctx:         FailureContext at point of failure
        memory:      FailureMemory for logging + history
        df:          DataFrame (required for QUARANTINE)
        pipeline_fn: Callable to invoke for RETRY (optional — caller handles if None)
    """
    log.info(
        "RECOVERY: pipeline=%s failure_type=%s action=%s confidence=%.2f safe=%s",
        ctx.pipeline_name, jev.failure_type, jev.recommended_action,
        jev.confidence, jev.safe_to_auto_heal,
    )

    # ── gate: safe_to_auto_heal is the master switch ──────────────────────────
    if jev.safe_to_auto_heal == "NO":
        return _escalate(ctx, memory, reason=f"JEV: safe_to_auto_heal=NO ({jev.reasoning})")

    # ── deterministic dispatch ─────────────────────────────────────────────────
    ft  = jev.failure_type
    act = jev.recommended_action
    con = jev.confidence

    if ft == "TRANSIENT" and act == "RETRY" and con >= CONFIDENCE_RETRY:
        return _retry(ctx, pipeline_fn)

    elif ft == "SCHEMA_DRIFT" and act == "ADD_COLUMN" and con >= CONFIDENCE_SCHEMA_FIX:
        return _add_column(ctx, df, memory)

    elif ft == "BAD_DATA" and act == "QUARANTINE" and con >= CONFIDENCE_QUARANTINE:
        return _quarantine(ctx, df, memory)

    elif act == "SKIP_PARTITION" and con >= CONFIDENCE_SKIP_PARTITION:
        return _skip_partition(ctx, memory)

    elif act == "STOP_PIPELINE":
        return _stop_pipeline(ctx, memory)

    else:
        reason = (
            f"action={act} ft={ft} confidence={con:.2f} "
            f"(threshold not met or no handler)"
        )
        return _escalate(ctx, memory, reason=reason)


# ── validation ─────────────────────────────────────────────────────────────────

def validate_recovery(result: RecoveryResult, ctx: FailureContext) -> ValidationResult:
    """
    Post-recovery validation gate.
    JEV decides → code executes → THIS confirms.
    """
    if not result.needs_validation:
        return ValidationResult(
            passed=True,
            checks=[{"name": "escalated", "status": "SKIP", "message": "Human handoff — no validation needed"}],
            final_status="HUMAN_HANDOFF",
        )

    checks = []

    # Check 1: action completed without error
    checks.append({
        "name":    "action_status",
        "status":  "PASS" if result.status == "SUCCESS" else "FAIL",
        "message": f"Recovery action {result.action_taken} → {result.status}",
    })

    # Check 2: action-specific validation
    if result.action_taken == "RETRY":
        attempt = result.output.get("attempt", 1)
        checks.append({
            "name":    "retry_within_limit",
            "status":  "PASS" if attempt <= MAX_RETRY_ATTEMPTS else "FAIL",
            "message": f"Attempt {attempt}/{MAX_RETRY_ATTEMPTS}",
        })

    elif result.action_taken == "QUARANTINE":
        clean = result.output.get("clean_rows", 0)
        qrows = result.output.get("quarantine_rows", 0)
        checks.append({
            "name":    "quarantine_not_empty",
            "status":  "PASS" if qrows > 0 else "WARN",
            "message": f"Quarantined {qrows} rows, {clean} clean rows written",
        })

    elif result.action_taken == "ADD_COLUMN":
        added = result.output.get("added_columns", [])
        checks.append({
            "name":    "columns_registered",
            "status":  "PASS" if added else "FAIL",
            "message": f"Registered columns: {added}",
        })

    all_pass = all(c["status"] in ("PASS", "WARN") for c in checks)
    return ValidationResult(
        passed=all_pass,
        checks=checks,
        final_status="SUCCESS" if all_pass else "HUMAN_HANDOFF",
    )
