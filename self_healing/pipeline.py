"""
SelfHealingPipeline — full orchestrator.

End-to-end flow per run:
  1. Collect failure context (from caught exception or explicit call)
  2. Analyze schema + data (analyzer.py)
  3. Enrich context with analysis result
  4. JEV classify (classifier.py)  ← LLM is ONLY used here
  5. Deterministic recovery (recovery.py)  ← no LLM, pure logic
  6. Validate recovery (recovery.py)
  7. Log to memory (memory.py)
  8. Return RunResult

Design principle: JEV decides. Code executes. Validation confirms.
"""
import logging
import os
import uuid
from typing import Callable, Optional

import pandas as pd

from .analyzer import analyze_failure
from .classifier import classify_failure
from .memory import FailureMemory
from .models import FailureContext, JEVResult, RecoveryResult, RunResult, ValidationResult
from .recovery import execute_recovery, validate_recovery

log = logging.getLogger(__name__)


class SelfHealingPipeline:
    """
    Wrap any data pipeline with self-healing capabilities.

    Usage:
        pipeline = SelfHealingPipeline("customer_session_etl")

        try:
            df = load_data()
            result = pipeline.run(df, table_name="target_table")
        except Exception as e:
            result = pipeline.handle_failure(e, table_name="target_table")
    """

    def __init__(
        self,
        name: str,
        db_path: str = "self_healing.db",
        auto_approve: bool = False,
        anomaly_column: Optional[str] = None,
        expected_min: Optional[float] = None,
        expected_max: Optional[float] = None,
    ):
        self.name = name
        self.auto_approve = auto_approve
        self.anomaly_column = anomaly_column
        self.expected_min = expected_min
        self.expected_max = expected_max
        self.memory = FailureMemory(db_path=db_path)

    # ── happy-path run ─────────────────────────────────────────────────────────

    def run(
        self,
        df: pd.DataFrame,
        table_name: str,
        run_id: Optional[str] = None,
        pipeline_fn: Optional[Callable] = None,
    ) -> RunResult:
        """
        Run the self-healing pipeline on a DataFrame.
        Schema drift and data anomalies are detected and healed automatically.
        """
        run_id = run_id or str(uuid.uuid4())[:8]

        # ── 1. Analyze ────────────────────────────────────────────────────────
        analysis = analyze_failure(
            df, table_name, self.memory,
            anomaly_column=self.anomaly_column,
            expected_min=self.expected_min,
            expected_max=self.expected_max,
        )

        # ── 2. Build failure context ──────────────────────────────────────────
        if analysis.failure_type == "NO_ISSUE":
            # No failure — register schema and return clean success
            self.memory.register_schema(table_name, {col: str(df[col].dtype) for col in df.columns})
            self.memory.write(
                self.name, table_name, "NO_ISSUE", None,
                "ALLOW", "SUCCESS", {"rows": len(df), "run_id": run_id}, run_id=run_id,
            )
            ctx = FailureContext(
                pipeline_name=self.name, run_id=run_id,
                error_message="No failure detected", table_name=table_name, analysis=analysis,
            )
            return RunResult(
                run_id=run_id, pipeline_name=self.name, context=ctx,
                jev=JEVResult("TRANSIENT", "RETRY", "YES", 1, 1.0, "No failure", llm_used=False),
                recovery=RecoveryResult("ALLOW", "SUCCESS", {"rows_written": len(df)}),
                validation=ValidationResult(passed=True, final_status="SUCCESS"),
            )

        ctx = FailureContext(
            pipeline_name=self.name,
            run_id=run_id,
            error_message=f"Pipeline failure: {analysis.failure_type}",
            error_type=analysis.failure_type,
            table_name=table_name,
            analysis=analysis,
        )
        return self._heal(ctx, df=df, pipeline_fn=pipeline_fn)

    # ── exception-path entry ───────────────────────────────────────────────────

    # Map Python exception types → our FailureType taxonomy
    _EXC_MAP = {
        "TimeoutError":          "TRANSIENT",
        "ConnectionError":       "TRANSIENT",
        "ConnectionResetError":  "TRANSIENT",
        "ConnectionRefusedError":"TRANSIENT",
        "OSError":               "TRANSIENT",
        "PermissionError":       "PERMISSION",
        "PermissionDenied":      "PERMISSION",
        "Forbidden":             "PERMISSION",
        "MemoryError":           "RESOURCE",
        "OOMKilled":             "RESOURCE",
        "AttributeError":        "CODE_DEFECT",
        "TypeError":             "CODE_DEFECT",
        "KeyError":              "CODE_DEFECT",
        "NameError":             "CODE_DEFECT",
        "NotImplementedError":   "CODE_DEFECT",
        "AssertionError":        "CODE_DEFECT",
    }

    def handle_failure(
        self,
        exc: Exception,
        table_name: Optional[str] = None,
        task_name: Optional[str] = None,
        source_path: Optional[str] = None,
        retry_count: int = 0,
        df: Optional[pd.DataFrame] = None,
        pipeline_fn: Optional[Callable] = None,
        run_id: Optional[str] = None,
    ) -> RunResult:
        """
        Call this from an except block to trigger the self-healing flow.

            try:
                run_airflow_task()
            except Exception as e:
                result = pipeline.handle_failure(e, task_name="load_csem", retry_count=dag_run.try_number)
                if result.recovery.action_taken == "RETRY":
                    raise AirflowSkipException()   # let Airflow retry
        """
        run_id = run_id or str(uuid.uuid4())[:8]
        exc_class = type(exc).__name__
        mapped_type = self._EXC_MAP.get(exc_class, exc_class)
        ctx = FailureContext(
            pipeline_name=self.name,
            run_id=run_id,
            error_message=str(exc),
            error_type=mapped_type,
            task_name=task_name,
            table_name=table_name,
            source_path=source_path,
            retry_count=retry_count,
        )
        return self._heal(ctx, df=df, pipeline_fn=pipeline_fn)

    # ── core healing flow ──────────────────────────────────────────────────────

    def _heal(
        self,
        ctx: FailureContext,
        df: Optional[pd.DataFrame] = None,
        pipeline_fn: Optional[Callable] = None,
    ) -> RunResult:
        result = RunResult(run_id=ctx.run_id, pipeline_name=self.name, context=ctx)

        # ── 3. JEV classify ───────────────────────────────────────────────────
        jev = classify_failure(ctx, memory=self.memory)
        result.jev = jev

        log.info(
            "[%s] JEV: type=%s action=%s severity=%d conf=%.2f safe=%s",
            ctx.run_id, jev.failure_type, jev.recommended_action,
            jev.severity, jev.confidence, jev.safe_to_auto_heal,
        )

        # ── 4. Deterministic recovery ─────────────────────────────────────────
        recovery = execute_recovery(jev, ctx, self.memory, df=df, pipeline_fn=pipeline_fn)
        result.recovery = recovery

        # ── 5. Validate ───────────────────────────────────────────────────────
        validation = validate_recovery(recovery, ctx)
        result.validation = validation

        # ── 6. Persist outcome ────────────────────────────────────────────────
        self.memory.write(
            self.name,
            ctx.table_name or self.name,
            jev.failure_type,
            jev.recommended_action,
            recovery.action_taken,
            recovery.status,
            {
                "jev":        jev.summary(),
                "recovery":   recovery.output,
                "validation": {"passed": validation.passed, "status": validation.final_status},
                "run_id":     ctx.run_id,
            },
            run_id=ctx.run_id,
        )

        log.info(
            "[%s] OUTCOME: action=%s status=%s validated=%s final=%s",
            ctx.run_id, recovery.action_taken, recovery.status,
            validation.passed, validation.final_status,
        )

        return result
