"""
Core dataclasses for the self-healing pipeline.

Flow:
  FailureContext → JEVResult → RecoveryResult → ValidationResult
"""
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Optional

# ── JEV output types ───────────────────────────────────────────────────────────
FailureType = Literal[
    "TRANSIENT",     # network blip, brief quota exceeded, timeout → safe to retry
    "SCHEMA_DRIFT",  # new columns, type changes
    "BAD_DATA",      # nulls, outliers, corrupt records
    "PERMISSION",    # IAM, 403, access denied
    "RESOURCE",      # OOM, disk full, quota exhausted (sustained)
    "CODE_DEFECT",   # bug in pipeline code, unexpected logic exception
    "UNKNOWN",       # can't determine
]

RecommendedAction = Literal[
    "RETRY",           # transient — just retry
    "QUARANTINE",      # isolate bad records, write clean rows
    "ADD_COLUMN",      # schema evolution — safe column addition
    "SKIP_PARTITION",  # skip bad partition, continue with rest
    "ESCALATE",        # human needed
    "STOP_PIPELINE",   # too risky to continue
]


@dataclass
class AnalysisResult:
    """Output of schema drift + data anomaly detection (analyzer.py)."""
    failure_type: str                            # NO_ISSUE | SCHEMA_DRIFT | DATA_ANOMALY
    drift_type: Optional[str] = None            # COLUMN_ADDITION | TYPE_MISMATCH
    safe_to_auto_fix: bool = False
    new_columns: dict = field(default_factory=dict)       # col → dtype
    type_mismatches: dict = field(default_factory=dict)   # col → {source, target}
    data_anomalies: dict = field(default_factory=dict)    # col → stats


@dataclass
class FailureContext:
    """Raw failure signal collected at the point of failure."""
    pipeline_name: str
    run_id: str
    error_message: str
    error_type: Optional[str] = None    # exception class name e.g. "PermissionDenied"
    task_name: Optional[str] = None     # Airflow task ID
    table_name: Optional[str] = None    # target table
    source_path: Optional[str] = None   # source data path / partition
    retry_count: int = 0                # how many times already retried
    timestamp: datetime = field(default_factory=datetime.utcnow)
    metadata: dict = field(default_factory=dict)
    analysis: Optional[Any] = None      # AnalysisResult if schema/data check ran


@dataclass
class JEVResult:
    """
    Joint Event Vector — JEV decides, code executes, validation confirms.

    All fields come from a single structured LLM call.
    The system never acts on open-ended LLM text — only on these typed fields.
    """
    failure_type: FailureType
    recommended_action: RecommendedAction
    safe_to_auto_heal: Literal["YES", "NO"]
    severity: int               # 1 (low) → 5 (critical)
    confidence: float           # 0.0 → 1.0
    reasoning: str              # one-line LLM justification (human-readable only)
    llm_used: bool = True
    dimension_scores: dict = field(default_factory=dict)  # per-field confidence
    tokens_used: int | None = None
    backend: str | None = None  # "typesafe" | "anthropic" | "nvidia" | None (keyword)

    def summary(self) -> dict:
        return {
            "failure_type":       self.failure_type,
            "recommended_action": self.recommended_action,
            "safe_to_auto_heal":  self.safe_to_auto_heal,
            "severity":           self.severity,
            "confidence":         round(self.confidence, 3),
            "reasoning":          self.reasoning,
            "llm_used":           self.llm_used,
        }


@dataclass
class RecoveryResult:
    """What the deterministic recovery engine actually did."""
    action_taken: str
    status: Literal["SUCCESS", "FAILED", "ESCALATED", "SKIPPED"]
    output: dict = field(default_factory=dict)  # retry_count, quarantine_rows, etc.
    needs_validation: bool = True
    error: Optional[str] = None


@dataclass
class ValidationResult:
    """Post-recovery validation gate."""
    passed: bool
    checks: list = field(default_factory=list)  # [{name, status, message}]
    final_status: Literal["SUCCESS", "HUMAN_HANDOFF", "RETRY_RECOVERY"] = "SUCCESS"


@dataclass
class RunResult:
    """Full pipeline run outcome."""
    run_id: str
    pipeline_name: str
    context: FailureContext
    jev: Optional[JEVResult] = None
    recovery: Optional[RecoveryResult] = None
    validation: Optional[ValidationResult] = None

    @property
    def succeeded(self) -> bool:
        return (
            self.validation is not None
            and self.validation.passed
            and self.validation.final_status == "SUCCESS"
        )
