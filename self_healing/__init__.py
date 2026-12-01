"""
Self-Healing Data Plane
~~~~~~~~~~~~~~~~~~~~~~~

JEV decides. Code executes. Validation confirms.

Quick start:
    from self_healing import SelfHealingPipeline

    pipeline = SelfHealingPipeline("my_pipeline")

    try:
        df = load_data()
        result = pipeline.run(df, table_name="target_table")
    except Exception as e:
        result = pipeline.handle_failure(e, task_name="load_step")

    print(result.recovery.action_taken)  # RETRY | QUARANTINE | ADD_COLUMN | ESCALATE ...
    print(result.succeeded)              # True / False
"""
import logging
from pathlib import Path

try:
    from dotenv import load_dotenv
    _env = Path(__file__).parent.parent / ".env"
    if _env.exists():
        load_dotenv(_env, override=False)
except ImportError:
    pass

from .classifier import classify_failure, aclassify_failure
from .memory import FailureMemory
from .models import FailureContext, JEVResult, RecoveryResult, RunResult, ValidationResult
from .pipeline import SelfHealingPipeline
from .recovery import execute_recovery, validate_recovery

logging.getLogger(__name__).addHandler(logging.NullHandler())

__all__ = [
    "SelfHealingPipeline",
    "classify_failure",
    "aclassify_failure",
    "execute_recovery",
    "validate_recovery",
    "FailureMemory",
    "FailureContext",
    "JEVResult",
    "RecoveryResult",
    "RunResult",
    "ValidationResult",
]
