"""Schema drift + data anomaly detection — pandas-based, replaces Spark analyzer."""
from typing import Any, Optional

import pandas as pd

from .memory import FailureMemory
from .models import AnalysisResult


def analyze_schema(df: pd.DataFrame, table_name: str, memory: FailureMemory) -> AnalysisResult:
    """Compare incoming DataFrame schema to registered schema."""
    # Use raw str(dtype) — must be consistent with how pipeline.py registers schema
    source_schema = {col: str(df[col].dtype) for col in df.columns}
    registered = memory.get_registered_schema(table_name)

    if not registered:
        # First run — no drift possible
        memory.register_schema(table_name, source_schema)
        return AnalysisResult(failure_type="NO_ISSUE")

    new_columns = {c: t for c, t in source_schema.items() if c not in registered}
    type_mismatches = {
        c: {"source_type": source_schema[c], "target_type": registered[c]}
        for c in source_schema
        if c in registered and source_schema[c] != registered[c]
    }

    if new_columns:
        return AnalysisResult(
            failure_type="SCHEMA_DRIFT",
            drift_type="COLUMN_ADDITION",
            safe_to_auto_fix=True,
            new_columns=new_columns,
        )
    if type_mismatches:
        return AnalysisResult(
            failure_type="SCHEMA_DRIFT",
            drift_type="TYPE_MISMATCH",
            safe_to_auto_fix=False,
            type_mismatches=type_mismatches,
        )
    return AnalysisResult(failure_type="NO_ISSUE")


def analyze_anomalies(df: pd.DataFrame, column: str, expected_min: float, expected_max: float) -> AnalysisResult:
    """IQR-based outlier detection on a numeric column."""
    if column not in df.columns:
        return AnalysisResult(failure_type="NO_ISSUE")

    series = df[column].dropna()
    if series.empty:
        return AnalysisResult(failure_type="NO_ISSUE")

    outliers = series[(series < expected_min) | (series > expected_max)]
    outlier_pct = len(outliers) / len(series)

    if outlier_pct == 0:
        return AnalysisResult(failure_type="NO_ISSUE")

    return AnalysisResult(
        failure_type="DATA_ANOMALY",
        safe_to_auto_fix=outlier_pct < 0.01,
        data_anomalies={
            "column": column,
            "expected_range": f"{expected_min}–{expected_max}",
            "observed_min": float(series.min()),
            "observed_max": float(series.max()),
            "observed_avg": float(series.mean()),
            "outlier_count": int(len(outliers)),
            "outlier_pct": round(float(outlier_pct), 6),
        },
    )


def analyze_failure(
    df: pd.DataFrame,
    table_name: str,
    memory: FailureMemory,
    anomaly_column: Optional[str] = None,
    expected_min: Optional[float] = None,
    expected_max: Optional[float] = None,
) -> AnalysisResult:
    """Run schema drift then (optionally) anomaly detection."""
    schema_result = analyze_schema(df, table_name, memory)
    if schema_result.failure_type != "NO_ISSUE":
        return schema_result

    if anomaly_column and expected_min is not None and expected_max is not None:
        return analyze_anomalies(df, anomaly_column, expected_min, expected_max)

    return AnalysisResult(failure_type="NO_ISSUE")
