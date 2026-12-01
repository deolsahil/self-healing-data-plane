"""
Retail Transactions ETL — Daily batch processor
Ingests raw transactions, validates data quality, transforms, and loads to PostgreSQL.

Pipeline : retail_transactions_etl
Table    : clean_transactions
Stages   : ingest → validate → transform → aggregate → load

Drop this file in /pipelines/ and the self-healing framework will monitor it,
detect failures, and generate AI-driven fixes automatically.
"""
from __future__ import annotations

import os
import sys
import uuid
from datetime import datetime, timezone

import pandas as pd
import psycopg2

# ── Pipeline identity ─────────────────────────────────────────────────────────

PIPELINE_NAME = "retail_transactions_etl"
TARGET_TABLE  = "clean_transactions"
BATCH_DATE    = datetime.now(timezone.utc).strftime("%Y-%m-%d")

# Scenario is injected by the runner (env var) — do not change this block.
# In production you'd replace the ingest() body with a real data source.
SCENARIO = os.getenv("PIPELINE_SCENARIO", "normal")

# ── Database config ───────────────────────────────────────────────────────────

DB = dict(
    host     = os.getenv("PG_HOST",     "localhost"),
    port     = int(os.getenv("PG_PORT", "5432")),
    dbname   = os.getenv("PG_DB",       "self_healing_db"),
    user     = os.getenv("PG_USER",     "postgres"),
    password = os.getenv("PG_PASSWORD", "postgres"),
)

# ── Data contract ─────────────────────────────────────────────────────────────

REQUIRED_COLUMNS = {"customer_id", "amount", "category", "store_id"}
AMOUNT_MIN       = 0.01         # every transaction must be positive
AMOUNT_MAX       = 50_000.00    # flag extreme outliers above this


# ── Stage 1: Ingest ───────────────────────────────────────────────────────────

def ingest() -> pd.DataFrame:
    """
    Load today's raw transaction batch from the upstream data source.
    In production: replace this body with your real source (S3, BigQuery, API, etc.)
    """
    # Resolve the project root so imports work regardless of cwd
    _root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if _root not in sys.path:
        sys.path.insert(0, _root)

    from pipelines.simulator.generator import (
        generate_clean_batch,
        generate_bad_data_batch,
        generate_schema_drift_batch,
    )

    if SCENARIO == "bad_data":
        df = generate_bad_data_batch(60)
    elif SCENARIO == "schema_drift":
        df = generate_schema_drift_batch(50)
    elif SCENARIO == "transient_timeout":
        raise ConnectionError(
            "Connection timeout: upstream data warehouse unreachable after 30s. "
            "Endpoint: retail-dw.internal:5439 (attempt 1/3)"
        )
    elif SCENARIO == "permission_denied":
        raise PermissionError(
            "403 Forbidden: BigQuery dataset 'prod.retail_transactions' requires "
            "roles/bigquery.dataViewer IAM role. Service account: etl-runner@prod.iam"
        )
    else:
        df = generate_clean_batch(50)

    print(f"[ingest] Loaded {len(df)} records for batch_date={BATCH_DATE}")
    return df


# ── Stage 2: Validate ─────────────────────────────────────────────────────────

def validate(df: pd.DataFrame) -> pd.DataFrame:
    """
    Enforce the data contract. Raises ValueError on any violation.
    The self-healing framework catches this and routes it to the AI healer.
    """
    # Schema check — required columns must all be present
    actual   = set(df.columns)
    missing  = REQUIRED_COLUMNS - actual
    extra    = actual - REQUIRED_COLUMNS - {"ts"}

    if missing:
        raise ValueError(
            f"Schema contract violation: required columns {sorted(missing)} are missing. "
            f"Source columns: {sorted(actual)}"
        )
    if extra:
        raise ValueError(
            f"Schema drift detected: unexpected columns {sorted(extra)} in source data. "
            f"Expected: {sorted(REQUIRED_COLUMNS)}. Got: {sorted(actual)}"
        )

    # Null check — every transaction needs a customer identifier
    null_ids = int(df["customer_id"].isna().sum())
    if null_ids > 0:
        raise ValueError(
            f"Data quality failure: {null_ids}/{len(df)} records have null customer_id. "
            f"All transactions require a valid customer identifier."
        )

    # Amount range check — amounts must be positive and within operating limits
    bad = df[(df["amount"] <= AMOUNT_MIN) | (df["amount"] > AMOUNT_MAX)]
    if len(bad) > 0:
        raise ValueError(
            f"Data quality failure: {len(bad)} records with invalid amounts "
            f"(min_seen={df['amount'].min():.2f}, valid_range={AMOUNT_MIN}–{AMOUNT_MAX}). "
            f"Business rule: all amounts must be positive and within operating range."
        )

    print(f"[validate] {len(df)} records passed all quality checks")
    return df


# ── Stage 3: Transform ────────────────────────────────────────────────────────

def transform(df: pd.DataFrame) -> pd.DataFrame:
    """Apply business enrichment: amount bucketing, derived flags, batch metadata."""
    df = df.copy()
    df["batch_date"]    = BATCH_DATE
    df["amount_bucket"] = pd.cut(
        df["amount"],
        bins   = [0, 25, 75, 200, 50_000],
        labels = ["micro", "small", "medium", "large"],
    )
    df["is_high_value"] = df["amount"] > 200.0
    print(f"[transform] Enriched {len(df)} records")
    return df


# ── Stage 4: Aggregate ────────────────────────────────────────────────────────

def aggregate(df: pd.DataFrame) -> dict:
    """Compute batch-level metrics for downstream monitoring."""
    return {
        "total_records":  len(df),
        "total_revenue":  round(float(df["amount"].sum()), 2),
        "avg_transaction": round(float(df["amount"].mean()), 2),
        "by_category":    df.groupby("category")["amount"].sum().round(2).to_dict(),
        "by_store":       df.groupby("store_id")["amount"].count().to_dict(),
    }


# ── Stage 5: Load ─────────────────────────────────────────────────────────────

def load(df: pd.DataFrame, batch_id: str) -> int:
    """Write validated, transformed records to PostgreSQL clean_transactions."""
    conn  = psycopg2.connect(**DB)
    count = 0
    try:
        with conn.cursor() as cur:
            for _, row in df.iterrows():
                cur.execute(
                    """INSERT INTO clean_transactions
                       (batch_id, run_id, customer_id, amount, category, store_id)
                       VALUES (%s, %s, %s, %s, %s, %s)""",
                    (
                        batch_id, batch_id,
                        str(row["customer_id"]),
                        float(row["amount"]),
                        str(row["category"]),
                        str(row["store_id"]),
                    ),
                )
                count += 1
        conn.commit()
    finally:
        conn.close()
    print(f"[load] Wrote {count} records → {TARGET_TABLE}")
    return count


# ── Stage 5b: Quarantine write ────────────────────────────────────────────────

def _write_quarantine(df: pd.DataFrame, batch_id: str, run_id: str, reason: str) -> int:
    """Write bad records to quarantine_transactions for human review."""
    if df.empty:
        return 0
    conn  = psycopg2.connect(**DB)
    count = 0
    try:
        with conn.cursor() as cur:
            for _, row in df.iterrows():
                cur.execute(
                    """INSERT INTO quarantine_transactions
                       (batch_id, run_id, customer_id, amount, category, store_id, quarantine_reason)
                       VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                    (
                        batch_id, run_id,
                        str(row.get("customer_id") or ""),
                        float(row["amount"]) if pd.notna(row.get("amount")) else None,
                        str(row.get("category") or ""),
                        str(row.get("store_id") or ""),
                        reason,
                    ),
                )
                count += 1
        conn.commit()
    finally:
        conn.close()
    print(f"[quarantine] Wrote {count} bad records → quarantine_transactions")
    return count


# ── Quarantine entry point (called by runner when action=QUARANTINE) ───────────

def run_quarantine(batch_id: str | None = None) -> dict:
    """
    Quarantine mode — separate valid from invalid records.
    Valid records go to clean_transactions; bad records go to quarantine_transactions.
    """
    batch_id = batch_id or f"retail_{BATCH_DATE}_{str(uuid.uuid4())[:6]}"

    df = ingest()

    # Schema check still hard-fails (can't quarantine missing columns)
    missing = REQUIRED_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(f"Schema contract violation: {sorted(missing)}")

    # Row-level quality check — tag bad rows instead of raising
    null_mask  = df["customer_id"].isna()
    range_mask = (df["amount"] <= AMOUNT_MIN) | (df["amount"] > AMOUNT_MAX)
    bad_mask   = null_mask | range_mask

    clean_df = df[~bad_mask].copy()
    quar_df  = df[bad_mask].copy()

    clean_written = 0
    if not clean_df.empty:
        clean_df      = transform(clean_df)
        metrics       = aggregate(clean_df)
        clean_written = load(clean_df, batch_id)

    quar_reason = []
    if null_mask.any():
        quar_reason.append(f"{int(null_mask.sum())} null customer_id")
    if range_mask.any():
        quar_reason.append(f"{int(range_mask.sum())} out-of-range amounts")
    quar_written = _write_quarantine(
        quar_df, batch_id, batch_id,
        reason="; ".join(quar_reason) or "failed quality check",
    )

    return {
        "status":          "success",
        "pipeline":        PIPELINE_NAME,
        "batch_id":        batch_id,
        "clean_rows":      clean_written,
        "quarantine_rows": quar_written,
        "batch_date":      BATCH_DATE,
    }


# ── Entry point ───────────────────────────────────────────────────────────────

def run(batch_id: str | None = None) -> dict:
    """Main pipeline entry point — called by the framework runner."""
    batch_id = batch_id or f"retail_{BATCH_DATE}_{str(uuid.uuid4())[:6]}"

    print(f"\n{'=' * 60}")
    print(f"[{PIPELINE_NAME}] batch={batch_id}  scenario={SCENARIO}")
    print(f"{'=' * 60}")

    df      = ingest()
    df      = validate(df)
    df      = transform(df)
    metrics = aggregate(df)
    written = load(df, batch_id)

    result = {
        "status":        "success",
        "pipeline":      PIPELINE_NAME,
        "batch_id":      batch_id,
        "records":       written,
        "total_revenue": metrics["total_revenue"],
        "batch_date":    BATCH_DATE,
        "metrics":       metrics,
    }
    print(f"[done] {result}")
    return result


if __name__ == "__main__":
    result = run()
    sys.exit(0 if result["status"] == "success" else 1)
