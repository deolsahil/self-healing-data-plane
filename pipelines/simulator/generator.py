"""
Dummy retail transaction pipeline — generates synthetic batches with injected failures.
Plug the self_healing framework into this to see it auto-heal in real time.
"""
from __future__ import annotations

import random
import string
import uuid
from datetime import datetime, timezone

import pandas as pd

CATEGORIES = ["groceries", "electronics", "clothing", "pharmacy", "bakery", "deli", "produce", "frozen"]
STORES     = ["STR_001", "STR_002", "STR_003", "STR_004", "STR_005"]

def _cust() -> str:
    return f"CUST_{random.randint(10000, 99999)}"

def _batch() -> str:
    return "".join(random.choices(string.ascii_lowercase + string.digits, k=8))

def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def generate_clean_batch(size: int = 50) -> pd.DataFrame:
    return pd.DataFrame([{
        "customer_id": _cust(),
        "amount":      round(random.uniform(1.99, 299.99), 2),
        "category":    random.choice(CATEGORIES),
        "store_id":    random.choice(STORES),
        "ts":          _now(),
    } for _ in range(size)])


def generate_bad_data_batch(size: int = 60) -> pd.DataFrame:
    rows = []
    for i in range(size):
        row = {
            "customer_id": _cust() if random.random() > 0.10 else None,
            "amount":      round(random.uniform(1.99, 299.99), 2),
            "category":    random.choice(CATEGORIES),
            "store_id":    random.choice(STORES),
            "ts":          _now(),
        }
        if i < 5:
            row["amount"] = round(random.uniform(-500, -0.01), 2)   # negative amounts
        elif i < 9:
            row["amount"] = round(random.uniform(50000, 199999), 2) # extreme outliers
        rows.append(row)
    return pd.DataFrame(rows)


def generate_schema_drift_batch(size: int = 50) -> pd.DataFrame:
    df = generate_clean_batch(size)
    df["loyalty_points"] = [random.randint(0, 5000) for _ in range(size)]
    df["discount_code"]  = [
        f"DC{random.randint(1000, 9999)}" if random.random() > 0.4 else None
        for _ in range(size)
    ]
    return df


def split_clean_quarantine(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return (clean_df, quarantine_df) based on data quality rules."""
    mask_null_cust   = df["customer_id"].isna()
    mask_neg_amount  = df["amount"] < 0
    mask_outlier     = df["amount"] > 10000
    bad_mask = mask_null_cust | mask_neg_amount | mask_outlier
    return df[~bad_mask].copy(), df[bad_mask].copy()


def quarantine_reason(row: dict) -> str:
    if row.get("customer_id") is None:
        return "null customer_id"
    if row.get("amount", 0) < 0:
        return f"negative amount: {row['amount']}"
    if row.get("amount", 0) > 10000:
        return f"outlier amount: {row['amount']}"
    return "unknown"
