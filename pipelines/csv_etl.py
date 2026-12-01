"""
CSV file-based ETL pipeline — extract / transform / load interface.

Implements the same ETL contract as postgres_etl.py:
  ensure_tables()              → create dest + quarantine tables
  extract()         → list[dict]
  get_schema()      → dict[col, type]   # inferred from CSV headers + data
  validate_schema(actual)  → (extra, missing, wrong_type)
  transform(rows)   → list[str]         # data quality violations
  load(rows, run_id, extra_cols) → int  # rows written
  add_columns_to_dest(extra_cols, actual_schema) → None
  get_dest_schema() → dict[col, type]
  quarantine(bad_rows, run_id) → None

Source: CSV files in data/sales/*.csv
Dest:   csv_dest_sales (Postgres)
"""

import csv
import json
import os
from contextlib import contextmanager
from pathlib import Path

import psycopg2
import psycopg2.extras

# ── Pipeline metadata ─────────────────────────────────────────────────────────
PIPELINE_META = {
    "name":        "CSV File ETL",
    "description": "Reads sales CSVs, validates schema and data quality, loads to Postgres",
    "warehouse":   "csv→postgresql",
    "scenarios":   {},
}

# ── Config ────────────────────────────────────────────────────────────────────
SALES_DIR  = Path(__file__).parent.parent / "data" / "sales"
DEST_TABLE = "csv_dest_sales"
QUARANTINE_TABLE = "quarantine_csv_sales"
CONFLICT_KEY = "sale_id"

EXPECTED_SCHEMA: dict[str, str] = {
    "sale_id":      "character varying",
    "product_name": "character varying",
    "category":     "character varying",
    "quantity":     "integer",
    "unit_price":   "numeric",
    "total_price":  "numeric",
    "sale_date":    "character varying",
    "region":       "character varying",
}

_PG_TYPE_MAP: dict[str, str] = {
    "integer":           "INTEGER",
    "numeric":           "NUMERIC",
    "character varying": "VARCHAR(255)",
    "text":              "TEXT",
    "boolean":           "BOOLEAN",
}

# ── Connection ────────────────────────────────────────────────────────────────
def _dsn() -> dict:
    return {
        "host":     os.getenv("PG_HOST",     "localhost"),
        "port":     int(os.getenv("PG_PORT", "5432")),
        "dbname":   os.getenv("PG_DB",       "self_healing_db"),
        "user":     os.getenv("PG_USER",     "postgres"),
        "password": os.getenv("PG_PASSWORD", "postgres"),
    }

@contextmanager
def _conn():
    conn = psycopg2.connect(**_dsn())
    try:
        yield conn
    finally:
        conn.close()

def _fetch(sql: str, params=None) -> list[dict]:
    with _conn() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]


# ── Lifecycle ─────────────────────────────────────────────────────────────────
def ensure_tables() -> None:
    """Create dest and quarantine tables if they don't exist."""
    with _conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {DEST_TABLE} (
                    id           SERIAL PRIMARY KEY,
                    sale_id      VARCHAR(50) UNIQUE NOT NULL,
                    product_name VARCHAR(255),
                    category     VARCHAR(100),
                    quantity     INTEGER,
                    unit_price   NUMERIC(12,4),
                    total_price  NUMERIC(12,4),
                    sale_date    VARCHAR(20),
                    region       VARCHAR(100),
                    loaded_at    TIMESTAMPTZ DEFAULT now(),
                    run_id       VARCHAR(32)
                )""")
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {QUARANTINE_TABLE} (
                    id               SERIAL PRIMARY KEY,
                    run_id           VARCHAR(32),
                    row_data         TEXT,
                    quarantine_reason TEXT,
                    created_at       TIMESTAMPTZ DEFAULT now()
                )""")
        conn.commit()


# ── Extract ───────────────────────────────────────────────────────────────────
def extract() -> list[dict]:
    """Read all *.csv files from data/sales/ and return rows as list of dicts."""
    rows: list[dict] = []
    for path in sorted(SALES_DIR.glob("*.csv")):
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                rows.append(dict(row))
    return rows


# ── Schema inference ──────────────────────────────────────────────────────────
def _infer_type(values: list[str]) -> str:
    """Infer pg type from a sample of string values. Varchar fallback."""
    non_empty = [v for v in values if v.strip()]
    if not non_empty:
        return "character varying"
    # Try integer first (stricter), then numeric, else varchar
    try:
        for v in non_empty:
            int(v)
        return "integer"
    except ValueError:
        pass
    try:
        for v in non_empty:
            float(v)
        return "numeric"
    except ValueError:
        pass
    return "character varying"


def get_schema() -> dict[str, str]:
    """Infer column→pg_type from CSV files by sampling actual data."""
    rows = extract()
    if not rows:
        return {}
    headers = list(rows[0].keys())
    col_values: dict[str, list[str]] = {h: [] for h in headers}
    for r in rows:
        for h in headers:
            col_values[h].append(r.get(h, "") or "")
    return {h: _infer_type(col_values[h]) for h in headers}


def get_dest_schema() -> dict[str, str]:
    """Return actual column→pg_type for the destination table."""
    rows = _fetch(
        """SELECT column_name, data_type
           FROM information_schema.columns
           WHERE table_name = %s AND table_schema = 'public'
             AND column_name NOT IN ('id')
           ORDER BY ordinal_position""",
        (DEST_TABLE,),
    )
    return {r["column_name"]: r["data_type"] for r in rows}


def validate_schema(actual: dict[str, str]) -> tuple[list[str], list[str], list[str]]:
    """
    Compare actual inferred schema against EXPECTED_SCHEMA.
    Returns (extra_cols, missing_cols, wrong_type_cols).
    """
    extra   = [c for c in actual if c not in EXPECTED_SCHEMA]
    missing = [c for c in EXPECTED_SCHEMA if c not in actual]
    wrong_t = [c for c in EXPECTED_SCHEMA
               if c in actual and actual[c] != EXPECTED_SCHEMA[c]]
    return extra, missing, wrong_t


# ── Transform ─────────────────────────────────────────────────────────────────
def transform(rows: list[dict]) -> list[str]:
    """
    Data quality checks + compute total_price = quantity * unit_price.
    Returns list of violation strings (empty = clean).
    Mutates rows in-place: fills total_price where computable, coerces types.
    """
    violations: list[str] = []
    null_ids:  list[str] = []
    neg_qty:   list[str] = []
    neg_price: list[str] = []

    for r in rows:
        sid = r.get("sale_id", "?")

        # Coerce quantity
        qty_raw = r.get("quantity", "")
        if qty_raw is None or str(qty_raw).strip() == "":
            r["quantity"] = None
        else:
            try:
                r["quantity"] = int(str(qty_raw).strip())
            except ValueError:
                violations.append(f"{sid}: quantity '{qty_raw}' is not an integer")
                r["quantity"] = None

        # Coerce unit_price
        up_raw = r.get("unit_price", "")
        if up_raw is None or str(up_raw).strip() == "":
            r["unit_price"] = None
        else:
            try:
                r["unit_price"] = float(str(up_raw).strip())
            except ValueError:
                violations.append(f"{sid}: unit_price '{up_raw}' is not numeric")
                r["unit_price"] = None

        # Compute / verify total_price
        tp_raw = r.get("total_price", "")
        if tp_raw is None or str(tp_raw).strip() == "":
            # Compute from parts if available
            if r["quantity"] is not None and r["unit_price"] is not None:
                r["total_price"] = round(r["quantity"] * r["unit_price"], 4)
            else:
                r["total_price"] = None
                null_ids.append(sid)
        else:
            try:
                r["total_price"] = float(str(tp_raw).strip())
            except ValueError:
                violations.append(f"{sid}: total_price '{tp_raw}' is not numeric")
                r["total_price"] = None

        # Validate ranges
        if r["quantity"] is not None and r["quantity"] < 0:
            neg_qty.append(sid)
        if r["unit_price"] is not None and r["unit_price"] < 0:
            neg_price.append(sid)

        # Normalize empty strings to None
        for col in ("product_name", "category", "sale_date", "region"):
            if r.get(col, "").strip() == "":
                r[col] = None

    if null_ids:
        violations.append(f"{len(null_ids)} row(s) with uncomputable total_price: {null_ids[:5]}")
    if neg_qty:
        violations.append(f"{len(neg_qty)} row(s) with negative quantity: {neg_qty[:5]}")
    if neg_price:
        violations.append(f"{len(neg_price)} row(s) with negative unit_price: {neg_price[:5]}")

    return violations


# ── Load ──────────────────────────────────────────────────────────────────────
_BASE_COLS = ["sale_id", "product_name", "category", "quantity",
              "unit_price", "total_price", "sale_date", "region"]


def load(rows: list[dict], run_id: str, extra_cols: list[str] | None = None) -> int:
    """Upsert rows into csv_dest_sales. Returns number of rows written."""
    all_cols = _BASE_COLS + [c for c in (extra_cols or []) if c not in _BASE_COLS] + ["run_id"]
    col_sql  = ", ".join(all_cols)
    ph       = ", ".join(["%s"] * len(all_cols))
    updates  = ", ".join(f"{c}=EXCLUDED.{c}" for c in all_cols if c != CONFLICT_KEY)

    with _conn() as conn:
        with conn.cursor() as cur:
            for r in rows:
                vals = [
                    r.get("sale_id"),
                    r.get("product_name"),
                    r.get("category"),
                    r.get("quantity"),
                    r.get("unit_price"),
                    r.get("total_price"),
                    r.get("sale_date"),
                    r.get("region"),
                ]
                for ec in (extra_cols or []):
                    vals.append(r.get(ec))
                vals.append(run_id)
                cur.execute(
                    f"""INSERT INTO {DEST_TABLE} ({col_sql})
                        VALUES ({ph})
                        ON CONFLICT ({CONFLICT_KEY}) DO UPDATE SET {updates}""",
                    vals,
                )
        conn.commit()
    return len(rows)


def add_columns_to_dest(extra_cols: list[str], actual_schema: dict[str, str]) -> None:
    """ALTER TABLE dest to add new columns detected via schema drift."""
    with _conn() as conn:
        with conn.cursor() as cur:
            for col in extra_cols:
                pg_type = _PG_TYPE_MAP.get(actual_schema.get(col, ""), "TEXT")
                cur.execute(
                    f"ALTER TABLE {DEST_TABLE} ADD COLUMN IF NOT EXISTS {col} {pg_type}"
                )
        conn.commit()


# ── Quarantine ────────────────────────────────────────────────────────────────
def quarantine(bad_rows: list[dict], run_id: str) -> None:
    """Write bad rows to quarantine_csv_sales."""
    if not bad_rows:
        return
    with _conn() as conn:
        with conn.cursor() as cur:
            for r in bad_rows:
                if not r.get("quantity") and not r.get("total_price"):
                    reason = "null quantity and total_price"
                elif not r.get("region"):
                    reason = "null region"
                else:
                    reason = "data quality violation"
                cur.execute(
                    f"""INSERT INTO {QUARANTINE_TABLE} (run_id, row_data, quarantine_reason)
                        VALUES (%s, %s, %s)""",
                    (run_id, json.dumps(r, default=str), reason),
                )
        conn.commit()


# ── Entry point (called by runner.py) ────────────────────────────────────────
def run(run_id: str) -> dict:
    """Full ETL: ensure tables → extract → transform → load. Returns summary."""
    ensure_tables()
    rows = extract()
    if not rows:
        raise RuntimeError("No CSV files found in data/sales/")

    violations = transform(rows)

    # Split: good rows load directly; bad rows go to quarantine
    bad_rows  = [r for r in rows if not r.get("sale_id") or not r.get("region")]
    good_rows = [r for r in rows if r not in bad_rows]

    n = load(good_rows, run_id)
    if bad_rows:
        quarantine(bad_rows, run_id)

    return {
        "rows_written":    n,
        "rows_quarantined": len(bad_rows),
        "violations":      violations,
    }
