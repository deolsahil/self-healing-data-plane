"""
Live Postgres ETL pipeline — extract / transform / load interface.

Implements the warehouse-agnostic ETL contract expected by server.run_etl_pipeline():
  ensure_tables()             → create source/dest tables, seed source if empty
  extract()        → list[dict]
  get_schema()     → dict[col, type]        # actual schema of source
  validate_schema(actual)  → (extra, missing, wrong_type)
  transform(rows)  → list[str]              # data quality violations
  load(rows, run_id, extra_cols) → int      # rows written
  add_columns_to_dest(extra_cols, actual_schema) → None
  quarantine(bad_rows, run_id) → None

Any warehouse (BigQuery, Snowflake, Redshift…) can implement this same interface
and drop a file in pipelines/ — server.py picks it up automatically.
"""

import os
import psycopg2
import psycopg2.extras
from contextlib import contextmanager
from selfheal import healed

_SERVER_URL = os.getenv("SELFHEAL_SERVER_URL", "http://localhost:8000")

# ── Pipeline metadata (read by /api/pipelines) ──────────────────────────────
PIPELINE_META = {
    "name":        "Live Postgres ETL",
    "description": "Extracts from PostgreSQL source, validates schema and data quality, loads to destination",
    "warehouse":   "postgresql",
    "scenarios":   {},   # no fixed scenarios — failures detected organically from live data
}

# ── Schema contract ──────────────────────────────────────────────────────────
SOURCE_TABLE = "etl_source_transactions"
DEST_TABLE   = "etl_dest_transactions"

EXPECTED_SCHEMA: dict[str, str] = {
    "transaction_id": "character varying",
    "customer_id":    "character varying",
    "amount":         "numeric",
    "currency":       "character varying",
    "merchant":       "character varying",
    "category":       "character varying",
    "txn_date":       "timestamp with time zone",
    "status":         "character varying",
}

# Postgres info_schema type → DDL type for ALTER TABLE
_PG_TYPE_MAP: dict[str, str] = {
    "integer":                     "INTEGER",
    "bigint":                      "BIGINT",
    "smallint":                    "SMALLINT",
    "numeric":                     "NUMERIC",
    "double precision":            "DOUBLE PRECISION",
    "real":                        "REAL",
    "boolean":                     "BOOLEAN",
    "character varying":           "VARCHAR(255)",
    "text":                        "TEXT",
    "timestamp with time zone":    "TIMESTAMPTZ",
    "timestamp without time zone": "TIMESTAMP",
    "date":                        "DATE",
    "uuid":                        "UUID",
}

# ── Connection ───────────────────────────────────────────────────────────────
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


# ── Lifecycle ────────────────────────────────────────────────────────────────
def ensure_tables() -> None:
    """Create source/dest tables if they don't exist; seed source if empty."""
    with _conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"""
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
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {DEST_TABLE} (
                    id             SERIAL PRIMARY KEY,
                    transaction_id VARCHAR(50) UNIQUE NOT NULL,
                    customer_id    VARCHAR(20) NOT NULL,
                    amount         NUMERIC(12,2) NOT NULL,
                    currency       VARCHAR(3)  NOT NULL,
                    merchant       VARCHAR(100),
                    category       VARCHAR(50),
                    txn_date       TIMESTAMPTZ NOT NULL,
                    status         VARCHAR(20) NOT NULL,
                    loaded_at      TIMESTAMPTZ DEFAULT now(),
                    run_id         VARCHAR(32)
                )""")
            cur.execute(f"SELECT COUNT(*) FROM {SOURCE_TABLE}")
            if cur.fetchone()[0] == 0:
                _seed(cur)
        conn.commit()


def _seed(cur) -> None:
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
    cur.executemany(
        f"""INSERT INTO {SOURCE_TABLE}
            (transaction_id, customer_id, amount, currency, merchant, category, status)
            VALUES (%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (transaction_id) DO NOTHING""",
        rows,
    )


# ── Extract ──────────────────────────────────────────────────────────────────
@healed(pipeline="postgres_etl/extract", server_url=_SERVER_URL, retry_safe=True, max_retries=0)
def extract() -> list[dict]:
    """Read all rows from the source table."""
    return _fetch(f"SELECT * FROM {SOURCE_TABLE} ORDER BY id")


# ── Schema validation ────────────────────────────────────────────────────────
def get_schema() -> dict[str, str]:
    """Return actual column→type mapping for the source table."""
    rows = _fetch(
        """SELECT column_name, data_type
           FROM information_schema.columns
           WHERE table_name = %s AND table_schema = 'public'
             AND column_name NOT IN ('id')
           ORDER BY ordinal_position""",
        (SOURCE_TABLE,),
    )
    return {r["column_name"]: r["data_type"] for r in rows}


def get_dest_schema() -> dict[str, str]:
    """Return actual column→type mapping for the destination table."""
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
    Compare actual source schema against EXPECTED_SCHEMA.
    Returns (extra_cols, missing_cols, wrong_type_cols).
    All three empty = schema is clean.
    """
    extra    = [c for c in actual   if c not in EXPECTED_SCHEMA]
    missing  = [c for c in EXPECTED_SCHEMA if c not in actual]
    wrong_t  = [c for c in EXPECTED_SCHEMA
                if c in actual and actual[c] != EXPECTED_SCHEMA[c]]
    return extra, missing, wrong_t


# ── Transform ────────────────────────────────────────────────────────────────
@healed(pipeline="postgres_etl/transform", server_url=_SERVER_URL, retry_safe=True, max_retries=0)
def transform(rows: list[dict]) -> list[str]:
    """Data quality checks. Returns list of human-readable violation strings."""
    violations = []

    null_cids = [r.get("transaction_id", "?") for r in rows if not r.get("customer_id")]
    if null_cids:
        violations.append(f"{len(null_cids)} row(s) with NULL customer_id: {null_cids[:3]}")

    try:
        neg = [r.get("transaction_id", "?") for r in rows
               if r.get("amount") is not None and float(r["amount"]) <= 0]
    except (TypeError, ValueError):
        violations.append("'amount' column contains non-numeric values — possible type change")
        neg = []
    if neg:
        violations.append(f"{len(neg)} row(s) with amount ≤ 0: {neg[:3]}")

    return violations


# ── Load ─────────────────────────────────────────────────────────────────────
_BASE_COLS = ["transaction_id", "customer_id", "amount", "currency",
              "merchant", "category", "txn_date", "status"]


@healed(pipeline="postgres_etl/load", server_url=_SERVER_URL, retry_safe=True, max_retries=0)
def load(rows: list[dict], run_id: str, extra_cols: list[str] | None = None) -> int:
    """Upsert rows into dest. Pass extra_cols to include schema-drift columns."""
    all_cols = _BASE_COLS + [c for c in (extra_cols or []) if c not in _BASE_COLS] + ["run_id"]
    col_sql  = ", ".join(all_cols)
    ph       = ", ".join(["%s"] * len(all_cols))
    updates  = ", ".join(f"{c}=EXCLUDED.{c}" for c in all_cols if c != "transaction_id")

    with _conn() as conn:
        with conn.cursor() as cur:
            for r in rows:
                vals = [
                    r.get("transaction_id"), r.get("customer_id"),
                    float(r.get("amount") or 0), r.get("currency", "USD"),
                    r.get("merchant"), r.get("category"),
                    r.get("txn_date"), r.get("status", "completed"),
                ]
                for ec in (extra_cols or []):
                    vals.append(r.get(ec))
                vals.append(run_id)
                cur.execute(
                    f"""INSERT INTO {DEST_TABLE} ({col_sql})
                        VALUES ({ph})
                        ON CONFLICT (transaction_id) DO UPDATE SET {updates}""",
                    vals,
                )
        conn.commit()
    return len(rows)


def add_columns_to_dest(extra_cols: list[str], actual_schema: dict[str, str]) -> None:
    """ALTER TABLE dest to add columns that appeared in source (schema drift recovery)."""
    with _conn() as conn:
        with conn.cursor() as cur:
            for col in extra_cols:
                pg_type = _PG_TYPE_MAP.get(actual_schema.get(col, ""), "TEXT")
                cur.execute(
                    f"ALTER TABLE {DEST_TABLE} ADD COLUMN IF NOT EXISTS {col} {pg_type}"
                )
        conn.commit()


def repair_schema() -> None:
    """Re-add any missing dest columns. Safe to call at any time — uses ADD COLUMN IF NOT EXISTS."""
    expected = [
        ("transaction_id", "VARCHAR(50)  NOT NULL DEFAULT ''"),
        ("customer_id",    "VARCHAR(20)  NOT NULL DEFAULT ''"),
        ("amount",         "NUMERIC(12,2) NOT NULL DEFAULT 0"),
        ("currency",       "VARCHAR(3)   NOT NULL DEFAULT 'USD'"),
        ("merchant",       "VARCHAR(100)"),
        ("category",       "VARCHAR(50)"),
        ("txn_date",       "TIMESTAMPTZ NOT NULL DEFAULT now()"),
        ("status",         "VARCHAR(20)  NOT NULL DEFAULT 'completed'"),
        ("loaded_at",      "TIMESTAMPTZ DEFAULT now()"),
        ("run_id",         "VARCHAR(32)"),
    ]
    with _conn() as conn:
        with conn.cursor() as cur:
            for col, typ in expected:
                try:
                    cur.execute(f"ALTER TABLE {DEST_TABLE} ADD COLUMN IF NOT EXISTS {col} {typ}")
                except Exception:
                    pass
        conn.commit()


def quarantine(bad_rows: list[dict], run_id: str) -> None:
    """Write bad rows to quarantine_transactions."""
    if not bad_rows:
        return
    with _conn() as conn:
        with conn.cursor() as cur:
            for r in bad_rows:
                reason = ("null customer_id" if not r.get("customer_id")
                          else f"invalid amount: {r.get('amount')}")
                cur.execute(
                    """INSERT INTO quarantine_transactions
                       (batch_id, run_id, customer_id, amount, category, store_id, quarantine_reason)
                       VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                    (f"etl_{run_id}", run_id, str(r.get("customer_id") or ""),
                     float(r.get("amount") or 0), r.get("category", ""), "", reason),
                )
        conn.commit()
