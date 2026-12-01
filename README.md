# Self-Healing Data Plane

> AI-powered failure detection, classification, and recovery for any Python data pipeline

## What is this?

A framework for making ETL and data pipelines self-healing. When a pipeline raises an exception, the framework classifies the failure using a TypeSafe JEV AI classifier (with local Ollama and keyword fallback), determines the failure type — SCHEMA_DRIFT, BAD_DATA, TRANSIENT, PERMISSION, RESOURCE, CODE_DEFECT, or UNKNOWN — and either applies an automated fix or routes the incident to a human approval queue. The `selfheal-sdk` package (pip installable) lets you wrap any Python function with a single decorator.

---

## Architecture

```
Pipeline raises exception
        │
        ▼
  @healed / SelfHealingPipeline
        │
        ▼
  classify_failure()         ← TypeSafe JEV → Anthropic → Ollama (local) → keyword fallback
        │
        ├─ failure_type      TRANSIENT | SCHEMA_DRIFT | BAD_DATA | PERMISSION | RESOURCE | CODE_DEFECT | UNKNOWN
        ├─ recommended_action RETRY | ADD_COLUMN | QUARANTINE | SKIP_PARTITION | ESCALATE | STOP_PIPELINE
        ├─ safe_to_auto_heal YES / NO
        ├─ severity          1 → 5
        └─ confidence        0.0 → 1.0
        │
        ▼
  normalize_decision()       ← deterministic gate — no LLM
        │
        ├─ RETRY             exponential backoff retry (requires retry_safe=True)
        ├─ ADD_COLUMN        schema evolution via add_columns_to_dest() hook
        ├─ QUARANTINE        isolate bad rows via run_quarantine() hook
        └─ ESCALATE          → HUMAN_HANDOFF (approval queue / on_escalate callback)
```

---

## Quick Start

### 1. Postgres

Any Postgres 14+ works. With Docker:

```bash
docker run -d --name shdp-postgres -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:16
createdb -h localhost -U postgres self_healing_db          # password: postgres
psql -h localhost -U postgres -d self_healing_db -f db/init.sql
```

`db/init.sql` creates `raw_transactions`, `clean_transactions`, `quarantine_transactions`,
`healing_log` and `approval_queue`. The ETL pipelines create their own source/destination
tables on first run. `python db/reset.py` truncates the core tables (`--drop` recreates them).

### 2. Python

```bash
python -m venv .venv && source .venv/bin/activate     # Python 3.11+
pip install -r requirements.txt                       # also installs ./sdk in editable mode
cp .env.example .env                                  # PG_* and optional API keys
```

With no API keys set, classification falls back to a deterministic keyword classifier, so
everything below runs fully offline.

### 3. Dashboard

```bash
uvicorn server:app --port 8000        # or: python server.py
# open http://localhost:8000
```

If you use another port, set `SELFHEAL_SERVER_URL` to match (the `@healed` SDK in
`pipelines/postgres_etl.py` reports failures there).

### 4. Run the scenarios

From the dashboard, or via the API:

```bash
for s in normal bad_data schema_drift transient_timeout permission_denied; do
  curl -s -X POST localhost:8000/api/runs/trigger -H 'content-type: application/json' -d "{\"scenario\":\"$s\"}"
done
curl -s localhost:8000/api/runs        # status per run
```

| Scenario | Classified as | Outcome |
|:---------|:--------------|:--------|
| `normal` | — | `success`, 50 rows to `clean_transactions` |
| `bad_data` | BAD_DATA | `healed`: bad rows to `quarantine_transactions`, rest to `clean_transactions` |
| `schema_drift` | SCHEMA_DRIFT | `healed`: ADD_COLUMN for `loyalty_points`, `discount_code` |
| `transient_timeout` | TRANSIENT | `healed`: retried with backoff |
| `permission_denied` | PERMISSION | `escalated`: fix proposal lands in the approval queue |

Real pipelines:

```bash
# Live Postgres ETL (source -> dest tables, schema-drift repair, quarantine)
curl -s -X POST localhost:8000/api/runs/trigger -H 'content-type: application/json' -d '{"pipeline":"postgres_etl"}'

# Any file in pipelines/ through the AI healer (scripts/runner.py)
curl -s -X POST localhost:8000/api/pipeline/run-file -H 'content-type: application/json' -d '{"file":"retail_etl.py","scenario":"normal"}'
curl -s -X POST localhost:8000/api/pipeline/run-file -H 'content-type: application/json' -d '{"file":"retail_etl.py","scenario":"bad_data"}'
```

`retail_etl.py` with `bad_data` is classified BAD_DATA/QUARANTINE. With an LLM backend that
confirms it, the runner calls `run_quarantine()`; with the keyword fallback alone the
decision is advisory, so the run goes to the approval queue (`HUMAN_HANDOFF`) instead of
claiming success.

Approve or reject a queued incident with `POST /api/approve/{run_id}` and body
`{"action": "approve"}` or `{"action": "reject"}`.

### 5. Tests

`tests/harness_test.py` is an end-to-end harness (16 cases: quarantine, ADD_COLUMN auto-heal,
type mismatch, retry, permission/SA expiry escalation, max retries, schema repair, ...) that
drives a running server and checks Postgres directly:

```bash
SH_SERVER=http://localhost:8000 python tests/harness_test.py   # writes test_report_<ts>.md
```

It mutates the ETL tables, so point it at a throwaway database.

### SDK (for any Python function)

```bash
pip install -e ./sdk          # selfheal-sdk; extras: [typesafe], [anthropic], [ollama], [all]
```

```python
from selfheal import healed

@healed(pipeline="my_etl", retry_safe=True)
def run_etl():
    # your pipeline code
    ...
```

See `sdk/README.md` for options.

---

## Project Layout

```
server.py                  FastAPI app: REST API, SSE event stream, Postgres writes, approval queue
ui/                        Dashboard (vanilla HTML/JS/CSS, served by server.py)
scripts/runner.py          Runs a pipeline .py file; on failure calls the healer and applies the fix
scripts/ingest_runbook.py  Seeds failure memory with the patterns documented in RUNBOOK.md
self_healing/              Core library (classifier, recovery, analyzer, memory, proposer, healer)
sdk/                       selfheal-sdk: the @healed decorator, pip-installable
pipelines/                 postgres_etl.py, retail_etl.py, csv_etl.py, simulator/ (demo data)
db/init.sql, db/reset.py   Postgres schema and reset helper
tests/harness_test.py      End-to-end harness against a running server
RUNBOOK.md                 Failure catalogue the classifier is seeded with
docs/architecture.html     Architecture diagram
```

Failure memory and the schema registry live in a local SQLite file (`self_healing.db`,
created in the working directory, gitignored).

---

## File Execution Order

Two entry points exist — the **web server** path and the **library** path. Both converge on the same healing core.

### Path 1 — Web Server (FastAPI + UI)

```
uvicorn server:app                  ← START HERE
│
├── on startup:
│     scripts/ingest_runbook.py     ← seeds memory with RUNBOOK.md patterns (runs once)
│     self_healing/memory.py        ← initialises SQLite (self_healing.db)
│
├── POST /api/runs/trigger          ← simulator scenarios + pipelines/postgres_etl.py
│
└── POST /api/pipeline/run-file:
      scripts/runner.py             ← executes your pipeline .py file
      │   ↓ pipeline raises
      self_healing/healer.py        ← AI reads code + traceback → Ollama (local) or keyword fallback
      │   ↓ healing decision
      server.py                     ← emits SSE events to UI, writes result to PostgreSQL
```

### Path 2 — Library (SelfHealingPipeline)

```
your_pipeline.py
  from self_healing import SelfHealingPipeline   ← START HERE

  self_healing/__init__.py          ← 1st: public API, loads .env
  self_healing/models.py            ← 2nd: loaded by everything (dataclasses only, no logic)
  self_healing/memory.py            ← 3rd: FailureMemory opens SQLite connection

  pipeline.SelfHealingPipeline.run() or .handle_failure()   ← 4th: orchestrator
  │
  ├── self_healing/analyzer.py      ← 5th: detects schema drift + data anomalies
  │     calls memory.py             ← reads registered schema to compare
  │
  ├── self_healing/classifier.py    ← 6th: JEV — only file that calls an LLM
  │     calls memory.py             ← reads failure history as context for LLM
  │     backends in order:
  │       1. TypeSafe.ai Jev  (TYPESAFE_API_KEY)
  │       2. Anthropic Claude  (ANTHROPIC_API_KEY)
  │       3. Ollama local LLM  (SH_OLLAMA_BASE_URL, default: localhost:11434)
  │       4. keyword fallback (always available)
  │     → returns: failure_type, action, confidence, severity, safe_to_auto_heal
  │
  ├── self_healing/recovery.py      ← 7th: executes the action — NO LLM, pure logic
  │     dispatches to:
  │       _retry()          → TRANSIENT failures
  │       _add_column()     → SCHEMA_DRIFT (additive only)
  │       _quarantine()     → BAD_DATA
  │       _skip_partition() → partial bad data
  │       _stop_pipeline()  → severity 5 / critical
  │       _escalate()       → everything else
  │     calls memory.py             ← logs healing outcome
  │
  ├── self_healing/recovery.py      ← 8th: validate_recovery() confirms action worked
  │
  ├── self_healing/proposer.py      ← 9th: only for severity ≥ 4
  │     Gemini → Ollama → template fix proposal → lands in approval queue for human review
  │
  └── self_healing/memory.py        ← 10th (last): persists final RunResult to SQLite
```

### File responsibilities at a glance

| File | Runs | What it does | Calls |
|:-----|:----:|:-------------|:------|
| `server.py` | 1st (web) | FastAPI app — HTTP endpoints, SSE event bus, PostgreSQL, approval queue | `scripts/runner.py`, `scripts/ingest_runbook.py` |
| `scripts/runner.py` | 2nd (web) | Executes pipeline `.py` files; catches exceptions and triggers healing | `self_healing/healer.py` |
| `self_healing/healer.py` | 3rd (web) | AI healer — reads pipeline source code, sends to LLM, returns fix | Ollama local API |
| `scripts/ingest_runbook.py` | startup | Seeds `self_healing.db` with runbook patterns as synthetic history | `memory.py` |
| `self_healing/__init__.py` | 1st (lib) | Public API surface — `SelfHealingPipeline`, `classify_failure`, `.env` load | `pipeline.py`, `classifier.py` |
| `self_healing/models.py` | 2nd (lib) | Typed dataclasses only — `FailureContext`, `JEVResult`, `RecoveryResult`, `RunResult` | nothing |
| `self_healing/memory.py` | 3rd (lib) | SQLite persistence — failure history, schema registry, healing log, approval queue | nothing |
| `self_healing/pipeline.py` | 4th (lib) | **Orchestrator** — glues all steps together in order; maps Python exceptions to failure types | `analyzer.py`, `classifier.py`, `recovery.py`, `memory.py` |
| `self_healing/analyzer.py` | 5th (lib) | Schema drift detection (new columns, type mismatches) and data anomaly detection | `memory.py` |
| `self_healing/classifier.py` | 6th (lib) | **JEV classifier** — only file that calls LLMs; includes hard guardrails (`normalize_decision`) | TypeSafe / Anthropic / Ollama APIs, `memory.py` |
| `self_healing/recovery.py` | 7th (lib) | **Deterministic recovery** — dispatches action, then validates result; no LLM | `memory.py`, `analyzer.py` |
| `self_healing/proposer.py` | 8th (lib) | Fix proposals for incidents sent to a human: Gemini (if `GEMINI_PROJECT` set) → Ollama → template | Gemini / Ollama |

---

## Pipelines

Three built-in pipelines are included. Add your own by implementing the same interface.

### 1. `pipelines/postgres_etl.py` — Live Postgres ETL

Reads from a source Postgres table, validates schema drift, transforms rows, and loads to a destination table. Supports quarantine of bad rows and DDL-level ADD COLUMN repair.

### 2. `pipelines/retail_etl.py` — Retail Transactions ETL

Ingests raw retail transactions, validates data quality, transforms and aggregates, and loads to a `clean_transactions` Postgres table. Used as the default demo pipeline in the UI.

### 3. `pipelines/csv_etl.py` — File-Based Sales ETL

Reads CSV files from `data/sales/`, infers schema from headers and data values, validates data quality (null checks, numeric coercion, range validation), computes derived fields (`total_price = quantity × unit_price`), and loads to `csv_dest_sales` via upsert. Bad rows (missing sale_id or region) are quarantined to `quarantine_csv_sales`. Demonstrates the framework wired to a file-based source instead of a database.

### Adding a new pipeline

Implement these functions (matching the existing pipeline interface):

| Function | Signature | Purpose |
|:---------|:----------|:--------|
| `extract` | `() → list[dict]` | Pull raw records from the source |
| `get_schema` | `() → dict[str, str]` | Return expected source schema `{col: type}` |
| `validate_schema` | `(actual) → (new_cols, type_mismatches, missing_cols)` | Compare actual vs expected |
| `transform` | `(rows) → list[...]` | Apply business logic |
| `load` | `(rows, run_id, extra_cols) → int` | Write to destination, return row count |
| `add_columns_to_dest` | `(extra_cols, actual_schema) → None` | Run DDL to add new columns |
| `get_dest_schema` | `() → dict[str, str]` | Return current destination schema |
| `quarantine` | `(bad_rows, run_id) → None` | Isolate bad rows to a quarantine table |

---

## Failure Classification

| Type | Auto-heal | Action |
|:-----|:----------|:-------|
| TRANSIENT | Yes (if `retry_safe=True`) | RETRY with exponential backoff |
| SCHEMA_DRIFT (sev ≤ 2, conf ≥ 0.90) | Yes | ADD_COLUMN |
| SCHEMA_DRIFT (sev ≥ 3 or sensitive column) | No | HUMAN_HANDOFF |
| BAD_DATA | No (advisory) | QUARANTINE (hook required) |
| PERMISSION | Never | ESCALATE |
| RESOURCE | Never | ESCALATE |
| CODE_DEFECT | Never | ESCALATE |
| UNKNOWN | Never | ESCALATE |

---

## Sensitive Column Blocklist

Certain column name patterns always route to human handoff regardless of confidence or severity. This prevents auto-heal from silently adding columns that carry PII or regulated data.

Built-in blocked patterns include: `ssn`, `social_security`, `credit_card`, `card_number`, `cvv`, `password`, `api_key`, `secret`, `salary`, `dob`, `date_of_birth`, `bank_account`, `routing_number`.

To add your own patterns:

```bash
export SH_SENSITIVE_COL_PATTERNS="employee_id,tax_id,passport"
```

Values are comma-separated regex strings matched case-insensitively against column names.

---

## Guardrails

- `normalize_decision()` (`sdk/selfheal/healer.py`) is a fail-closed gate: unknown failure types become UNKNOWN/ESCALATE, out-of-range confidence fails closed, `ALLOWED_FAILURE_TYPES` is enforced.
- `IDENTIFIER_RE` guards ADD_COLUMN column names against SQL injection.
- Retries require an explicit `retry_safe=True`.
- BAD_DATA and SCHEMA_DRIFT decisions from the keyword fallback are advisory (`safe=False`).
- Sensitive column blocklist (above) forces HUMAN_HANDOFF.

---

## Environment Variables

| Variable | Default | Description |
|:---------|:--------|:------------|
| `TYPESAFE_API_KEY` | — | TypeSafe JEV API key (primary classifier). Get from console.typesafe.ai. |
| `ANTHROPIC_API_KEY` | — | Anthropic Claude Haiku (second fallback classifier) |
| `PG_HOST` / `PG_PORT` / `PG_DB` / `PG_USER` / `PG_PASSWORD` | `localhost` / `5432` / `self_healing_db` / `postgres` / `postgres` | Postgres connection |
| `SELFHEAL_SERVER_URL` | `http://localhost:8000` | Where `@healed` reports failures |
| `GEMINI_PROJECT` | (empty = Gemini disabled) | Your GCP project ID for Vertex AI Gemini fix proposals (needs `pip install google-genai` and gcloud credentials) |
| `SH_OLLAMA_BASE_URL` | `http://localhost:11434/v1` | Ollama local LLM base URL |
| `SH_PROPOSER_OLLAMA_MODEL` | `qwen3-coder:30b` | Ollama model for fix proposals |
| `SH_HEALER_OLLAMA_MODEL` | `qwen3-coder:30b` | Ollama model for failure classification |
| `GEMINI_LOCATION` | `us-central1` | GCP region for Gemini |
| `SH_MIN_CONFIDENCE` | `0.65` | Minimum classifier confidence to auto-heal |
| `SH_MAX_SEVERITY` | `3` | Max severity (1–5) allowed for auto-heal |
| `SH_CONF_SCHEMA_FIX` | `0.98` (recovery engine) / `0.90` (live ETL) | Confidence threshold for ADD_COLUMN auto-heal |
| `SH_ADD_COLUMN_MAX_SEVERITY` | `2` | Max severity for ADD_COLUMN auto-heal |
| `SH_SENSITIVE_COL_PATTERNS` | (empty) | Extra sensitive column patterns (comma-separated regex) |
| `SH_CONF_RETRY` | `0.95` | Min confidence to auto-retry |
| `SH_CONF_QUARANTINE` | `0.90` | Min confidence to auto-quarantine |
| `SH_MAX_RETRY_ATTEMPTS` | `3` | Max retries before escalating |
| `SH_RETRY_BACKOFF_BASE` | `2.0` | Retry wait = base ^ attempt (seconds) |

---

## Requirements

Python 3.11+ and PostgreSQL. See `requirements.txt`. No Spark, no Databricks.
