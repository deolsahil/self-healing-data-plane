"""
Runbook ingestion — seeds FailureMemory with documented failure patterns from RUNBOOK.md.

Each entry becomes a "synthetic prior" that JEV reads as history when classifying new
failures, giving it domain knowledge of how each scenario should be handled without
needing to re-learn from scratch on every fresh deployment.

Usage:
    python -m scripts.ingest_runbook         # seed once
    from scripts.ingest_runbook import seed_memory   # import and call from server.py
"""

from datetime import datetime

# Structured runbook knowledge — mirrors RUNBOOK.md failure scenarios
RUNBOOK_ENTRIES = [
    # (failure_type, drift_type, action_taken, outcome, notes)
    ("SCHEMA_DRIFT", "ADD_COLUMN",    "ADD_COLUMN",     "healed",
     "Low-severity column add (sev≤3, conf≥0.65) — framework auto-adds to dest, no human required"),

    ("SCHEMA_DRIFT", "ADD_COLUMN",    "ESCALATE",       "escalated",
     "High-severity or low-confidence column add — routed to human approval, too risky to auto-heal"),

    ("SCHEMA_DRIFT", "DROP_COLUMN",   "ESCALATE",       "escalated",
     "Column dropped from source — always escalates; human decides whether to drop from dest"),

    ("SCHEMA_DRIFT", "TYPE_CHANGE",   "ESCALATE",       "escalated",
     "Column type changed in source — always escalates; type changes risk data corruption"),

    ("BAD_DATA",     "NULL_VIOLATION","QUARANTINE",     "healed",
     "NULL customer_id — rows quarantined automatically, clean rows continue to destination"),

    ("BAD_DATA",     "NEGATIVE_AMOUNT","QUARANTINE",    "healed",
     "Negative/zero amounts — rows quarantined automatically, valid rows loaded normally"),

    ("BAD_DATA",     "MIXED_CORRUPT", "QUARANTINE",     "healed",
     "Mixed NULL + negative data — all bad rows quarantined, clean rows loaded, no human needed"),

    ("TRANSIENT",    "TIMEOUT",       "RETRY",          "healed",
     "Network timeout (retry_count<3) — auto-retry with backoff, pipeline recovers without human"),

    ("TRANSIENT",    "CONNECTION",    "RETRY",          "healed",
     "Connection refused / cluster down — auto-retry, pipeline self-heals when cluster recovers"),

    ("TRANSIENT",    "MAX_RETRIES",   "ESCALATE",       "escalated",
     "Max retries exhausted (count≥3) — forced escalation, human must investigate infra"),

    ("PERMISSION",   "IAM_DENIED",    "ESCALATE",       "escalated",
     "403 Forbidden / IAM access denied — always escalates, human must grant role or rotate SA key"),

    ("PERMISSION",   "SA_EXPIRY",     "ESCALATE",       "escalated",
     "SA account expiry — credential rotation required, Gemini generates gcloud IAM command"),

    ("RESOURCE",     "OOM",           "ESCALATE",       "escalated",
     "Out of memory / pod evicted — scale compute or reduce batch size, human intervention needed"),

    ("CODE_DEFECT",  "EXCEPTION",     "ESCALATE",       "escalated",
     "Unexpected Python exception — developer fix required, Gemini generates code patch proposal"),

    ("SCHEMA_DRIFT", "TABLE_DROPPED", "ESCALATE",       "escalated",
     "Source table dropped — pipeline paused, watcher alerts human, restore from backup required"),
]


def seed_memory(memory, pipeline_name: str = "retail_transactions_etl",
                target_table: str = "etl_source_transactions", force: bool = False) -> int:
    """
    Write runbook entries into FailureMemory as synthetic priors.
    Skips if already seeded (checks for runbook-seed run_id) unless force=True.
    Returns number of entries written.
    """
    # Check if already seeded
    if not force:
        try:
            prior = memory.get_prior(pipeline_name, target_table, limit=50)
            if any(r.get("run_id", "").startswith("runbook-") for r in prior):
                return 0  # already seeded
        except Exception:
            pass

    ts_base = datetime.utcnow()
    written = 0
    for i, (failure_type, drift_type, action, outcome, notes) in enumerate(RUNBOOK_ENTRIES):
        try:
            memory.write(
                pipeline_name=pipeline_name,
                target_table=target_table,
                failure_type=failure_type,
                drift_type=drift_type,
                action_taken=action,
                outcome=outcome,
                details={"source": "runbook", "notes": notes},
                run_id=f"runbook-{i:02d}",
            )
            written += 1
        except Exception as e:
            print(f"  [runbook] skipped entry {i} ({failure_type}): {e}")

    return written


if __name__ == "__main__":
    from self_healing import FailureMemory
    mem = FailureMemory()
    n = seed_memory(mem, force=True)
    print(f"Runbook ingested: {n} entries written to FailureMemory")

    # Show what JEV will now see as history
    prior = mem.get_prior("retail_transactions_etl", "etl_source_transactions", limit=20)
    print(f"\nJEV history context ({len(prior)} entries):")
    for r in prior:
        print(f"  [{r.get('event_ts','')[:16]}] type={r['failure_type']:<15} "
              f"action={r['action_taken']:<15} outcome={r['outcome']}")
