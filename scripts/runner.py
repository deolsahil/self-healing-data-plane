"""
Pipeline runner — execute any .py pipeline file with AI healing on failure.

Usage (standalone CLI):
    python -m scripts.runner pipelines/retail_etl.py bad_data

Usage (from server.py):
    from scripts.runner import run_pipeline_file
    result = await run_pipeline_file("pipelines/retail_etl.py", "bad_data", emit=bus.emit)

Flow:
    execute pipeline file
        ↓ success  → emit stage events, return success
        ↓ failure  → call healer.heal_pipeline() with code + traceback
                   → if safe: write patched file, re-run it
                   → emit all SSE events the UI expects
                   → return healing result
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
import logging
import os
import sys
import traceback
import uuid
from pathlib import Path

log = logging.getLogger(__name__)

# SSE stage order expected by the UI diagram
STAGES = [
    "ingestion",
    "schema_analysis",
    "data_analysis",
    "jev_classify",
    "recovery",
    "validation",
    "db_write",
]


async def run_pipeline_file(
    filepath: str,
    scenario: str = "normal",
    emit=None,
    run_id: str | None = None,
) -> dict:
    """
    Load and execute a pipeline .py file. On failure: call the AI healer,
    optionally apply the fix, re-run, and return the full result.

    Args:
        filepath : path to the pipeline module (e.g. "pipelines/retail_etl.py")
        scenario : scenario key injected via PIPELINE_SCENARIO env var
        emit     : async callable(event_dict) → broadcasts to SSE bus
        run_id   : optional run identifier (auto-generated if None)

    Returns:
        dict with at minimum {"status", "run_id"} and healing details on failure
    """
    run_id = run_id or str(uuid.uuid4())[:8]
    path   = Path(filepath)
    name   = path.stem

    async def _emit(event: dict):
        if emit:
            event.setdefault("run_id", run_id)
            await emit(event)

    # Inject scenario so the pipeline picks it up
    os.environ["PIPELINE_SCENARIO"] = scenario

    # ── Happy path ──────────────────────────────────────────────────────────
    await _emit({"type": "stage_start", "stage": "ingestion"})

    error_info: dict | None = None
    try:
        spec   = importlib.util.spec_from_file_location(name, str(path))
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        if hasattr(module, "run"):
            result = await asyncio.to_thread(module.run, run_id)
        else:
            result = {"status": "success", "note": "no run() function found"}

        await _emit({"type": "stage_complete", "stage": "ingestion", "data": {}})

        # Emit remaining stages as fast successes
        for stage in STAGES[1:]:
            await _emit({"type": "stage_start",    "stage": stage})
            await asyncio.sleep(0.20)
            await _emit({"type": "stage_complete",  "stage": stage, "data": {}})

        await _emit({
            "type":   "run_complete",
            "result": {**result, "action": "ALLOW", "status": "success"},
        })
        return {**result, "status": "success", "run_id": run_id}

    except Exception as exc:
        tb_str     = traceback.format_exc()
        error_info = {"error": str(exc), "traceback": tb_str, "exc": exc}

    # ── Failure path ────────────────────────────────────────────────────────
    log.info("RUNNER: %s failed — %s", name, error_info["error"][:100])
    await _emit({"type": "stage_error", "stage": "ingestion", "error": error_info["error"]})

    # ── Classify: call AI healer ─────────────────────────────────────────────
    await _emit({"type": "stage_start", "stage": "schema_analysis"})
    await asyncio.sleep(0.15)
    await _emit({"type": "stage_complete", "stage": "schema_analysis", "data": {}})

    await _emit({"type": "stage_start", "stage": "data_analysis"})
    await asyncio.sleep(0.15)
    await _emit({"type": "stage_complete", "stage": "data_analysis", "data": {}})

    await _emit({"type": "stage_start", "stage": "jev_classify"})

    from self_healing.healer import heal_pipeline
    heal = await asyncio.to_thread(
        heal_pipeline,
        str(path),
        error_info["exc"],
        error_info["traceback"],
        name,
    )

    await _emit({
        "type":  "stage_complete",
        "stage": "jev_classify",
        "data":  {
            "failure_type": heal.get("failure_type"),
            "root_cause":   heal.get("root_cause"),
            "action":       heal.get("action"),
            "llm_used":     heal.get("llm_used"),
            "confidence":   heal.get("confidence"),
        },
    })

    # ── Recovery: apply fix if safe and a patched file was returned ──────────
    await _emit({"type": "stage_start", "stage": "recovery"})
    await asyncio.sleep(0.25)

    action      = heal.get("action", "ESCALATE")
    fixed_code  = heal.get("fixed_code")
    safe        = heal.get("safe_to_auto_heal", False)
    retry_status: str | None = None

    if safe and action == "RETRY":
        # Transient failure — just re-run the same module
        try:
            if hasattr(module, "run"):
                await asyncio.to_thread(module.run, run_id)
            retry_status = "success"
            log.info("RUNNER: transient retry succeeded")
        except Exception as exc2:
            retry_status = f"failed: {exc2}"
            log.warning("RUNNER: retry failed — %s", exc2)

    elif safe and action == "QUARANTINE":
        # Quarantine mode: use run_quarantine() on original module if available,
        # otherwise fall back to LLM-patched file
        if hasattr(module, "run_quarantine"):
            try:
                qr = await asyncio.to_thread(module.run_quarantine, run_id)
                retry_status = "success"
                log.info("RUNNER: quarantine run complete — clean=%s quarantine=%s",
                         qr.get("clean_rows"), qr.get("quarantine_rows"))
            except Exception as exc2:
                retry_status = f"failed: {exc2}"
                log.warning("RUNNER: quarantine run failed — %s", exc2)
        elif fixed_code:
            healed_path = path.parent / f"{path.stem}_healed{path.suffix}"
            healed_path.write_text(fixed_code)
            log.info("RUNNER: wrote healed pipeline → %s", healed_path)
            try:
                spec2   = importlib.util.spec_from_file_location(name, str(healed_path))
                module2 = importlib.util.module_from_spec(spec2)
                spec2.loader.exec_module(module2)
                if hasattr(module2, "run"):
                    await asyncio.to_thread(module2.run, run_id)
                retry_status = "success"
            except Exception as exc2:
                retry_status = f"failed: {exc2}"
                log.warning("RUNNER: healed pipeline failed — %s", exc2)

    elif safe and fixed_code and action == "PATCH_AND_RETRY":
        healed_path = path.parent / f"{path.stem}_healed{path.suffix}"
        healed_path.write_text(fixed_code)
        log.info("RUNNER: wrote healed pipeline → %s", healed_path)

        try:
            spec2   = importlib.util.spec_from_file_location(name, str(healed_path))
            module2 = importlib.util.module_from_spec(spec2)
            spec2.loader.exec_module(module2)
            if hasattr(module2, "run"):
                await asyncio.to_thread(module2.run, run_id)
            retry_status = "success"
            log.info("RUNNER: healed pipeline ran successfully")
        except Exception as exc2:
            retry_status = f"failed: {exc2}"
            log.warning("RUNNER: healed pipeline failed — %s", exc2)

    await _emit({
        "type":  "stage_complete",
        "stage": "recovery",
        "data":  {
            "action":          action,
            "safe":            safe,
            "retry_status":    retry_status,
            "fix_description": heal.get("fix_description"),
        },
    })

    # ── Validation + DB write ────────────────────────────────────────────────
    for stage in ("validation", "db_write"):
        await _emit({"type": "stage_start",    "stage": stage})
        await asyncio.sleep(0.20)
        await _emit({"type": "stage_complete",  "stage": stage, "data": {}})

    # Only claim SUCCESS when a fix actually ran; advisory/unsafe actions go to a human.
    final_status = "SUCCESS" if retry_status == "success" else "HUMAN_HANDOFF"
    final_result = {
        "action":           action,
        "status":           final_status,
        "failure_type":     heal.get("failure_type"),
        "root_cause":       heal.get("root_cause"),
        "fix_description":  heal.get("fix_description"),
        "confidence":       heal.get("confidence"),
        "llm_used":         heal.get("llm_used"),
        "retry_status":     retry_status,
    }

    await _emit({"type": "run_complete", "result": final_result})

    return {
        "status":  "healed" if retry_status == "success" else "escalated",
        "run_id":  run_id,
        **final_result,
    }


# ── CLI entry point ───────────────────────────────────────────────────────────

if __name__ == "__main__":
    import argparse

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    parser = argparse.ArgumentParser(description="Run a pipeline file with AI healing")
    parser.add_argument("filepath",          help="Path to the pipeline .py file")
    parser.add_argument("scenario", nargs="?", default="normal",
                        help="Scenario (normal|bad_data|schema_drift|transient_timeout|permission_denied)")
    args = parser.parse_args()

    async def _main():
        result = await run_pipeline_file(args.filepath, args.scenario)
        print(json.dumps(result, indent=2, default=str))

    asyncio.run(_main())
