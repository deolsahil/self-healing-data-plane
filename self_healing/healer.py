"""
AI-first pipeline healer — LLM reads your pipeline code and generates targeted fixes.

Unlike the keyword/rule-based recovery engine, this module:
  1. Reads the full source of the failing pipeline file
  2. Sends code + traceback + healing history to an LLM
  3. Gets back a structured fix: root cause, action, and optionally a patched file

Priority: Ollama (local, SH_OLLAMA_BASE_URL) → keyword fallback
Model   : qwen3-coder:30b  (override with SH_HEALER_MODEL env var)
"""
from __future__ import annotations

import json
import logging
import os
import re
from pathlib import Path

from openai import OpenAI

log = logging.getLogger(__name__)

OLLAMA_BASE_URL   = os.getenv("SH_OLLAMA_BASE_URL", "http://localhost:11434/v1")
OLLAMA_HEAL_MODEL = os.getenv("SH_HEALER_MODEL",    "qwen3-coder:30b")

_PG = dict(
    host     = os.getenv("PG_HOST",     "localhost"),
    port     = int(os.getenv("PG_PORT", "5432")),
    dbname   = os.getenv("PG_DB",       "self_healing_db"),
    user     = os.getenv("PG_USER",     "postgres"),
    password = os.getenv("PG_PASSWORD", "postgres"),
)


# ── Helpers ───────────────────────────────────────────────────────────────────

def _ollama_client() -> OpenAI:
    return OpenAI(base_url=OLLAMA_BASE_URL, api_key="ollama")


def _past_fixes(pipeline_name: str) -> str:
    """Last 5 healing events for this pipeline — fed to the LLM as few-shot context."""
    try:
        import psycopg2
        import psycopg2.extras
        with psycopg2.connect(**_PG) as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """SELECT failure_type, action_taken, final_status, created_at
                       FROM healing_log
                       WHERE pipeline_name = %s
                       ORDER BY created_at DESC LIMIT 5""",
                    (pipeline_name,),
                )
                rows = [dict(r) for r in cur.fetchall()]
        if not rows:
            return "No prior healing history for this pipeline."
        return "\n".join(
            f"  [{str(r['created_at'])[:16]}] {r['failure_type']} "
            f"→ {r['action_taken']} → {r['final_status']}"
            for r in rows
        )
    except Exception as exc:
        return f"History unavailable: {exc}"


def _extract_json(text: str) -> str:
    """Pull the JSON object out of the LLM response, stripping markdown fences."""
    text = text.strip()
    # Try ```json ... ``` or ``` ... ``` blocks first
    match = re.search(r"```(?:json)?\s*([\s\S]*?)```", text)
    if match:
        return match.group(1).strip()
    # Fall back to finding the outermost { ... }
    start = text.find("{")
    end   = text.rfind("}")
    if start != -1 and end != -1 and end > start:
        return text[start : end + 1]
    return text


# ── Main entry point ──────────────────────────────────────────────────────────

def heal_pipeline(
    filepath: str,
    error: Exception,
    tb_str: str,
    pipeline_name: str,
    data_sample: list | None = None,
) -> dict:
    """
    Send the failing pipeline code + traceback to NVIDIA LLM and get a structured fix.

    Returns a dict with these guaranteed keys:
        failure_type    : BAD_DATA | SCHEMA_DRIFT | TRANSIENT | PERMISSION | CODE_DEFECT | RESOURCE | UNKNOWN
        severity        : int 1–5
        root_cause      : str  — specific explanation (function, line, data that caused it)
        action          : QUARANTINE | RETRY | PATCH_AND_RETRY | ADD_COLUMN | ESCALATE | STOP_PIPELINE
        fix_description : str  — what the fix does
        fixed_code      : str | None  — complete corrected pipeline file, or null
        confidence      : float 0–1
        safe_to_auto_heal : bool
        llm_used        : bool
    """
    code    = Path(filepath).read_text()
    history = _past_fixes(pipeline_name)

    sample_block = ""
    if data_sample:
        sample_block = (
            f"\nDATA SAMPLE (first 5 failing rows):\n"
            f"{json.dumps(data_sample[:5], default=str, indent=2)}\n"
        )

    prompt = f"""You are a senior data engineer AI. A production ETL pipeline has failed.
Analyze the code and traceback carefully, then return a precise healing decision.

═══ PIPELINE FILE: {filepath} ═══
```python
{code}
```

═══ PYTHON TRACEBACK ═══
```
{tb_str}
```
{sample_block}
═══ HEALING HISTORY (past failures of this pipeline) ═══
{history}

══════════════════════════════════════════════

Rules for your analysis:
1. Find the EXACT function and line that caused the failure.
2. Determine the TRUE root cause — not just the error message, but WHY it happened.
3. Choose the MINIMAL safe recovery action:
   • BAD_DATA (nulls, negatives, outliers)     → action: QUARANTINE
     Fix: rewrite validate() to filter bad rows into quarantine instead of raising ValueError.
     Clean rows must still be processed. Return the complete fixed file.
   • SCHEMA_DRIFT (extra/missing columns)       → action: ADD_COLUMN or PATCH_AND_RETRY
     Fix: rewrite validate() to handle the extra/missing columns gracefully.
   • TRANSIENT (timeout, connection error)      → action: RETRY
     No code fix needed — the framework will retry automatically.
   • PERMISSION (403, IAM, forbidden)           → action: ESCALATE
     Human must fix IAM/credentials. Do NOT generate a code patch.
   • CODE_DEFECT (KeyError, TypeError, etc.)   → action: PATCH_AND_RETRY
     Fix the specific bug. Return the complete fixed file.
4. For QUARANTINE and PATCH_AND_RETRY, provide the COMPLETE corrected pipeline file.

Respond with ONLY a JSON object — absolutely no text outside the JSON:
{{
  "failure_type": "BAD_DATA|SCHEMA_DRIFT|TRANSIENT|PERMISSION|CODE_DEFECT|RESOURCE|UNKNOWN",
  "severity": <integer 1-5>,
  "root_cause": "<specific: which function raised, which check failed, what data triggered it>",
  "action": "QUARANTINE|RETRY|PATCH_AND_RETRY|ADD_COLUMN|ESCALATE|STOP_PIPELINE",
  "fix_description": "<one sentence: what the fixed code does differently>",
  "fixed_code": "<complete corrected Python file as a string, or null>",
  "confidence": <float 0.0-1.0>,
  "safe_to_auto_heal": <true or false>
}}"""

    try:
        client   = _ollama_client()
        response = client.chat.completions.create(
            model    = OLLAMA_HEAL_MODEL,
            messages = [
                {
                    "role":    "system",
                    "content": (
                        "You are a data pipeline repair AI. "
                        "You ONLY respond with a valid JSON object. "
                        "No prose, no markdown, no explanation outside the JSON."
                    ),
                },
                {"role": "user", "content": prompt},
            ],
            temperature = 0.05,
            max_tokens  = 4096,
        )
        raw    = response.choices[0].message.content or ""
        clean  = _extract_json(raw)
        result = json.loads(clean)
        result["llm_used"]    = True
        result["tokens_used"] = getattr(response.usage, "total_tokens", None)
        log.info(
            "HEALER[Ollama] failure=%s action=%s conf=%.2f safe=%s",
            result.get("failure_type"),
            result.get("action"),
            float(result.get("confidence") or 0),
            result.get("safe_to_auto_heal"),
        )
        return result

    except json.JSONDecodeError as exc:
        raw_preview = locals().get("raw", "")[:300]
        log.warning("HEALER: JSON parse failed — %s. Raw: %s", exc, raw_preview)
        return _keyword_fallback(error, f"JSON parse error: {exc}")

    except Exception as exc:
        log.warning("HEALER: Ollama call failed — %s", exc)
        return _keyword_fallback(error, str(exc))


# ── Keyword fallback ──────────────────────────────────────────────────────────
# Single source of truth lives in sdk/selfheal/healer.py — imported here, not duplicated.

def _keyword_fallback(error: Exception, reason: str = "") -> dict:
    """Deterministic fallback when the NVIDIA LLM call fails."""
    import sys
    from pathlib import Path
    sdk_path = Path(__file__).parent / "sdk"
    if str(sdk_path) not in sys.path:
        sys.path.insert(0, str(sdk_path))
    from selfheal.healer import _keyword_fallback as _sdk_fallback
    return _sdk_fallback(error)
