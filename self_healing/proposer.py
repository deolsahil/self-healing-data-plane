"""
Gemini-powered fix proposer — only invoked for severity >= HIGH_SEVERITY_THRESHOLD.

Flow:
  JEV classifies → severity >= threshold → proposer generates fix proposal
  → lands in approval queue → user reviews / gives feedback → approve → apply

Proposal types:
  sql    — ALTER TABLE, index, constraint changes
  code   — Python patch to the pipeline file
  config — Update pipeline config (blocked columns, thresholds, etc.)
"""
from __future__ import annotations

import json
import logging
import os
import re
import textwrap
from pathlib import Path

log = logging.getLogger(__name__)

GEMINI_PROJECT  = os.getenv("GEMINI_PROJECT",  "")  # your GCP project id (Vertex AI); unset = Gemini disabled
GEMINI_LOCATION = os.getenv("GEMINI_LOCATION", "us-central1")
GEMINI_MODEL    = os.getenv("GEMINI_MODEL",    "gemini-2.5-flash")

# Severity at or above this value triggers proposal generation + human review.
# Below this threshold, JEV auto-heals silently.
HIGH_SEVERITY_THRESHOLD = int(os.getenv("SH_HIGH_SEVERITY_THRESHOLD", "4"))


def should_escalate(severity: int) -> bool:
    return severity >= HIGH_SEVERITY_THRESHOLD


def _gemini_client():
    if not GEMINI_PROJECT:
        return None
    try:
        import google.genai as genai
        return genai.Client(
            vertexai=True,
            project=GEMINI_PROJECT,
            location=GEMINI_LOCATION,
        )
    except Exception as e:
        log.warning("Gemini client init failed: %s", e)
        return None


_SYSTEM = """\
You are a senior data engineering AI that diagnoses pipeline failures and proposes specific,
production-safe fixes. You always respond with valid JSON only — no markdown, no explanation outside the JSON.
Be concise and precise. Propose the minimal fix that resolves the issue safely."""

_PROPOSAL_PROMPT = """\
A data pipeline has failed and needs a fix proposal.

PIPELINE: {pipeline_name}
FAILURE TYPE: {failure_type}
SEVERITY: {severity}/5
ERROR: {error_message}
JEV REASONING: {reasoning}
RECOMMENDED ACTION: {action}

{source_context}
{schema_context}
PREVIOUS FEEDBACK (if any): {feedback}

Propose a specific fix. Respond ONLY with this JSON:
{{
  "fix_type": "<sql | code | config>",
  "fix_title": "<one-line summary of the fix>",
  "fix_content": "<the actual fix: SQL statement, code diff/patch, or config change>",
  "reasoning": "<why this fix resolves the root cause>",
  "risk_level": "<low | medium | high>",
  "reversible": <true | false>
}}

Fix type guidance:
- sql: ALTER TABLE, CREATE INDEX, DROP/ADD column — for schema changes. Use this for SCHEMA_DRIFT + ADD_COLUMN.
- code: Python patch for the pipeline file — for logic errors or data quality rules
- config: Update pipeline config/constants — for policy changes (blocked columns, thresholds)

Rules:
- SCHEMA_DRIFT + ADD_COLUMN → ALWAYS use sql. Generate real ALTER TABLE DDL, never a config comment.
- If uncertain between code and config, prefer config. Never prefer config over sql for schema changes."""


def generate_proposal(
    pipeline_name: str,
    failure_type: str,
    severity: int,
    error_message: str,
    reasoning: str,
    action: str,
    pipeline_file: str | None = None,
    feedback: str = "",
    previous_proposal: dict | None = None,
    schema_context: str = "",
) -> dict:
    """
    Generate a fix proposal using Gemini 2.5 Flash.
    Falls back to a structured template if Gemini is unavailable.
    """
    source_context = ""
    if pipeline_file:
        try:
            code = Path(pipeline_file).read_text()[:3000]  # cap at 3k chars
            source_context = f"PIPELINE CODE (excerpt):\n```python\n{code}\n```"
        except Exception:
            pass

    feedback_str = feedback or (
        f"Previous proposal was rejected. Try a different approach." if previous_proposal else "None"
    )

    prompt = _PROPOSAL_PROMPT.format(
        pipeline_name=pipeline_name,
        failure_type=failure_type,
        severity=severity,
        error_message=error_message[:400],
        reasoning=reasoning[:300],
        action=action,
        source_context=source_context,
        schema_context=schema_context,
        feedback=feedback_str,
    )

    history = [*((previous_proposal or {}).get("history", [])),
               {"feedback": feedback, "proposal": previous_proposal}] if previous_proposal else []

    # ── Backend 1: Gemini (Vertex AI) ────────────────────────────────────────
    import concurrent.futures as _cf
    _GEMINI_TIMEOUT = 30
    client = _gemini_client()
    if client:
        try:
            with _cf.ThreadPoolExecutor(max_workers=1) as _ex:
                _fut = _ex.submit(client.models.generate_content, model=GEMINI_MODEL, contents=prompt)
                resp = _fut.result(timeout=_GEMINI_TIMEOUT)
            raw  = resp.text.strip()
            m    = re.search(r'\{[\s\S]+\}', raw)
            data = json.loads(m.group(0) if m else raw)
            tokens_in  = getattr(resp.usage_metadata, "prompt_token_count", None)
            tokens_out = getattr(resp.usage_metadata, "candidates_token_count", None)
            return {
                **data,
                "llm": "gemini-2.5-flash",
                "tokens_in": tokens_in,
                "tokens_out": tokens_out,
                "total_tokens": (tokens_in or 0) + (tokens_out or 0),
                "history": history,
            }
        except _cf.TimeoutError:
            log.warning("Gemini proposal timed out after %ds — trying NVIDIA fallback", _GEMINI_TIMEOUT)
        except Exception as e:
            log.warning("Gemini proposal failed: %s — trying NVIDIA fallback", e)

    # ── Backend 2: Ollama (local fallback when Gemini is unavailable) ───────────
    _ollama_base = os.getenv("SH_OLLAMA_BASE_URL", "http://localhost:11434/v1")
    _ollama_model = os.getenv("SH_PROPOSER_OLLAMA_MODEL", "qwen3-coder:30b")
    try:
        from openai import OpenAI as _OpenAI
        oc = _OpenAI(base_url=_ollama_base, api_key="ollama")
        resp_o = oc.chat.completions.create(
            model=_ollama_model,
            messages=[
                {"role": "system", "content": _SYSTEM},
                {"role": "user",   "content": prompt},
            ],
            max_tokens=512,
            temperature=0.2,
        )
        raw  = resp_o.choices[0].message.content.strip()
        m    = re.search(r'\{[\s\S]+\}', raw)
        data = json.loads(m.group(0) if m else raw)
        usage_o    = resp_o.usage
        tokens_in  = getattr(usage_o, "prompt_tokens", None)
        tokens_out = getattr(usage_o, "completion_tokens", None)
        return {
            **data,
            "llm": f"ollama/{_ollama_model}",
            "tokens_in": tokens_in,
            "tokens_out": tokens_out,
            "total_tokens": (tokens_in or 0) + (tokens_out or 0),
            "history": history,
        }
    except Exception as e:
        log.warning("Ollama proposal failed: %s — using template", e)

    # ── Backend 3: Template (deterministic fallback) ──────────────────────────
    return _template_proposal(failure_type, action, error_message, pipeline_name, previous_proposal, feedback)


def _template_proposal(failure_type, action, error_message, pipeline_name, previous_proposal, feedback):
    templates = {
        ("SCHEMA_DRIFT", "ADD_COLUMN"): {
            "fix_type":    "sql",
            "fix_title":   "Add missing column to destination table",
            "fix_content": "-- Extract column name from error, then:\nALTER TABLE <destination_table> ADD COLUMN <new_column> TEXT DEFAULT NULL;",
            "reasoning":   "Source schema has a new column not present in destination. Adding it with NULL default is non-destructive.",
            "risk_level":  "low",
            "reversible":  True,
        },
        ("BAD_DATA", "QUARANTINE"): {
            "fix_type":    "config",
            "fix_title":   "Tighten validation rule for bad records",
            "fix_content": f"# In {pipeline_name}, update validation to flag records earlier:\n# Add to BLOCKED_DEST_COLUMNS or raise threshold in validate()",
            "reasoning":   "Bad records repeatedly failing validation. Tightening the rule prevents them reaching the pipeline.",
            "risk_level":  "low",
            "reversible":  True,
        },
        ("TRANSIENT", "RETRY"): {
            "fix_type":    "config",
            "fix_title":   "Increase retry backoff for transient failures",
            "fix_content": "# In .env:\nSH_RETRY_BACKOFF_BASE=3.0\nSH_MAX_RETRY_ATTEMPTS=5",
            "reasoning":   "Transient failures suggest infrastructure instability. Longer backoff reduces retry storms.",
            "risk_level":  "low",
            "reversible":  True,
        },
    }
    key = (failure_type, action)
    base = templates.get(key, {
        "fix_type":    "code",
        "fix_title":   f"Fix for {failure_type} in {pipeline_name}",
        "fix_content": f"# Review pipeline code for: {error_message[:200]}",
        "reasoning":   "Manual review required — no automated template for this failure type.",
        "risk_level":  "medium",
        "reversible":  False,
    })
    result = {
        **base,
        "llm": "template",
        "tokens_in": 0,
        "tokens_out": 0,
        "total_tokens": 0,
        "history": [],
        "_backend_error": True,  # signals UI that all LLM backends were unavailable
    }
    if feedback:
        result["fix_content"] = (
            f"# Feedback received: {feedback}\n"
            f"# (LLM unavailable — apply this change manually)\n\n"
            + result.get("fix_content", "")
        )
    return result


def apply_proposal(proposal: dict, pipeline_file: str | None = None) -> dict:
    """
    Apply an approved proposal. Returns {"ok": True} or {"ok": False, "error": "..."}.
    Makes a backup before any file write.
    """
    fix_type    = proposal.get("fix_type", "")
    fix_content = proposal.get("fix_content", "")

    if fix_type == "sql":
        try:
            from server import pg_exec
            pg_exec(fix_content)
            log.info("PROPOSER: applied SQL fix")
            return {"ok": True, "applied": "sql"}
        except Exception as e:
            log.error("PROPOSER: SQL apply failed: %s", e)
            return {"ok": False, "error": str(e)}

    elif fix_type == "code" and pipeline_file:
        try:
            path   = Path(pipeline_file)
            backup = path.with_suffix(".py.bak")
            backup.write_text(path.read_text())
            path.write_text(fix_content)
            log.info("PROPOSER: applied code fix to %s (backup: %s)", path, backup)
            return {"ok": True, "applied": "code", "backup": str(backup)}
        except Exception as e:
            log.error("PROPOSER: code apply failed: %s", e)
            return {"ok": False, "error": str(e)}

    elif fix_type == "config":
        # Config changes are informational — shown to user, applied manually or via targeted edits
        log.info("PROPOSER: config proposal acknowledged (manual apply)")
        return {"ok": True, "applied": "config_noted"}

    return {"ok": True, "applied": "acknowledged"}
