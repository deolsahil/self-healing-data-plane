"""
Standalone AI healer — no server, no DB required.

Backend priority:
  1. TypeSafe.ai JEV  (TYPESAFE_API_KEY)   → real JEV model, calibrated probabilities
  2. Anthropic Claude (ANTHROPIC_API_KEY)  → Haiku 4.5, fast + cheap
  3. Ollama           (local)              → qwen3-coder:30b → mistral → llama3.1:8b
  4. Keyword fallback                      → deterministic, zero-latency

Auto-heal thresholds (read dynamically from env on every call):
  SH_MIN_CONFIDENCE (default 0.65): minimum confidence to auto-heal
  SH_MAX_SEVERITY   (default 3):    max severity (1-5) to auto-heal
"""
from __future__ import annotations

import json
import logging
import os
import re

log = logging.getLogger(__name__)

OLLAMA_BASE_URL      = os.getenv("SH_OLLAMA_BASE_URL", "http://localhost:11434/v1")
OLLAMA_HEAL_MODEL    = os.getenv("SH_HEALER_OLLAMA_MODEL", "qwen3-coder:30b")
ANTHROPIC_HEAL_MODEL = os.getenv("SH_ANTHROPIC_HEALER_MODEL", "claude-haiku-4-5-20251001")

ALLOWED_ACTIONS       = frozenset({"RETRY", "QUARANTINE", "ADD_COLUMN", "ESCALATE", "STOP_PIPELINE"})
AUTO_ACTIONS          = frozenset({"RETRY", "QUARANTINE", "ADD_COLUMN"})

ALLOWED_FAILURE_TYPES = frozenset({
    "TRANSIENT", "BAD_DATA", "SCHEMA_DRIFT",
    "PERMISSION", "RESOURCE", "CODE_DEFECT", "UNKNOWN",
})

_ALWAYS_ESCALATE = frozenset({"PERMISSION", "RESOURCE", "CODE_DEFECT", "UNKNOWN"})

_EXPECTED_AUTO_ACTION: dict[str, str] = {
    "TRANSIENT":    "RETRY",
    "BAD_DATA":     "QUARANTINE",
    "SCHEMA_DRIFT": "ADD_COLUMN",
}

IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

_ADDITIVE_SCHEMA_PATTERNS  = frozenset({"unexpected columns", "extra columns", "new columns", "unexpected column"})
_DESTRUCTIVE_SCHEMA_PATTERNS = frozenset({
    "type changed", "type change", "incompatible type", "missing column",
    "required column", "renamed column", "dropped column", "column removed",
})


# ── Env helpers ───────────────────────────────────────────────────────────────

def _env_float(name: str, default: float, lo: float = 0.0, hi: float = 1.0) -> float:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        val = float(raw)
        if not (lo <= val <= hi):
            log.warning("%s=%r out of range [%s, %s]; using default %s", name, raw, lo, hi, default)
            return default
        return val
    except ValueError:
        log.warning("Invalid %s=%r; using default %s", name, raw, default)
        return default


def _env_int(name: str, default: int, lo: int = 1, hi: int = 5) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        val = int(raw)
        if not (lo <= val <= hi):
            log.warning("%s=%r out of range [%s, %s]; using default %s", name, raw, lo, hi, default)
            return default
        return val
    except ValueError:
        log.warning("Invalid %s=%r; using default %s", name, raw, default)
        return default


# ── Helpers ───────────────────────────────────────────────────────────────────

def _snip(text: str, n: int = 160) -> str:
    t = str(text)
    return t if len(t) <= n else t[:n].rsplit(" ", 1)[0] + "…"


def _extract_extra_cols(error: Exception) -> list[str]:
    msg = str(error)
    match = re.search(r"[{\[]([^}\]]+)[}\]]", msg)
    if match:
        return [c.strip().strip("'\"") for c in match.group(1).split(",") if c.strip().strip("'\"")]
    return []


def _valid_column_names(cols: list) -> tuple[bool, str]:
    for col in cols:
        col_str = str(col)
        if any(c in col_str for c in (".", "[", "]", "->", " ", ";")):
            return False, f"nested or unsafe column name: {col_str!r}"
        if not IDENTIFIER_RE.match(col_str):
            return False, f"unsafe identifier: {col_str!r}"
    return True, ""


def _extract_json(text: str) -> str:
    text = text.strip()
    match = re.search(r"```(?:json)?\s*([\s\S]*?)```", text)
    if match:
        return match.group(1).strip()
    start, end = text.find("{"), text.rfind("}")
    if start != -1 and end != -1 and end > start:
        return text[start : end + 1]
    return text


def _normalize_safe(value) -> bool:
    """Normalize safe_to_auto_heal to bool — fail closed on ambiguous input."""
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        v = value.strip().lower()
        if v in ("yes", "true", "1"):
            return True
        if v in ("no", "false", "0"):
            return False
    return False  # fail closed


# ── Decision normalizer ───────────────────────────────────────────────────────

def normalize_decision(raw: dict, *, tb_str: str = "") -> dict:
    """
    Strict, fail-closed decision normalizer.
    Every backend result passes through this before returning from classify().

    Guarantees:
    - failure_type is in ALLOWED_FAILURE_TYPES (unknown → UNKNOWN then ESCALATE)
    - action is in ALLOWED_ACTIONS (PATCH_AND_RETRY and others → ESCALATE)
    - safe_to_auto_heal is always bool; "false"/"no" strings → False
    - confidence is float in [0.0, 1.0]; out-of-range → fail_closed (not clamped)
    - severity is int in [1, 5]
    - PERMISSION/RESOURCE/CODE_DEFECT/UNKNOWN always ESCALATE
    - ESCALATE always sets safe_to_auto_heal=False
    - ADD_COLUMN: extra_cols must be list[str], all valid SQL identifiers
    - extra_cols as single string → wrapped in list automatically
    - thresholds applied from env vars read dynamically each call
    """
    def _fail_closed(reason: str) -> dict:
        raw["action"]            = "ESCALATE"
        raw["safe_to_auto_heal"] = False
        raw.setdefault("extra_cols", [])
        log.debug("normalize_decision: fail-closed — %s", reason)
        return raw

    # Normalize string fields
    ft     = str(raw.get("failure_type") or "UNKNOWN").strip().upper()
    action = str(raw.get("action")       or "ESCALATE").strip().upper()

    # Unknown failure type → UNKNOWN/ESCALATE
    if ft not in ALLOWED_FAILURE_TYPES:
        raw["failure_type"] = "UNKNOWN"
        return _fail_closed(f"unknown failure_type: {ft!r}")
    raw["failure_type"] = ft

    # Reject unknown/dangerous actions
    if action not in ALLOWED_ACTIONS:
        return _fail_closed(f"unsupported action: {action!r}")
    raw["action"] = action

    # Confidence: out-of-range = invalid model output, NOT maximum confidence
    try:
        confidence = float(raw.get("confidence") or 0)
        if not (0.0 <= confidence <= 1.0):
            return _fail_closed(f"out-of-range confidence: {confidence!r}")
    except (TypeError, ValueError):
        return _fail_closed(f"non-numeric confidence: {raw.get('confidence')!r}")
    raw["confidence"] = confidence

    try:
        severity = int(raw.get("severity") or 5)
        severity = max(1, min(5, severity))
    except (TypeError, ValueError):
        severity = 5
    raw["severity"] = severity

    # Normalize safe_to_auto_heal — "false" string must not pass as truthy
    raw["safe_to_auto_heal"] = _normalize_safe(raw.get("safe_to_auto_heal"))

    # Hard overrides — always escalate, LLM cannot change this
    if ft in _ALWAYS_ESCALATE:
        return _fail_closed(f"{ft} always requires human review")

    # Compatibility matrix
    if action in AUTO_ACTIONS:
        expected = _EXPECTED_AUTO_ACTION.get(ft)
        if expected and action != expected:
            return _fail_closed(f"incompatible: {ft} → {action} (expected {expected})")

    # ESCALATE always means not safe
    if action == "ESCALATE":
        raw["safe_to_auto_heal"] = False

    # ADD_COLUMN strict validation
    if action == "ADD_COLUMN":
        extra_cols = raw.get("extra_cols")

        # Single string → wrap in list (common LLM mistake)
        if isinstance(extra_cols, str):
            extra_cols = [extra_cols]
            raw["extra_cols"] = extra_cols
        elif extra_cols is not None and not isinstance(extra_cols, list):
            return _fail_closed(f"extra_cols must be list[str], got {type(extra_cols).__name__!r}")

        if extra_cols and not all(isinstance(c, str) for c in extra_cols):
            return _fail_closed("extra_cols contains non-string elements")

        if not extra_cols and tb_str:
            extra_cols = _extract_extra_cols(Exception(tb_str))
            raw["extra_cols"] = extra_cols

        if not extra_cols:
            return _fail_closed("ADD_COLUMN with no columns identified")

        ok, reason = _valid_column_names(extra_cols)
        if not ok:
            return _fail_closed(f"ADD_COLUMN rejected: {reason}")

        tb_lower = (tb_str or "").lower()
        for pat in _DESTRUCTIVE_SCHEMA_PATTERNS:
            if pat in tb_lower:
                return _fail_closed(f"ADD_COLUMN rejected: destructive change detected ({pat!r})")

    # Apply threshold gates (read env dynamically — no import-time caching)
    min_conf = _env_float("SH_MIN_CONFIDENCE", 0.65, 0.0, 1.0)
    max_sev  = _env_int("SH_MAX_SEVERITY",   3,    1,   5)

    if confidence < min_conf or severity > max_sev:
        raw["safe_to_auto_heal"] = False

    raw.setdefault("extra_cols", [])
    return raw


# ── LLM prompt ────────────────────────────────────────────────────────────────

def _llm_prompt(source_code: str, tb_str: str) -> str:
    return f"""A production ETL pipeline failed. Analyze and return a healing decision.

PIPELINE CODE:
```python
{source_code[:3000]}
```

TRACEBACK:
```
{tb_str[:1500]}
```

Rules:
- PERMISSION / CODE_DEFECT / RESOURCE / UNKNOWN → safe_to_auto_heal = false always
- TRANSIENT → RETRY (only if retry_count < 3)
- BAD_DATA → QUARANTINE (bad rows isolated, never deleted)
- SCHEMA_DRIFT (additive new column only) → ADD_COLUMN
- Confidence must be 0.0-1.0 exactly. Out-of-range values are rejected.

Respond ONLY with valid JSON:
{{
  "failure_type":      "BAD_DATA|SCHEMA_DRIFT|TRANSIENT|PERMISSION|RESOURCE|CODE_DEFECT|UNKNOWN",
  "severity":          <1-5>,
  "root_cause":        "<specific explanation>",
  "action":            "QUARANTINE|RETRY|ADD_COLUMN|ESCALATE|STOP_PIPELINE",
  "fix_description":   "<one sentence>",
  "confidence":        <0.0-1.0>,
  "safe_to_auto_heal": <true|false>,
  "extra_cols":        ["col1", "col2"],
  "backend":           "<model name>"
}}"""


# ── Backend: TypeSafe JEV ─────────────────────────────────────────────────────

def _call_typesafe(source_code: str, tb_str: str) -> dict | None:
    key = os.getenv("TYPESAFE_API_KEY", "").strip()
    if not key:
        return None
    try:
        from typesafe_sdk import TypeSafe, Choice, Noul, Score
        client = TypeSafe(api_key=key)
        error_summary = tb_str[-800:] if len(tb_str) > 800 else tb_str
        state = (
            f"Pipeline failure:\n"
            f"  error: {error_summary}\n"
            f"  code_snippet: {source_code[:400] if source_code else 'not available'}"
        )
        resp = client.infer(
            state=state,
            questions={
                "failure_type": Choice(
                    instructions="Classify the pipeline failure type.",
                    criteria={
                        "TRANSIENT":    "Network timeout, connection reset, rate limit.",
                        "SCHEMA_DRIFT": "New columns added to source — additive only.",
                        "BAD_DATA":     "Null values, outliers, corrupt records.",
                        "PERMISSION":   "403 Forbidden, IAM access denied, credential expiry.",
                        "RESOURCE":     "OOM, disk full, CPU/memory limit hit.",
                        "CODE_DEFECT":  "Unexpected Python exception from pipeline code.",
                        "UNKNOWN":      None,
                    },
                ),
                "action": Choice(
                    instructions="Best automated recovery action.",
                    criteria={
                        "RETRY":         "Retry with backoff — for TRANSIENT.",
                        "QUARANTINE":    "Isolate bad rows — for BAD_DATA.",
                        "ADD_COLUMN":    "Register new additive column — for SCHEMA_DRIFT.",
                        "ESCALATE":      "Alert on-call — for PERMISSION, CODE_DEFECT, RESOURCE, UNKNOWN.",
                        "STOP_PIPELINE": "Halt — active data corruption risk.",
                    },
                ),
                "safe_to_auto_heal": Noul(
                    instructions=(
                        "YES only for RETRY (idempotent pipelines), QUARANTINE, or additive ADD_COLUMN. "
                        "NO for PERMISSION, CODE_DEFECT, RESOURCE, UNKNOWN, destructive schema."
                    ),
                ),
                "severity": Score(
                    instructions="Business severity of this failure.",
                    criteria=[
                        "Negligible — silent recovery.",
                        "Low — minor delay, SLA not at risk.",
                        "Medium — partial degradation.",
                        "High — major outage, SLA breach likely.",
                        "Critical — data corruption or permanent loss.",
                    ],
                ),
            },
        )
        ft   = resp.choices["failure_type"]
        act  = resp.choices["action"]
        safe = resp.nouls["safe_to_auto_heal"]
        sev  = resp.scores["severity"]
        severity   = max(1, min(5, round(sev.score) + 1))
        confidence = ft.confidence * 0.7 + act.confidence * 0.3
        return {
            "failure_type":      ft.choice,
            "severity":          severity,
            "root_cause":        f"{ft.choice} ({ft.confidence:.2f}) → {act.choice}, severity={severity}",
            "action":            act.choice,
            "fix_description":   f"JEV: {act.choice}",
            "confidence":        round(confidence, 3),
            "safe_to_auto_heal": safe.noul >= 0.40,
            "llm_used":          True,
            "backend":           "typesafe-jev",
            "tokens_used":       None,
        }
    except Exception as exc:
        log.warning("HEALER: TypeSafe JEV call failed — %s", exc)
        return None


# ── Backend: Anthropic Claude ─────────────────────────────────────────────────

def _call_anthropic_heal(source_code: str, tb_str: str) -> dict | None:
    key = os.getenv("ANTHROPIC_API_KEY", "").strip()
    if not key:
        return None
    try:
        import anthropic as _anthropic
        client = _anthropic.Anthropic(api_key=key)
        resp   = client.messages.create(
            model=ANTHROPIC_HEAL_MODEL,
            max_tokens=1024,
            system="You are a data pipeline repair AI. Respond ONLY with valid JSON.",
            messages=[{"role": "user", "content": _llm_prompt(source_code, tb_str)}],
        )
        raw    = resp.content[0].text or ""
        result = json.loads(_extract_json(raw))
        result["llm_used"]    = True
        result["backend"]     = f"anthropic/{ANTHROPIC_HEAL_MODEL}"
        result["tokens_used"] = resp.usage.input_tokens + resp.usage.output_tokens
        log.info("HEALER[Anthropic] %s → %s (tokens=%s)",
                 result.get("failure_type"), result.get("action"), result["tokens_used"])
        return result
    except Exception as exc:
        log.warning("HEALER: Anthropic call failed — %s", exc)
        return None


# ── Backend: Ollama (local) ───────────────────────────────────────────────────

def _call_ollama_heal(source_code: str, tb_str: str) -> dict | None:
    try:
        from openai import OpenAI
        client = OpenAI(base_url=OLLAMA_BASE_URL, api_key="ollama")
        resp = client.chat.completions.create(
            model=OLLAMA_HEAL_MODEL,
            messages=[
                {"role": "system", "content": "You are a data pipeline repair AI. Respond ONLY with valid JSON."},
                {"role": "user",   "content": _llm_prompt(source_code, tb_str)},
            ],
            temperature=0.05,
            max_tokens=1024,
        )
        raw    = resp.choices[0].message.content or ""
        result = json.loads(_extract_json(raw))
        result["llm_used"]    = True
        result["backend"]     = f"ollama/{OLLAMA_HEAL_MODEL}"
        result["tokens_used"] = getattr(resp.usage, "total_tokens", None)
        return result
    except Exception as exc:
        log.warning("HEALER: Ollama failed — %s", exc)
        return None


# ── Backend: keyword fallback ─────────────────────────────────────────────────

def _keyword_fallback(error: Exception) -> dict:
    """
    Deterministic keyword fallback — zero-latency, no API key.

    Priority order (most-specific first to prevent keyword collisions):
      1. Permission / credentials / 403  (checked before "connection", "network")
      2. Resource exhaustion             (checked before "cluster", "memory")
      3. Destructive schema change       (checked before "missing", "invalid")
      4. Code defects by exception class (checked before "null pointer")
      5. Transient / network             (only category that auto-heals)
      6. Additive schema drift           (advisory: safe=False without LLM)
      7. Bad data                        (advisory: safe=False without LLM)
      8. Unknown → ESCALATE

    Safety: Only TRANSIENT auto-heals from keyword fallback.
    BAD_DATA and SCHEMA_DRIFT are advisory — require LLM confirmation to execute.
    """
    msg      = str(error).lower()
    exc_type = type(error).__name__
    extra_cols: list[str] = []

    def _r(ft, sev, action, fix, conf, safe):
        return {
            "failure_type": ft, "severity": sev, "root_cause": _snip(str(error)),
            "action": action, "fix_description": fix,
            "confidence": conf, "safe_to_auto_heal": safe,
            "llm_used": False, "backend": "keyword-fallback",
            "tokens_used": None, "extra_cols": extra_cols,
        }

    # 1. Permission / credentials (before transient — "connection forbidden 403" must hit here)
    if (isinstance(error, PermissionError)
            or any(k in msg for k in ("permission", "403", "forbidden", "iam",
                                      "credentials", "expir", "access denied",
                                      "unauthorized", "auth failed"))):
        return _r("PERMISSION", 4, "ESCALATE", "Update credentials or IAM policy.", 0.88, False)

    # 2. Resource exhaustion (before transient — "cluster out of memory" must hit here)
    if (isinstance(error, MemoryError)
            or any(k in msg for k in ("out of memory", "oom", "disk full", "no space",
                                      "resource exhausted", "evict", "memory limit",
                                      "out-of-memory", "quota exceeded"))):
        return _r("RESOURCE", 4, "ESCALATE", "Scale compute or reduce batch size.", 0.85, False)

    # 3. Destructive schema change (before bad data — "missing column" must hit here)
    if any(pat in msg for pat in _DESTRUCTIVE_SCHEMA_PATTERNS):
        return _r("SCHEMA_DRIFT", 3, "ESCALATE", "Destructive schema change requires human review.", 0.85, False)

    # 4. Code defects by exception class (before bad data — "null pointer exception" → CODE_DEFECT)
    if (exc_type in ("AttributeError", "TypeError", "KeyError", "NameError", "IndexError",
                     "AssertionError", "NotImplementedError", "ImportError")
            or any(k in msg for k in ("attributeerror", "typeerror", "keyerror", "nameerror",
                                      "indexerror", "syntaxerror", "notimplementederror"))):
        return _r("CODE_DEFECT", 4, "ESCALATE", "Bug in pipeline code — developer fix required.", 0.85, False)

    # 5. Transient / network (only category that auto-heals from keyword fallback)
    if (isinstance(error, (ConnectionError, TimeoutError))
            or any(k in msg for k in ("timeout", "connection reset", "connection refused",
                                      "connection error", "network unreachable", "rate limit",
                                      "too many requests", "service unavailable", "502", "503", "504",
                                      "temporary failure"))):
        return _r("TRANSIENT", 2, "RETRY", "Automatic retry after backoff.", 0.80, True)

    # 6. Additive schema drift — advisory only (safe=False requires LLM to approve DDL)
    if any(pat in msg for pat in _ADDITIVE_SCHEMA_PATTERNS) or ("schema" in msg and "drift" in msg):
        extra_cols = _extract_extra_cols(error)
        return _r("SCHEMA_DRIFT", 2, "ADD_COLUMN",
                  "New column detected — requires LLM confirmation before auto-adding.", 0.65, False)

    # 7. Bad data — advisory only (safe=False requires LLM to approve quarantine)
    if any(k in msg for k in ("null value", "nan", "corrupt", "bad record",
                               "data quality", "outlier", "validation failed",
                               "invalid value", "negative amount")):
        return _r("BAD_DATA", 2, "QUARANTINE",
                  "Suspected bad data — requires LLM confirmation before quarantining.", 0.65, False)

    # 8. Unknown
    return _r("CODE_DEFECT", 4, "ESCALATE", "Unclassified error — escalated for human review.", 0.60, False)


# ── Public API ────────────────────────────────────────────────────────────────

def classify(error: Exception, tb_str: str, source_code: str = "") -> dict:
    """
    Classify a pipeline failure and return a normalized, safe healing decision.

    Backend priority: TypeSafe JEV → Anthropic → Ollama (local) → keyword fallback.
    Every result passes through normalize_decision() — a strict, fail-closed gate.
    """
    result = (
        _call_typesafe(source_code, tb_str)
        or _call_anthropic_heal(source_code, tb_str)
        or _call_ollama_heal(source_code, tb_str)
        or _keyword_fallback(error)
    )
    normalize_decision(result, tb_str=tb_str)
    return result
