"""
JEV classifier — TypeSafe.ai Jev model (real System One Model).

Design: JEV decides. Code executes. Validation confirms.

Backend priority:
  1. TypeSafe.ai Jev  (TYPESAFE_API_KEY)  → real JEV model, 70-500ms, calibrated probabilities
  2. Anthropic Claude (ANTHROPIC_API_KEY) → claude-haiku, structured JSON, ~200ms
  3. Ollama           (local)             → qwen3-coder:30b on :11434, ~500ms
  4. Keyword fallback                     → zero-latency, deterministic

JEV questions (all typed, all parallel):
  failure_type       → Choice  (7 options, probabilities per label)
  recommended_action → Choice  (6 options, probabilities per label)
  safe_to_auto_heal  → Noul   (YES/NO probability, 0-1)
  severity           → Score  (0-4 rubric → mapped to 1-5)
"""
import asyncio
import hashlib
import logging
import os
import re
from functools import lru_cache
from typing import Optional

from .models import FailureContext, JEVResult

log = logging.getLogger(__name__)

MAX_RETRIES_BEFORE_ESCALATE = int(os.getenv("SH_MAX_RETRIES", "3"))

# Read at import for backward compat; _apply_guardrails re-reads dynamically
_DEFAULT_MIN_CONFIDENCE = 0.65
_DEFAULT_MAX_SEVERITY   = 3

# Only simple SQL identifiers are safe to add as columns
IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# These failure types always require human — no AI override
_ALWAYS_ESCALATE = frozenset({"PERMISSION", "CODE_DEFECT", "RESOURCE", "UNKNOWN"})
OLLAMA_BASE_URL  = os.getenv("SH_OLLAMA_BASE_URL", "http://localhost:11434/v1")
OLLAMA_JEV_MODEL = os.getenv("SH_OLLAMA_MODEL",    "qwen3-coder:30b")

# ── JEV question definitions ───────────────────────────────────────────────────
def _questions():
    from typesafe_sdk import Choice, Noul, Score
    return {
        "failure_type": Choice(
            instructions=(
                "Classify the pipeline failure type. "
                "TRANSIENT if temporary/retryable (timeout, connection, rate limit). "
                "SCHEMA_DRIFT if new/changed columns in source data. "
                "BAD_DATA if data quality issues (nulls, outliers, corrupt records). "
                "PERMISSION if auth/IAM/403. "
                "RESOURCE if OOM/disk/CPU exhaustion. "
                "CODE_DEFECT if a Python exception from pipeline logic. "
                "UNKNOWN if unclear."
            ),
            criteria={
                "TRANSIENT":    "Network timeout, connection reset, rate limit, or any retryable infra blip.",
                "SCHEMA_DRIFT": "New columns added to source, or column type changed — schema evolution.",
                "BAD_DATA":     "Null values, statistical outliers, corrupt records, or type mismatches in the data.",
                "PERMISSION":   "403 Forbidden, IAM access denied, or missing credentials.",
                "RESOURCE":     "Out of memory (OOM), pod evicted, disk full, or sustained CPU/memory limit hit.",
                "CODE_DEFECT":  "Unexpected Python exception from pipeline code (KeyError, TypeError, AttributeError, etc.).",
                "UNKNOWN":      None,
            },
        ),
        "recommended_action": Choice(
            instructions=(
                "Choose the best automated recovery action for this self-healing pipeline. "
                "TRANSIENT → RETRY. "
                "SCHEMA_DRIFT (new columns) → ADD_COLUMN. "
                "BAD_DATA (outliers, nulls, corrupted rows) → QUARANTINE (system isolates bad rows automatically, clean data continues). "
                "PERMISSION or CODE_DEFECT → ESCALATE (needs human). "
                "RESOURCE → ESCALATE. "
                "Only STOP_PIPELINE for active data corruption."
            ),
            criteria={
                "RETRY":          "Retry with exponential backoff — for transient/temporary infrastructure failures.",
                "QUARANTINE":     "Automatically isolate bad rows to a quarantine table; clean rows continue processing. Use for BAD_DATA.",
                "ADD_COLUMN":     "Register new column in schema registry and continue. Use for SCHEMA_DRIFT (new columns only).",
                "SKIP_PARTITION": "Skip the affected data partition; continue with remaining partitions.",
                "ESCALATE":       "Alert on-call engineer — human decision required. For PERMISSION, CODE_DEFECT, RESOURCE.",
                "STOP_PIPELINE":  "Halt pipeline immediately — risk of data corruption or loss.",
            },
        ),
        "safe_to_auto_heal": Noul(
            instructions=(
                "An automated system will execute the recommended action without human involvement. "
                "Say YES when: "
                "TRANSIENT → RETRY is safe (retry has no side effects). "
                "SCHEMA_DRIFT → ADD_COLUMN is safe (adding a column is non-destructive). "
                "BAD_DATA → QUARANTINE is safe (bad rows are moved to a quarantine table, NOT deleted; clean rows still process; fully reversible). "
                "Say NO when: PERMISSION failure (requires IAM fix), CODE_DEFECT (requires developer fix), "
                "data corruption risk, or retry_count exceeds limit."
            ),
        ),
        "severity": Score(
            instructions="Rate the business severity of this pipeline failure.",
            criteria=[
                "Negligible — no downstream impact, pipeline can silently recover.",   # 0 → 1
                "Low — minor delay, SLA is not at risk, no data loss.",                # 1 → 2
                "Medium — partial degradation, some downstream jobs delayed.",         # 2 → 3
                "High — major outage, SLA breach likely without intervention.",        # 3 → 4
                "Critical — data corruption or permanent loss is occurring.",          # 4 → 5
            ],
        ),
    }


def _state(ctx: FailureContext, history: str) -> str:
    parts = [
        f"Pipeline failure report for automated triage:",
        f"  pipeline    : {ctx.pipeline_name}",
        f"  task        : {ctx.task_name or 'unknown'}",
        f"  table       : {ctx.table_name or 'unknown'}",
        f"  error_type  : {ctx.error_type or 'unknown'}",
        f"  error       : {ctx.error_message[:500]}",
        f"  retry_count : {ctx.retry_count} (max allowed: 3 before forced escalation)",
        f"  history     : {history}",
    ]
    return "\n".join(parts)


def _response_to_jev(response) -> JEVResult:
    ft   = response.choices["failure_type"]
    act  = response.choices["recommended_action"]
    safe = response.nouls["safe_to_auto_heal"]
    sev  = response.scores["severity"]

    severity   = max(1, min(5, round(sev.score) + 1))   # 0-indexed rubric → 1-5
    # Use failure_type confidence as primary signal; action confidence secondary
    confidence = (ft.confidence * 0.7 + act.confidence * 0.3)
    # Noul=0.35 means 35% chance safe — we use 0.40 as threshold (TypeSafe is calibrated cautiously)
    is_safe    = "YES" if safe.noul >= 0.40 else "NO"

    # Try to extract token usage from TypeSafe response
    tokens_used = None
    try:
        usage = getattr(resp, "usage", None) or getattr(resp, "_usage", None)
        if usage:
            tokens_used = (
                getattr(usage, "total_tokens", None)
                or getattr(usage, "input_tokens", 0) + getattr(usage, "output_tokens", 0)
                or None
            )
    except Exception:
        pass

    return JEVResult(
        failure_type=ft.choice,
        recommended_action=act.choice,
        safe_to_auto_heal=is_safe,
        severity=severity,
        confidence=confidence,
        reasoning=(
            f"{ft.choice} ({ft.confidence:.2f}) → {act.choice} ({act.confidence:.2f}), "
            f"safe={is_safe} (p={safe.noul:.2f}), severity={severity}"
        ),
        llm_used=True,
        backend="typesafe",
        tokens_used=tokens_used,
        dimension_scores={
            "failure_type_probs": ft.probabilities,
            "action_probs": act.probabilities,
            "safe_noul": safe.noul,
            "severity_score": sev.score,
            "severity_probs": sev.probabilities,
        },
    )


# ── backend 1: TypeSafe.ai real Jev ───────────────────────────────────────────
def _call_typesafe(state_str: str) -> Optional[JEVResult]:
    key = os.getenv("TYPESAFE_API_KEY", "").strip()
    if not key:
        return None
    try:
        import typesafe_sdk
        with typesafe_sdk.TypeSafeClient(api_key=key) as client:
            resp = client.system_one(state=state_str, questions=_questions())
        result = _response_to_jev(resp)
        log.info("JEV[TypeSafe]: type=%s action=%s conf=%.2f safe=%s",
                 result.failure_type, result.recommended_action,
                 result.confidence, result.safe_to_auto_heal)
        return result
    except Exception as e:
        log.warning("TypeSafe JEV call failed: %s", e)
        return None


async def _acall_typesafe(state_str: str) -> Optional[JEVResult]:
    key = os.getenv("TYPESAFE_API_KEY", "").strip()
    if not key:
        return None
    try:
        import typesafe_sdk
        async with typesafe_sdk.AsyncTypeSafeClient(api_key=key) as client:
            resp = await client.system_one(state=state_str, questions=_questions())
        result = _response_to_jev(resp)
        log.info("JEV[TypeSafe async]: type=%s action=%s conf=%.2f safe=%s",
                 result.failure_type, result.recommended_action,
                 result.confidence, result.safe_to_auto_heal)
        return result
    except Exception as e:
        log.warning("TypeSafe async JEV call failed: %s", e)
        return None


# ── backend 2: Anthropic Claude ───────────────────────────────────────────────
ANTHROPIC_MODEL = os.getenv("SH_ANTHROPIC_MODEL", "claude-haiku-4-5-20251001")

_ANTHROPIC_PROMPT = """\
Classify this data pipeline failure for automated self-healing.

{state}

Respond ONLY with valid JSON in exactly this format (probabilities in each group must sum to 1.0):
{{
  "failure_type": "<TRANSIENT|SCHEMA_DRIFT|BAD_DATA|PERMISSION|RESOURCE|CODE_DEFECT|UNKNOWN>",
  "failure_type_probs": {{"TRANSIENT":0,"SCHEMA_DRIFT":0,"BAD_DATA":0,"PERMISSION":0,"RESOURCE":0,"CODE_DEFECT":0,"UNKNOWN":0}},
  "recommended_action": "<RETRY|QUARANTINE|ADD_COLUMN|SKIP_PARTITION|ESCALATE|STOP_PIPELINE>",
  "action_probs": {{"RETRY":0,"QUARANTINE":0,"ADD_COLUMN":0,"SKIP_PARTITION":0,"ESCALATE":0,"STOP_PIPELINE":0}},
  "safe_to_auto_heal": "<YES|NO>",
  "safe_noul": 0.0,
  "severity": 3,
  "reasoning": "<brief explanation>"
}}"""


def _call_anthropic(state_str: str) -> Optional[JEVResult]:
    key = os.getenv("ANTHROPIC_API_KEY", "").strip()
    if not key:
        return None
    try:
        import json
        import re
        import anthropic as _anthropic
        client = _anthropic.Anthropic(api_key=key)
        resp = client.messages.create(
            model=ANTHROPIC_MODEL,
            max_tokens=512,
            system="You are a data pipeline failure classifier. Return only valid JSON, no explanation.",
            messages=[{"role": "user", "content": _ANTHROPIC_PROMPT.format(state=state_str)}],
        )
        raw  = resp.content[0].text.strip()
        m    = re.search(r'\{[\s\S]+\}', raw)
        data = json.loads(m.group(0) if m else raw)

        tokens_used = resp.usage.input_tokens + resp.usage.output_tokens
        ft        = data["failure_type"]
        act       = data["recommended_action"]
        safe_noul = float(data.get("safe_noul", 0.5))
        sev       = int(data.get("severity", 3))
        ft_probs  = data.get("failure_type_probs", {})
        act_probs = data.get("action_probs", {})
        ft_conf   = float(ft_probs.get(ft, 0.70))
        act_conf  = float(act_probs.get(act, 0.70))
        confidence = ft_conf * 0.7 + act_conf * 0.3

        result = JEVResult(
            failure_type=ft,
            recommended_action=act,
            safe_to_auto_heal="YES" if safe_noul >= 0.40 else "NO",
            severity=sev,
            confidence=confidence,
            reasoning=data.get("reasoning", ""),
            llm_used=True,
            backend="anthropic",
            tokens_used=tokens_used,
            dimension_scores={
                "failure_type_probs": ft_probs,
                "action_probs":       act_probs,
                "safe_noul":          safe_noul,
                "severity_score":     max(0, sev - 1),
            },
        )
        log.info("JEV[Anthropic]: type=%s action=%s conf=%.2f tokens=%d",
                 ft, act, confidence, tokens_used)
        return result
    except Exception as e:
        log.warning("Anthropic JEV call failed: %s", e)
        return None


async def _acall_anthropic(state_str: str) -> Optional[JEVResult]:
    return await asyncio.get_event_loop().run_in_executor(None, _call_anthropic, state_str)


# ── backend 3: Ollama (local fallback) ────────────────────────────────────────

def _call_ollama(state_str: str) -> Optional[JEVResult]:
    try:
        import json
        import re
        from openai import OpenAI
        client = OpenAI(base_url=OLLAMA_BASE_URL, api_key="ollama")
        resp = client.chat.completions.create(
            model=OLLAMA_JEV_MODEL,
            messages=[
                {"role": "system", "content": "You are a data pipeline failure classifier. Return only valid JSON, no explanation."},
                {"role": "user",   "content": _ANTHROPIC_PROMPT.format(state=state_str)},
            ],
            temperature=0.05,
            max_tokens=512,
        )
        raw  = resp.choices[0].message.content or ""
        m    = re.search(r'\{[\s\S]+\}', raw)
        data = json.loads(m.group(0) if m else raw)

        ft        = data["failure_type"]
        act       = data["recommended_action"]
        safe_noul = float(data.get("safe_noul", 0.5))
        sev       = int(data.get("severity", 3))
        ft_probs  = data.get("failure_type_probs", {})
        act_probs = data.get("action_probs", {})
        ft_conf   = float(ft_probs.get(ft, 0.70))
        act_conf  = float(act_probs.get(act, 0.70))
        confidence = ft_conf * 0.7 + act_conf * 0.3

        result = JEVResult(
            failure_type=ft,
            recommended_action=act,
            safe_to_auto_heal="YES" if safe_noul >= 0.40 else "NO",
            severity=sev,
            confidence=confidence,
            reasoning=data.get("reasoning", ""),
            llm_used=True,
            backend="ollama",
            tokens_used=getattr(resp.usage, "total_tokens", None),
            dimension_scores={
                "failure_type_probs": ft_probs,
                "action_probs":       act_probs,
                "safe_noul":          safe_noul,
                "severity_score":     max(0, sev - 1),
            },
        )
        log.info("JEV[Ollama]: type=%s action=%s conf=%.2f",
                 ft, act, confidence)
        return result
    except Exception as e:
        log.warning("Ollama JEV call failed: %s", e)
        return None


async def _acall_ollama(state_str: str) -> Optional[JEVResult]:
    return await asyncio.get_event_loop().run_in_executor(None, _call_ollama, state_str)


# ── backend 3: deterministic keyword fallback ─────────────────────────────────
_PERM   = {"permission", "denied", "unauthorized", "403", "forbidden", "iam", "credentials"}
_SCHEMA = {"schema", "column", "field", "drift", "type mismatch", "unexpected column"}
_DATA   = {"null", "nan", "outlier", "corrupt", "invalid value", "bad record", "data quality"}
_TRANS  = {"timeout", "connection", "network", "502", "503", "quota exceeded", "rate limit", "retry"}
_RES    = {"oom", "memory", "disk", "out of memory", "resource", "cpu", "evicted"}
_CODE   = {"attributeerror", "typeerror", "keyerror", "nameerror", "indexerror", "syntaxerror",
           "assertion", "runtimeerror", "notimplementederror"}


def _fallback(ctx: FailureContext) -> JEVResult:
    if ctx.retry_count >= MAX_RETRIES_BEFORE_ESCALATE:
        return JEVResult("UNKNOWN", "ESCALATE", "NO", 4, 0.95,
                         f"Max retries ({ctx.retry_count}) reached", llm_used=False)
    etype = (ctx.error_type or "").upper()
    if etype == "PERMISSION":
        return JEVResult("PERMISSION", "ESCALATE", "NO", 3, 0.92, "Permission/IAM error", llm_used=False)
    if etype == "CODE_DEFECT":
        return JEVResult("CODE_DEFECT", "ESCALATE", "NO", 4, 0.92, "Code exception", llm_used=False)
    if etype == "SCHEMA_DRIFT":
        return JEVResult("SCHEMA_DRIFT", "ADD_COLUMN", "YES", 2, 0.98, "Schema change", llm_used=False)
    if etype in ("BAD_DATA", "DATA_ANOMALY"):
        return JEVResult("BAD_DATA", "QUARANTINE", "YES", 2, 0.91, "Bad records detected", llm_used=False)
    if etype == "RESOURCE":
        return JEVResult("RESOURCE", "ESCALATE", "NO", 3, 0.88, "Resource exhaustion", llm_used=False)
    if etype == "TRANSIENT":
        return JEVResult("TRANSIENT", "RETRY", "YES", 2, 0.96, "Transient, safe to retry", llm_used=False)

    text = (ctx.error_message + " " + (ctx.error_type or "")).lower()
    if any(k in text for k in _PERM):
        return JEVResult("PERMISSION", "ESCALATE", "NO", 3, 0.88, "Permission keyword matched", llm_used=False)
    if any(k in text for k in _CODE):
        return JEVResult("CODE_DEFECT", "ESCALATE", "NO", 4, 0.88, "Code exception keyword matched", llm_used=False)
    if any(k in text for k in _SCHEMA):
        return JEVResult("SCHEMA_DRIFT", "ADD_COLUMN", "YES", 2, 0.90, "Schema keyword matched", llm_used=False)
    if any(k in text for k in _DATA):
        return JEVResult("BAD_DATA", "QUARANTINE", "YES", 2, 0.87, "Bad data keyword matched", llm_used=False)
    if any(k in text for k in _RES):
        return JEVResult("RESOURCE", "ESCALATE", "NO", 3, 0.85, "Resource keyword matched", llm_used=False)
    if any(k in text for k in _TRANS):
        return JEVResult("TRANSIENT", "RETRY", "YES", 2, 0.93, "Transient keyword matched", llm_used=False)
    return JEVResult("UNKNOWN", "ESCALATE", "NO", 3, 0.60, "Cannot classify — escalating", llm_used=False)


# ── guardrails ─────────────────────────────────────────────────────────────────
def _apply_guardrails(jev: JEVResult, ctx: FailureContext) -> JEVResult:
    # Read thresholds dynamically so env changes take effect without restart
    try:
        min_conf = float(os.getenv("SH_MIN_CONFIDENCE") or _DEFAULT_MIN_CONFIDENCE)
        min_conf = max(0.0, min(1.0, min_conf))
    except (ValueError, TypeError):
        min_conf = _DEFAULT_MIN_CONFIDENCE

    try:
        max_sev = int(os.getenv("SH_MAX_SEVERITY") or _DEFAULT_MAX_SEVERITY)
        max_sev = max(1, min(5, max_sev))
    except (ValueError, TypeError):
        max_sev = _DEFAULT_MAX_SEVERITY

    if ctx.retry_count >= MAX_RETRIES_BEFORE_ESCALATE:
        jev.recommended_action = "ESCALATE"
        jev.safe_to_auto_heal  = "NO"
        jev.reasoning = f"Override: max retries ({ctx.retry_count}) reached"
        return jev

    # Apply confidence threshold to ALL backends, not just LLM
    if jev.confidence < min_conf:
        jev.safe_to_auto_heal  = "NO"
        jev.recommended_action = "ESCALATE"
        jev.reasoning = f"Override: confidence {jev.confidence:.2f} below threshold {min_conf}"
        return jev

    # Apply severity threshold
    if jev.severity > max_sev:
        jev.safe_to_auto_heal  = "NO"
        jev.recommended_action = "ESCALATE"
        jev.reasoning = f"Override: severity {jev.severity} exceeds max auto-heal threshold {max_sev}"
        return jev

    # PERMISSION, CODE_DEFECT, RESOURCE, UNKNOWN always require human — LLM cannot override
    if jev.failure_type in _ALWAYS_ESCALATE and jev.safe_to_auto_heal == "YES":
        jev.safe_to_auto_heal  = "NO"
        jev.recommended_action = "ESCALATE"
        jev.reasoning = f"Override: {jev.failure_type} always requires human"

    if jev.severity >= 5:
        jev.safe_to_auto_heal  = "NO"
        jev.recommended_action = "STOP_PIPELINE"

    # ADD_COLUMN: validate column names to prevent SQL injection
    if jev.recommended_action == "ADD_COLUMN":
        extra_cols = getattr(jev, "extra_cols", None) or []
        for col in extra_cols:
            if not IDENTIFIER_RE.match(str(col)):
                jev.safe_to_auto_heal  = "NO"
                jev.recommended_action = "ESCALATE"
                jev.reasoning = f"Override: ADD_COLUMN rejected — unsafe identifier {col!r}"
                break

    return jev


# ── in-process cache ───────────────────────────────────────────────────────────
_cache: dict[str, JEVResult] = {}


def _sig(ctx: FailureContext) -> str:
    key = f"{ctx.pipeline_name}|{ctx.error_type}|{ctx.error_message[:120]}"
    return hashlib.md5(key.encode()).hexdigest()


def _get_history(ctx: FailureContext, memory) -> str:
    try:
        prior = memory.get_prior(ctx.pipeline_name, ctx.table_name or "", limit=5)
        if not prior:
            return "No prior failures recorded."
        return "\n".join(
            f"  [{r.get('event_ts','')[:16]}] type={r.get('failure_type','?')} "
            f"action={r.get('action_taken','?')} outcome={r.get('outcome','?')}"
            for r in prior
        )
    except Exception:
        return "History unavailable."


# ── public API ─────────────────────────────────────────────────────────────────
def classify_failure(
    ctx: FailureContext,
    memory=None,
    use_cache: bool = True,
    **_,
) -> JEVResult:
    """
    Synchronous JEV classification.
    Backend priority: TypeSafe.ai Jev → Anthropic → Ollama → keyword fallback.
    """
    sig = _sig(ctx)
    if use_cache and sig in _cache:
        log.debug("JEV cache hit: %s", sig[:8])
        return _cache[sig]

    history = _get_history(ctx, memory) if memory else "No history."
    state = _state(ctx, history)

    jev = _call_typesafe(state) or _call_anthropic(state) or _call_ollama(state) or _fallback(ctx)
    jev = _apply_guardrails(jev, ctx)

    if use_cache:
        _cache[sig] = jev
    return jev


async def aclassify_failure(
    ctx: FailureContext,
    memory=None,
    use_cache: bool = True,
    **_,
) -> JEVResult:
    """
    Async JEV — fire while pipeline loads data, await when ready.

        jev_task = asyncio.create_task(aclassify_failure(ctx, memory))
        df = await load_data_from_bigquery()   # concurrent
        jev = await jev_task                   # likely already done
    """
    sig = _sig(ctx)
    if use_cache and sig in _cache:
        return _cache[sig]

    history = _get_history(ctx, memory) if memory else "No history."
    state = _state(ctx, history)

    jev = await _acall_typesafe(state) or await _acall_anthropic(state) or await _acall_ollama(state) or _fallback(ctx)
    jev = _apply_guardrails(jev, ctx)

    if use_cache:
        _cache[sig] = jev
    return jev
