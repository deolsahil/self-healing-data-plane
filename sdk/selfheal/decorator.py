"""
@healed decorator — wraps any pipeline function with AI self-healing.
Sync and async functions both supported.
"""
from __future__ import annotations

import asyncio
import functools
import inspect
import logging
import math
import random
import time
import traceback
from typing import Callable

log = logging.getLogger(__name__)


def healed(
    pipeline: str | None = None,
    server_url: str | None = None,
    on_escalate: Callable | None = None,
    max_retries: int = 1,
    silent: bool = False,
    suppress_escalated_exception: bool = False,
    retry_safe: bool = False,
    retry_backoff_base: float = 1.0,
    retry_jitter: float = 0.25,
    send_source_code: bool = True,
    source_redactor: Callable[[str], str] | None = None,
):
    """
    Decorator that wraps any pipeline function with AI self-healing.

    What @healed can heal without any additional code:
        TRANSIENT + retry_safe=True → automatic retry with backoff
        All other failure types     → classify + diagnose + ESCALATE with full context

    The on_escalate callback receives the complete decision dict including failure_type,
    action recommendation, root_cause, confidence, and severity — so you can route
    QUARANTINE / ADD_COLUMN cases to your own infrastructure adapters.

    Args:
        pipeline                     : Name used in logs and the dashboard.
        server_url                   : SelfHeal dashboard URL. None disables reporting.
        on_escalate                  : Sync callback(result) on escalation.
                                       Must be sync when wrapping a sync function.
        max_retries                  : Retry attempts for TRANSIENT failures (default 1).
                                       0 = diagnose only, never retry.
        silent                       : Suppress INFO heal logs.
        suppress_escalated_exception : Swallow exception after on_escalate fires (default False).
        retry_safe                   : Set True only when the pipeline is idempotent and safe
                                       to re-run. Default False — retries are skipped to
                                       prevent double-writes.
        retry_backoff_base           : Base seconds for exponential backoff (default 1.0).
                                       Applied before every retry including the first.
        retry_jitter                 : Random jitter added per retry (default 0.25 seconds).
        send_source_code             : Send pipeline source to LLM for better diagnosis
                                       (default True). Set False if code contains secrets.
        source_redactor              : Optional fn(source: str) → str to strip secrets
                                       before sending.

    Generators and awaitables returned by the pipeline are not supported.
    """
    def decorator(fn: Callable) -> Callable:
        # Reject bool before int check (bool is a subclass of int)
        if isinstance(max_retries, bool):
            raise TypeError(f"healed: max_retries must be int, not bool ({max_retries!r})")
        if not isinstance(max_retries, int) or max_retries < 0:
            raise ValueError(f"healed: max_retries must be a non-negative int, got {max_retries!r}")

        # Validate backoff params at decoration time
        for pname, pval in (("retry_backoff_base", retry_backoff_base), ("retry_jitter", retry_jitter)):
            if isinstance(pval, bool) or not isinstance(pval, (int, float)):
                raise TypeError(f"healed: {pname} must be a number, got {type(pval).__name__!r}")
            if not math.isfinite(pval) or pval < 0:
                raise ValueError(f"healed: {pname} must be finite and >= 0, got {pval!r}")

        # Reject async on_escalate for sync functions — caught here, not at call time
        is_async = inspect.iscoroutinefunction(fn)
        if not is_async and on_escalate is not None and inspect.iscoroutinefunction(on_escalate):
            raise TypeError(
                f"healed: on_escalate is async but {fn.__qualname__!r} is sync — "
                "use a sync callback or decorate an async function"
            )

        name = pipeline or f"{fn.__module__}.{fn.__qualname__}"

        if is_async:
            @functools.wraps(fn)
            async def async_wrapper(*args, **kwargs):
                try:
                    return await fn(*args, **kwargs)
                except Exception as exc:
                    return await _heal_async(
                        fn, args, kwargs, exc, name, server_url,
                        on_escalate, max_retries, silent,
                        suppress_escalated_exception,
                        retry_safe, retry_backoff_base, retry_jitter,
                        send_source_code, source_redactor,
                    )
            return async_wrapper
        else:
            @functools.wraps(fn)
            def sync_wrapper(*args, **kwargs):
                try:
                    return fn(*args, **kwargs)
                except Exception as exc:
                    return _heal_sync(
                        fn, args, kwargs, exc, name, server_url,
                        on_escalate, max_retries, silent,
                        suppress_escalated_exception,
                        retry_safe, retry_backoff_base, retry_jitter,
                        send_source_code, source_redactor,
                    )
            return sync_wrapper

    return decorator


# ── Sync heal path ─────────────────────────────────────────────────────────────

def _heal_sync(fn, args, kwargs, exc, name, server_url, on_escalate, max_retries, silent,
               suppress_escalated_exception, retry_safe, retry_backoff_base, retry_jitter,
               send_source_code, source_redactor):
    tb_str   = traceback.format_exc()
    source   = _read_source(fn, send_source_code, source_redactor)
    from selfheal.healer import classify
    decision = classify(exc, tb_str, source)
    _log_decision(name, decision, silent)

    result, final_exc = _try_recover_sync(
        fn, args, kwargs, exc, decision, name, max_retries, silent,
        retry_safe, retry_backoff_base, retry_jitter, source, classify,
    )
    _report(name, final_exc, result.get("_final_decision", decision), result, server_url)

    if result.get("retry_status") == "success":
        return result.get("return_value")

    if on_escalate:
        try:
            on_escalate(result)
        except Exception as cb_exc:
            log.warning("SELFHEAL[%s]: escalation callback raised — %s", name, cb_exc)
    if suppress_escalated_exception:
        return result
    raise final_exc


def _try_recover_sync(fn, args, kwargs, orig_exc, decision, name, max_retries, silent,
                      retry_safe, retry_backoff_base, retry_jitter, source, classify_fn):
    action = decision.get("action", "ESCALATE")
    safe   = decision.get("safe_to_auto_heal", False)
    result = {**decision, "retry_status": None, "return_value": None, "_final_decision": decision}
    final_exc = orig_exc

    if not safe or action == "ESCALATE":
        return result, final_exc

    if action == "RETRY":
        if not retry_safe:
            result["retry_status"] = "retry skipped: retry_safe=False (set True only if pipeline is idempotent)"
            log.warning("SELFHEAL[%s]: RETRY suppressed — set retry_safe=True if pipeline is idempotent", name)
            return result, final_exc

        if max_retries == 0:
            result["retry_status"] = "retry disabled: max_retries=0"
            return result, final_exc

        last_exc = orig_exc
        for attempt in range(1, max_retries + 1):
            # Backoff applies before every retry including the first
            delay = retry_backoff_base * (2 ** (attempt - 1)) + random.uniform(0, retry_jitter)
            time.sleep(delay)
            try:
                result["return_value"] = fn(*args, **kwargs)
                result["retry_status"] = "success"
                if not silent:
                    log.info("SELFHEAL[%s]: retry #%d succeeded", name, attempt)
                return result, orig_exc
            except Exception as exc2:
                last_exc = exc2
                log.warning("SELFHEAL[%s]: retry #%d failed — %s", name, attempt, exc2)
                tb2          = traceback.format_exc()
                new_decision = classify_fn(exc2, tb2, source)
                result["_final_decision"] = new_decision
                if not new_decision.get("safe_to_auto_heal") or new_decision.get("action") != "RETRY":
                    log.warning("SELFHEAL[%s]: reclassify after retry #%d → %s; stopping",
                                name, attempt, new_decision.get("action"))
                    break
        result["retry_status"] = f"failed after {attempt} retries"
        final_exc = last_exc  # raise the latest exception, not the original

    elif action in ("QUARANTINE", "ADD_COLUMN"):
        # These actions require infrastructure adapters not available in the core SDK.
        # The diagnosis is complete — pass full context to on_escalate for custom handling.
        result["retry_status"] = (
            f"{action}: diagnosis complete — implement in on_escalate callback. "
            f"failure_type={decision.get('failure_type')}, "
            f"extra_cols={decision.get('extra_cols') or []}, "
            f"confidence={decision.get('confidence', 0):.2f}"
        )
        log.info(
            "SELFHEAL[%s]: %s diagnosed — escalating with full context for custom adapter",
            name, action,
        )

    return result, final_exc


# ── Async heal path ───────────────────────────────────────────────────────────

async def _heal_async(fn, args, kwargs, exc, name, server_url, on_escalate, max_retries, silent,
                      suppress_escalated_exception, retry_safe, retry_backoff_base, retry_jitter,
                      send_source_code, source_redactor):
    tb_str   = traceback.format_exc()
    source   = _read_source(fn, send_source_code, source_redactor)
    from selfheal.healer import classify
    decision = await asyncio.to_thread(classify, exc, tb_str, source)
    _log_decision(name, decision, silent)

    result, final_exc = await _try_recover_async(
        fn, args, kwargs, exc, decision, name, max_retries, silent,
        retry_safe, retry_backoff_base, retry_jitter, source, classify,
    )
    await asyncio.to_thread(_report, name, final_exc, result.get("_final_decision", decision), result, server_url)

    if result.get("retry_status") == "success":
        return result.get("return_value")

    if on_escalate:
        try:
            if inspect.iscoroutinefunction(on_escalate):
                await on_escalate(result)
            else:
                on_escalate(result)
        except Exception as cb_exc:
            log.warning("SELFHEAL[%s]: escalation callback raised — %s", name, cb_exc)
    if suppress_escalated_exception:
        return result
    raise final_exc


async def _try_recover_async(fn, args, kwargs, orig_exc, decision, name, max_retries, silent,
                             retry_safe, retry_backoff_base, retry_jitter, source, classify_fn):
    action = decision.get("action", "ESCALATE")
    safe   = decision.get("safe_to_auto_heal", False)
    result = {**decision, "retry_status": None, "return_value": None, "_final_decision": decision}
    final_exc = orig_exc

    if not safe or action == "ESCALATE":
        return result, final_exc

    if action == "RETRY":
        if not retry_safe:
            result["retry_status"] = "retry skipped: retry_safe=False (set True only if pipeline is idempotent)"
            log.warning("SELFHEAL[%s]: RETRY suppressed — set retry_safe=True if pipeline is idempotent", name)
            return result, final_exc

        if max_retries == 0:
            result["retry_status"] = "retry disabled: max_retries=0"
            return result, final_exc

        last_exc = orig_exc
        for attempt in range(1, max_retries + 1):
            delay = retry_backoff_base * (2 ** (attempt - 1)) + random.uniform(0, retry_jitter)
            await asyncio.sleep(delay)
            try:
                result["return_value"] = await fn(*args, **kwargs)
                result["retry_status"] = "success"
                if not silent:
                    log.info("SELFHEAL[%s]: retry #%d succeeded", name, attempt)
                return result, orig_exc
            except Exception as exc2:
                last_exc = exc2
                log.warning("SELFHEAL[%s]: retry #%d failed — %s", name, attempt, exc2)
                tb2          = traceback.format_exc()
                new_decision = await asyncio.to_thread(classify_fn, exc2, tb2, source)
                result["_final_decision"] = new_decision
                if not new_decision.get("safe_to_auto_heal") or new_decision.get("action") != "RETRY":
                    log.warning("SELFHEAL[%s]: reclassify after retry #%d → %s; stopping",
                                name, attempt, new_decision.get("action"))
                    break
        result["retry_status"] = f"failed after {attempt} retries"
        final_exc = last_exc

    elif action in ("QUARANTINE", "ADD_COLUMN"):
        result["retry_status"] = (
            f"{action}: diagnosis complete — implement in on_escalate callback. "
            f"failure_type={decision.get('failure_type')}, "
            f"extra_cols={decision.get('extra_cols') or []}, "
            f"confidence={decision.get('confidence', 0):.2f}"
        )
        log.info(
            "SELFHEAL[%s]: %s diagnosed — escalating with full context for custom adapter",
            name, action,
        )

    return result, final_exc


# ── Helpers ───────────────────────────────────────────────────────────────────

def _read_source(fn: Callable, send_source_code: bool = True,
                 source_redactor: Callable[[str], str] | None = None) -> str:
    if not send_source_code:
        return ""
    try:
        src = inspect.getsource(inspect.unwrap(fn))
        if source_redactor is not None:
            src = source_redactor(src)
        return src
    except Exception:
        return ""


def _log_decision(name: str, decision: dict, silent: bool) -> None:
    if silent:
        return
    log.info(
        "SELFHEAL[%s]: %s → %s (conf=%.0f%%, sev=%s, backend=%s)",
        name,
        decision.get("failure_type", "?"),
        decision.get("action", "?"),
        float(decision.get("confidence") or 0) * 100,
        decision.get("severity", "?"),
        decision.get("backend", "fallback"),
    )


def _report(name: str, exc: Exception, decision: dict, result: dict, server_url: str | None) -> None:
    if not server_url:
        return
    try:
        import urllib.request, json as _json, datetime as _dt
        payload = _json.dumps({
            "pipeline":          name,
            "failure_type":      decision.get("failure_type"),
            "action":            decision.get("action"),
            "root_cause":        decision.get("root_cause"),
            "fix":               decision.get("fix_description"),
            "retry_status":      result.get("retry_status"),
            "confidence":        decision.get("confidence"),
            "severity":          decision.get("severity"),
            "safe_to_auto_heal": decision.get("safe_to_auto_heal"),
            "llm_used":          decision.get("llm_used"),
            "backend":           decision.get("backend"),
            "tokens_used":       decision.get("tokens_used"),
            "timestamp":         _dt.datetime.utcnow().isoformat() + "Z",
        }).encode()
        req = urllib.request.Request(
            f"{server_url.rstrip('/')}/api/sdk/report",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        urllib.request.urlopen(req, timeout=2)
    except Exception:
        pass
