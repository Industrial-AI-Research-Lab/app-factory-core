from __future__ import annotations

import logging
import uuid
from decimal import Decimal
from typing import Any

from llm.connection_profile import (
    current_connection_profile,
    current_connection_routing_context,
)
from storage.spend_ledger_store import SpendEntry
from telemetry.run_context import _current_context

logger = logging.getLogger(__name__)

_MILLION = Decimal("1000000")


def _usage_tokens(usage: Any) -> tuple[int | None, int | None]:
    if usage is None:
        return None, None
    if isinstance(usage, dict):
        prompt = usage.get("prompt_tokens")
        completion = usage.get("completion_tokens")
        if prompt is None and usage.get("input_tokens") is not None:
            prompt = usage.get("input_tokens")
        if completion is None and usage.get("output_tokens") is not None:
            completion = usage.get("output_tokens")
    else:
        prompt = getattr(usage, "prompt_tokens", None)
        completion = getattr(usage, "completion_tokens", None)
        if prompt is None:
            prompt = getattr(usage, "input_tokens", None)
        if completion is None:
            completion = getattr(usage, "output_tokens", None)
    try:
        prompt_i = int(prompt) if prompt is not None else None
    except (TypeError, ValueError):
        prompt_i = None
    try:
        completion_i = int(completion) if completion is not None else None
    except (TypeError, ValueError):
        completion_i = None
    return prompt_i, completion_i


def _catalog_prices(catalog_row: Any) -> tuple[Decimal | None, Decimal | None, str]:
    if not isinstance(catalog_row, dict):
        return None, None, "unknown"
    in_raw = catalog_row.get("input_price")
    out_raw = catalog_row.get("output_price")
    try:
        in_p = Decimal(str(in_raw)) if in_raw is not None else None
        out_p = Decimal(str(out_raw)) if out_raw is not None else None
    except Exception:
        return None, None, "unknown"
    if in_p is None or out_p is None:
        return None, None, "unknown"
    source = catalog_row.get("input_price_source") or catalog_row.get("output_price_source")
    if source not in ("manual", "provider", "openrouter_ref"):
        source = "provider"
    return in_p, out_p, str(source)


def _amount_usd(
    prompt: int | None,
    completion: int | None,
    in_price: Decimal | None,
    out_price: Decimal | None,
) -> Decimal | None:
    if prompt is None or completion is None or in_price is None or out_price is None:
        return None
    return (Decimal(prompt) / _MILLION) * in_price + (
        Decimal(completion) / _MILLION
    ) * out_price


async def record_llm_spend(
    *,
    response_id: str | None,
    usage: Any,
    model: str | None = None,
    model_substituted: bool = False,
) -> None:
    trace = _current_context()
    run_id = trace.run_id if trace else None
    if not run_id:
        logger.warning(
            "[SPEND] project_id=%s kind=llm — skip record: no run_id in scope",
            (trace.project_id if trace else None) or "",
        )
        return

    routing = current_connection_routing_context()
    profile = current_connection_profile()
    storage = getattr(routing, "storage", None) if routing else None
    ledger = getattr(storage, "spend_ledger_store", None) if storage else None
    if ledger is None:
        logger.warning(
            "[SPEND] run_id=%s kind=llm — no spend_ledger_store on routing storage",
            run_id,
        )
        return

    tenant_id = (
        (profile.tenant_id if profile else None)
        or (routing.tenant_id if routing else None)
        or ""
    )
    project_id = trace.project_id if trace else ""
    charge_op_id = response_id or f"llm-local-{uuid.uuid4().hex}"
    prompt, completion = _usage_tokens(usage)
    if model_substituted:
        amount = None
        rate_source = "unknown"
    else:
        in_price, out_price, rate_source = _catalog_prices(
            profile.catalog_row if profile else None
        )
        amount = _amount_usd(prompt, completion, in_price, out_price)
        if amount is None:
            rate_source = "unknown"

    units = {
        "prompt_tokens": int(prompt or 0),
        "completion_tokens": int(completion or 0),
    }
    entry = SpendEntry(
        tenant_id=tenant_id,
        project_id=project_id,
        run_id=run_id,
        task_id=None,
        node_id=None,
        tool_call_id=None,
        kind="llm",
        provider=(profile.provider_type if profile else "llm"),
        units=units,
        amount_usd=amount,
        usd_per_credit=None,
        rate_source=rate_source,
        charge_op_id=charge_op_id,
    )
    try:
        await ledger.record(entry)
    except Exception:
        logger.exception(
            "[SPEND] run_id=%s kind=llm charge_op_id=%s model=%s — ledger write failed",
            run_id,
            charge_op_id,
            model,
        )
        return

    logger.info(
        "[SPEND] tenant=%s project=%s run=%s kind=llm charge_op_id=%s usd=%s rate_source=%s",
        tenant_id,
        project_id,
        run_id,
        charge_op_id,
        amount,
        rate_source,
    )

    from orchestration.spend_control import notify_spend_recorded

    await notify_spend_recorded(storage, project_id=project_id, run_id=run_id)
