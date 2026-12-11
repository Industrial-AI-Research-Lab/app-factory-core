from __future__ import annotations

import logging
from typing import Any

from storage.spend_ledger_store import SpendEntry
from websearch.artifacts import save_artifact
from websearch.errors import ProviderOutcomeUnknown
from websearch.outcomes import BatchOutcome, SpendScope
from websearch.profile import SearchProviderProfile
from websearch.provider import Charge

logger = logging.getLogger(__name__)
_TAGS = {"web_search": "WEB_SEARCH", "web_extract": "WEB_EXTRACT"}


class SpendRecorder:
    def __init__(self, storage: Any, blob_store: Any) -> None:
        self._storage = storage
        self._blobs = blob_store

    async def record(
        self,
        scope: SpendScope,
        profile: SearchProviderProfile,
        kind: str,
        units: dict[str, int],
        charge: Charge,
        *,
        charge_op_id: str | None = None,
        cancelled: bool = False,
    ) -> str:
        entry = SpendEntry(
            tenant_id=scope.tenant_id,
            project_id=scope.project_id,
            run_id=scope.run_id,
            task_id=scope.task_id,
            node_id=scope.node_id,
            tool_call_id=scope.tool_call_id,
            kind=kind,
            provider=profile.provider_type,
            units=units,
            amount_usd=charge.usd,
            usd_per_credit=profile.usd_per_credit,
            rate_source=profile.rate_source,
            charge_op_id=charge_op_id,
            cancelled=cancelled,
        )
        try:
            row = await self._storage.spend_ledger_store.record(entry)
        except Exception:
            logger.exception(
                "[SPEND] tenant=%s run=%s kind=%s — ledger write failed",
                scope.tenant_id,
                scope.run_id,
                kind,
            )
            raise ProviderOutcomeUnknown("spend_ledger_write_failed") from None
        logger.info(
            "[SPEND] tenant=%s project=%s run=%s node=%s kind=%s provider=%s"
            " credits=%d usd=%s cancelled=%s",
            scope.tenant_id,
            scope.project_id,
            scope.run_id,
            scope.node_id,
            kind,
            profile.provider_type,
            charge.credits,
            charge.usd,
            cancelled,
        )
        if scope.run_id:
            from orchestration.spend_control import notify_spend_recorded

            await notify_spend_recorded(
                self._storage,
                project_id=scope.project_id,
                run_id=scope.run_id,
            )
        return row["_id"]

    async def finish(
        self,
        scope: SpendScope,
        profile: SearchProviderProfile,
        *,
        kind: str,
        filename: str,
        document: dict,
        units: dict[str, int],
        charge: Charge,
        request_id: str,
        requested_at: str,
        stats: dict,
    ) -> BatchOutcome:
        # The ledger goes first: the provider has charged already, so a lost
        # artifact must not also lose the spend.
        entry_id = await self.record(
            scope, profile, kind, units, charge, charge_op_id=request_id
        )
        try:
            saved = await save_artifact(
                self._storage,
                self._blobs,
                tenant_id=scope.tenant_id,
                project_id=scope.project_id,
                filename=filename,
                document=document,
            )
        except Exception:
            logger.exception(
                "[%s] request_id=%s project=%s file=%s — artifact write failed",
                _TAGS[kind],
                request_id,
                scope.project_id,
                filename,
            )
            raise ProviderOutcomeUnknown("artifact_write_failed") from None
        try:
            await self._storage.spend_ledger_store.attach_artifact(
                entry_id, saved.attachment_id
            )
        except Exception:
            # The spend and the artifact both exist; the back-link is a
            # convenience for operators, not a reason to retry a paid call.
            logger.exception(
                "[SPEND] entry=%s attachment=%s — artifact back-link not written",
                entry_id,
                saved.attachment_id,
            )
        logger.info(
            "[%s] request_id=%s project=%s credits=%d sha256=%s — completed",
            _TAGS[kind],
            request_id,
            scope.project_id,
            charge.credits,
            saved.sha256,
        )
        return BatchOutcome(
            saved.attachment_id,
            saved.filename,
            saved.sha256,
            saved.size_bytes,
            request_id,
            requested_at,
            charge,
            stats,
        )
