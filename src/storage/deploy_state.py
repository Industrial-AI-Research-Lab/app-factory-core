from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

DEPLOY_STATE_KEYS = ("deploy_status", "deploy_error", "deployments")
_STORAGE_FIELDS = frozenset({"_id", "deploy_error", "recorded_at"})


def empty_deploy_state() -> Dict[str, Any]:
    return {"deploy_status": "not_started", "deploy_error": None, "deployments": []}


def deploy_record(
    project_id: str,
    deployment: Dict[str, Any],
    deploy_error: Any = None,
    recorded_at: Optional[datetime] = None,
) -> Dict[str, Any]:
    """One collection document per deployment; raises ValueError without a deployment_id."""
    deployment_id = deployment.get("deployment_id")
    if not deployment_id:
        raise ValueError(f"deployment of project {project_id} has no deployment_id")
    record = {
        **deployment,
        "_id": f"{project_id}:{deployment_id}",
        "project_id": project_id,
        "deploy_error": deploy_error,
    }
    if recorded_at is not None:
        record["recorded_at"] = recorded_at
    return record


def _text(value: Any) -> str:
    return value.isoformat() if isinstance(value, datetime) else str(value or "")


def _write_order(record: Dict[str, Any]) -> tuple:
    return (
        _text(record.get("recorded_at")),
        _text(record.get("updated_at")),
        str(record.get("deployment_id") or ""),
    )


def deploy_state_from_records(records: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    records = list(records)
    if not records:
        return empty_deploy_state()
    latest = max(records, key=_write_order)
    by_creation = sorted(
        records,
        key=lambda record: (_text(record.get("created_at")), str(record.get("deployment_id") or "")),
    )
    deployments: List[Dict[str, Any]] = [
        {key: value for key, value in record.items() if key not in _STORAGE_FIELDS}
        for record in by_creation
    ]
    return {
        "deploy_status": latest.get("status") or "failed",
        "deploy_error": latest.get("deploy_error"),
        "deployments": deployments,
    }


def legacy_deploy_records(project_id: str, context: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], int]:
    """Documents for the deploy state an older project context still holds, and how many of
    its deployments had no deployment_id and were left out."""
    entries = context.get("deployments")
    entries = entries if isinstance(entries, list) else []
    usable = [entry for entry in entries if isinstance(entry, dict) and entry.get("deployment_id")]
    records = [deploy_record(project_id, entry, None, _written_at(entry)) for entry in usable]
    if records:
        max(records, key=_write_order)["deploy_error"] = context.get("deploy_error")
    return records, len(entries) - len(usable)


def _written_at(entry: Dict[str, Any]) -> Optional[datetime]:
    # Dated by the deploy's own last write, never by the move: a move can run after newer deploys
    # were recorded. Deploy code writes these times in UTC without an offset.
    for value in (entry.get("updated_at"), entry.get("created_at")):
        if isinstance(value, str):
            try:
                value = datetime.fromisoformat(value)
            except ValueError:
                continue
        if isinstance(value, datetime):
            return value.replace(tzinfo=value.tzinfo or timezone.utc).astimezone(timezone.utc)
    return None
