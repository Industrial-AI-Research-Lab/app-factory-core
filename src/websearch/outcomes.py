from __future__ import annotations

from dataclasses import dataclass

from websearch.provider import Charge


@dataclass(frozen=True)
class SpendScope:
    tenant_id: str
    project_id: str
    run_id: str | None = None
    task_id: str | None = None
    node_id: str | None = None
    tool_call_id: str | None = None


@dataclass(frozen=True)
class BatchOutcome:
    attachment_id: str
    filename: str
    sha256: str
    size_bytes: int
    request_id: str
    requested_at: str
    charge: Charge
    stats: dict

    def as_output(self) -> dict:
        return {
            "status": "ok",
            "attachment_id": self.attachment_id,
            "filename": self.filename,
            "sha256": self.sha256,
            "size_bytes": self.size_bytes,
            "request_id": self.request_id,
            "requested_at": self.requested_at,
            "charge": self.charge.as_json(),
            "stats": self.stats,
        }


def spend_units(**counts: int) -> dict[str, int]:
    base = {
        "searches_ok": 0,
        "searches_failed": 0,
        "urls_ok": 0,
        "urls_failed": 0,
        "credits": 0,
    }
    base.update(counts)
    return base
