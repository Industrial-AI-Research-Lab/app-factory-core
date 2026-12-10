from typing import Any, Optional


async def project_run_id(runs: Any, project_id: str, *, session=None) -> Optional[str]:
    """The project's active run, the one the UI shows; with none active, the project's
    only run, whatever its state. None otherwise: a guessed run would put the record
    into another run's view."""
    active = await runs.find_one(
        {"project_id": project_id, "active": True, "deleted_at": None},
        {"_id": 0, "run_id": 1},
        session=session,
    )
    if active:
        return active.get("run_id")
    rows = await runs.find(
        {"project_id": project_id}, {"_id": 0, "run_id": 1}, session=session
    ).to_list(length=2)
    return rows[0].get("run_id") if len(rows) == 1 else None
