from typing import Any

TERMINAL_PROJECT_STATUSES = frozenset({"completed", "failed", "cancelled"})


def is_finishing(previous_status: Any, status: Any) -> bool:
    """Only a terminal status after a non-terminal one ends a run: re-saving a finished
    project must not move its finish time, or the finish time would just repeat updated_at.
    """
    return (
        status in TERMINAL_PROJECT_STATUSES
        and previous_status not in TERMINAL_PROJECT_STATUSES
    )
