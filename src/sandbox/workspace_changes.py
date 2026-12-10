from typing import Optional


def parse_name_status(output: Optional[str]) -> list[dict]:
    items = []
    for line in (output or "").strip().splitlines():
        status, tab, path = line.partition("\t")
        if tab:
            items.append({"path": path.strip(), "status": status.strip()})
    return items
