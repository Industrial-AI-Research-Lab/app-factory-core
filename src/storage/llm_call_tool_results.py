import json
from typing import Any, Dict, Optional, Tuple

# One large tool result must not push the whole conversation past the doc
# cap, where it would be replaced by a placeholder together with every other
# message of the call.
TOOL_RESULT_CAP_BYTES = 4096


def _tool_result_field(item: Any) -> Optional[str]:
    if not isinstance(item, dict):
        return None
    if item.get("type") == "function_call_output":
        return "output"
    if item.get("role") == "tool":
        return "content"
    return None


def _capped(value: Any) -> Tuple[Any, Optional[int]]:
    text = (
        value
        if isinstance(value, str)
        else json.dumps(value, ensure_ascii=False, default=str)
    )
    encoded = text.encode("utf-8", errors="surrogatepass")
    if len(encoded) <= TOOL_RESULT_CAP_BYTES:
        return value, None
    prefix = encoded[:TOOL_RESULT_CAP_BYTES].decode("utf-8", errors="ignore")
    return prefix, len(encoded)


def _capped_message(item: Any) -> Tuple[Any, bool]:
    field = _tool_result_field(item)
    if field is None or item.get(field) is None:
        return item, False
    value, original_bytes = _capped(item[field])
    capped = {**item, field: value, "truncated": original_bytes is not None}
    if original_bytes is not None:
        capped["original_bytes"] = original_bytes
    return capped, original_bytes is not None


def cap_tool_results(doc: Dict[str, Any]) -> Dict[str, Any]:
    """Each tool result gains `truncated`, plus `original_bytes` when it was cut; the
    document gains `truncated: true` when anything was cut. `doc` is not mutated."""
    request = doc.get("request")
    messages = request.get("messages") if isinstance(request, dict) else None
    if not isinstance(messages, list):
        return dict(doc)
    capped = [_capped_message(item) for item in messages]
    result = {**doc, "request": {**request, "messages": [item for item, _ in capped]}}
    if any(cut for _, cut in capped):
        result["truncated"] = True
    return result
