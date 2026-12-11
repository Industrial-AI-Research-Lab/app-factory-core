from __future__ import annotations

from typing import Any

from pydantic import ValidationError

from websearch.errors import ProviderFailure
from websearch.models import SearchRequest
from websearch.outcomes import SpendScope

_REQUEST_FIELDS = ("max_results", "search_depth", "topic", "include_domains")


def _tool_error(code: str, message: str) -> dict:
    return {"status": "error", "error": {"code": code, "message": message}}


async def tavily_search(
    service: Any, project_id: str, tenant_id: str, params: dict
) -> dict:
    """`params` carries the call scope from `tools.call_scope.call_scope_args`."""
    fields = {key: params[key] for key in _REQUEST_FIELDS if key in params}
    try:
        request = SearchRequest(
            query=str(params.get("query") or "").strip(),
            **{"max_results": 5, **fields},
        )
    except ValidationError as error:
        first = error.errors(include_url=False)[0]
        location = ".".join(str(part) for part in first["loc"]) or "arguments"
        return _tool_error("INPUT_INVALID", f"{location}: {first['msg']}")
    from tools.call_scope import scoped_run_id

    scope = SpendScope(
        tenant_id=tenant_id,
        project_id=project_id,
        run_id=scoped_run_id() or params.get("_run_id"),
        task_id=params.get("_task_id"),
        tool_call_id=params.get("_tool_call_id"),
    )
    try:
        return await service.search_once(scope, request)
    except ProviderFailure as failure:
        return {"status": "error", "error": failure.as_error()}
