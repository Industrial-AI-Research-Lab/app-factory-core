from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from typing import Any

from storage.file_attachment_store import FileAttachmentStore
from storage.file_blob_store import attachment_object_key
from websearch.batch import PlannedSearch
from websearch.models import ExtractResponse, SearchResponse
from websearch.provider import Charge

SCHEMA_VERSION = 1
SEARCH_RESULTS_KIND = "web_search_results"
EXTRACT_RESULTS_KIND = "web_extract_results"
SEARCH_RESULTS_FILENAME = "web-search-results.json"
EXTRACT_RESULTS_FILENAME = "web-extract-results.json"
ATTACHMENT_SOURCE = "web_search"


def canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


@dataclass(frozen=True)
class SearchOutcome:
    planned: PlannedSearch
    search_request_id: str
    response: SearchResponse | None
    code: str | None

    @property
    def ok(self) -> bool:
        return self.response is not None


def search_results_document(
    *,
    provider: str,
    request_id: str,
    requested_at: str,
    charge: Charge,
    outcomes: list[SearchOutcome],
) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "kind": SEARCH_RESULTS_KIND,
        "provider": provider,
        "request_id": request_id,
        "requested_at": requested_at,
        "charge": charge.as_json(),
        "searches": [
            {
                "query_id": item.planned.query_id,
                "slice_index": item.planned.slice_index,
                "search_request_id": item.search_request_id,
                "request": item.planned.request.model_dump(mode="json"),
                "status": "ok" if item.ok else item.code,
                "provider_request_id": item.response.provider_request_id
                if item.ok
                else None,
                "results": [
                    row.model_dump(mode="json") for row in item.response.results
                ]
                if item.ok
                else [],
            }
            for item in outcomes
        ],
    }


def extract_results_document(
    *,
    provider: str,
    request_id: str,
    requested_at: str,
    charge: Charge,
    extract_depth: str,
    response: ExtractResponse,
) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "kind": EXTRACT_RESULTS_KIND,
        "provider": provider,
        "request_id": request_id,
        "requested_at": requested_at,
        "extract_depth": extract_depth,
        "charge": charge.as_json(),
        "results": [page.model_dump(mode="json") for page in response.results],
        "failed": [item.model_dump(mode="json") for item in response.failed],
    }


@dataclass(frozen=True)
class SavedArtifact:
    attachment_id: str
    filename: str
    sha256: str
    size_bytes: int


async def save_artifact(
    storage,
    blob_store,
    *,
    tenant_id: str,
    project_id: str,
    filename: str,
    document: dict,
) -> SavedArtifact:
    payload = canonical_json_bytes(document)
    attachment_id = uuid.uuid4().hex
    object_key = attachment_object_key(tenant_id, project_id, attachment_id)
    await blob_store.put_blob(
        object_key, payload, "application/json", filename=filename
    )
    row = await FileAttachmentStore(storage, blob_store).create_user_attachment(
        tenant_id=tenant_id,
        project_id=project_id,
        filename=filename,
        content_type="application/json",
        object_key=object_key,
        source=ATTACHMENT_SOURCE,
        size_bytes=len(payload),
        attachment_id=attachment_id,
    )
    return SavedArtifact(
        row["_id"], filename, hashlib.sha256(payload).hexdigest(), len(payload)
    )
