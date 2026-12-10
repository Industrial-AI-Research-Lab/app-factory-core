from __future__ import annotations

from storage.file_attachment_store import FileAttachmentStore
from storage.file_blob_store import FileBlobStore


class AttachmentReadError(Exception):
    """`reason` is storage_not_configured, not_found, empty or too_large."""

    def __init__(self, reason: str, attachment_id):
        super().__init__(f"attachment {attachment_id}: {reason}")
        self.reason = reason
        self.attachment_id = attachment_id


async def read_attachment_bytes(
    storage, *, tenant_id, project_id: str, attachment_id, max_bytes: int
) -> bytes:
    blob_store = FileBlobStore.from_env()
    if not blob_store.is_configured():
        raise AttachmentReadError("storage_not_configured", attachment_id)
    doc = await FileAttachmentStore(storage, blob_store).get_user_attachment(
        tenant_id=str(tenant_id or ""),
        project_id=project_id,
        attachment_id=attachment_id,
    )
    if not doc or not doc.get("object_key"):
        raise AttachmentReadError("not_found", attachment_id)
    data = await blob_store.get_blob(str(doc["object_key"]), max_bytes=max_bytes + 1)
    if not data:
        raise AttachmentReadError("empty", attachment_id)
    if len(data) > max_bytes:
        raise AttachmentReadError("too_large", attachment_id)
    return data
