"""
Artifact Store - Full File Content Persistence

Stores all files created by agents in MongoDB for container recovery.
Every file write → immediate DB sync. Zero data loss.

Schema:
{
    "project_id": "uuid",
    "run_id": "uuid" (optional),
    "path": "src/main.py",
    "content": "...",
    "version": 3,                   # in-place counter on overwrite
    "checkpoint_sequence": 42,      # latest stamp — see save_file
    "birth_sequence": 10,           # first stamp; immutable across overwrites
    "revisions": [...],             # prior bodies for rewind on message revert
    "created_at": datetime,
    "updated_at": datetime,
    "deleted_at": datetime,         # soft-delete marker — set by delete_file / delete_all_files
    "creator": {"kind": "agent", "agent_id": "...", "tool": "create"} | {"kind": "a2a", "agent": "..."} | None,
}

Delete paths are asymmetric:
- delete_file / delete_all_files: soft-delete ($set deleted_at).
- restore_files_to_checkpoint: hard-delete created-after (birth > target);
  rewind edited-after from revisions. Scoped restore also sweeps unscoped.
"""

from typing import Dict, Any, Optional, List
from datetime import datetime
import hashlib
import logging

from storage.archive_store import HARD_SPILL_CEILING_BYTES
from utils.project_paths import (
    workspace_path,
    workspace_path_for_store,
)

# Leave headroom under Mongo's 16 MiB document cap for the live body,
# indexes, and update wrapper. Count-only caps still blow past BSON when
# each prior body is hundreds of KB (e.g. 34 × 500 KiB).
_MAX_REVISION_PAYLOAD_BYTES = 8 * 1024 * 1024
_MONGO_DOC_SOFT_CEILING_BYTES = 15 * 1024 * 1024
# Cap restore planning and live alias scans; hitting the cap means we
# did not see every row — refuse rather than claim a full match/restore.
_RESTORE_QUERY_LIMIT = 10000

logger = logging.getLogger(__name__)


class AliasScanIncomplete(Exception):
    def __init__(self, project_id: str, canonical: str, limit: int):
        self.project_id = project_id
        self.canonical = canonical
        self.limit = limit
        super().__init__(
            f"project={project_id} canonical={canonical!r} live alias scan "
            f"capped at {limit}"
        )


def _spill_fields(doc: Dict[str, Any]) -> Dict[str, Any]:
    """The locator view of a possibly-spilled artifact. `spilled` is False and the
    rest None for a normal inline record — and for legacy records that predate
    spilling — so every reader exposes the same shape and recovery can tell which
    files it must hydrate from object storage.
    """
    size_bytes = doc.get("size_bytes")
    if size_bytes is None:
        content = doc.get("content")
        if isinstance(content, str):
            size_bytes = len(content.encode("utf-8", errors="replace"))
        elif isinstance(content, (bytes, bytearray)):
            size_bytes = len(content)
    return {
        "spilled": bool(doc.get("spilled")),
        "archive_ref_id": doc.get("archive_ref_id"),
        "size_bytes": size_bytes,
        "content_type": doc.get("content_type"),
    }


class ArtifactStore:
    """
    Manages file artifact persistence in MongoDB.
    
    DB-first: Every write goes to DB immediately.
    Enables container recovery by restoring all files from DB.
    """
    
    def __init__(self, storage_backend, message_store=None, archive_store=None):
        """
        Args:
            storage_backend: MongoStorageBackend instance
            message_store: MessageStore for atomically claiming the next
                position slot on save_file writes. Required for any
                construction that intends to call save_file — read-only
                constructions (deploy build, stack detection, dispatcher
                inspection) may omit it. save_file refuses to stamp the
                pre-fix `0` sentinel at runtime; that value is reserved
                for legacy records produced by the migration backfill.
            archive_store: ArchiveStore used to spill a file whose content would
                approach Mongo's 16 MB per-document cap into object storage.
                Omit it and every file is stored inline (the pre-spill behaviour).
        """
        self.storage = storage_backend
        self.message_store = message_store
        self.archive_store = archive_store
        self.db = None
        self.collection = None
        # A project's tenant never changes, so this needs no expiry; it keeps the
        # per-save spill path from re-reading the project just to scope the blob.
        self._project_tenant_cache: Dict[str, Optional[str]] = {}
    
    async def initialize(self):
        """Initialize the artifact store and create indexes."""
        if self.storage is None or self.storage.db is None:
            logger.warning("Storage backend not initialized")
            return
        
        self.db = self.storage.db
        self.collection = self.db.file_artifacts
        
        # Create indexes for efficient queries
        await self.collection.create_index(
            [("project_id", 1), ("path", 1)],
            unique=False  # Allow multiple versions
        )
        await self.collection.create_index(
            [("project_id", 1), ("path", 1), ("deleted_at", 1)],
        )
        await self.collection.create_index(
            [("project_id", 1), ("run_id", 1)],
        )
        await self.collection.create_index("updated_at")
        
        logger.info("✅ ArtifactStore initialized")
    
    async def _resolve_tenant(self, project_id: str) -> Optional[str]:
        """The project's tenant_id (cached), for scoping a spilled file's blob and
        resolving that tenant's spill threshold. None when it can't be read — the
        spill still works, it just lands in the shared key-space."""
        if project_id in self._project_tenant_cache:
            return self._project_tenant_cache[project_id]
        tenant_id = None
        try:
            proj = await self.storage.projects.find_one(
                {"project_id": project_id}, {"tenant_id": 1}
            )
            tenant_id = (proj or {}).get("tenant_id")
        except Exception as exc:
            logger.warning("Could not resolve tenant for %s: %s", project_id, exc)
        self._project_tenant_cache[project_id] = tenant_id
        return tenant_id


    async def _live_bytes_match(self, existing: Dict[str, Any], content_bytes: bytes) -> bool:
        """Spilled records compare the archive ref's sha256 instead of downloading
        the blob; a missing ref or hash counts as changed, so the save is not
        skipped.
        """
        existing_size = existing.get("size_bytes")
        if existing_size is not None and existing_size != len(content_bytes):
            return False
        if existing.get("spilled") and existing.get("archive_ref_id"):
            if self.archive_store is None:
                return False
            ref = await self.archive_store.get_ref(existing["archive_ref_id"])
            if not ref:
                return False
            stored_hash = ref.get("sha256")
            if not stored_hash:
                return False
            return stored_hash == hashlib.sha256(content_bytes).hexdigest()
        stored = existing.get("content")
        if stored is None:
            return False
        if isinstance(stored, bytes):
            return stored == content_bytes
        return stored.encode("utf-8", errors="replace") == content_bytes

    @staticmethod
    def _live_recency_key(doc: Dict[str, Any]) -> tuple:
        updated = doc.get("updated_at")
        return (
            updated is not None,
            updated or datetime.min,
            int(doc.get("checkpoint_sequence") or 0),
            int(doc.get("version") or 0),
        )

    async def _live_docs_matching_canonical(
        self, project_id: str, canonical: str
    ) -> List[Dict[str, Any]]:
        """Uses the same ``workspace_path`` predicate as ``get_all_files`` so
        noisy legacy spellings (``//workdir/X``, ``/workdir//X``, ``.//X``)
        are found even when they are not in ``stored_path_aliases``.
        """
        if self.collection is None or not canonical:
            return []
        cursor = self.collection.find(
            {"project_id": project_id, "deleted_at": None}
        )
        docs = await cursor.to_list(length=_RESTORE_QUERY_LIMIT + 1)
        if len(docs) > _RESTORE_QUERY_LIMIT:
            logger.warning(
                "[ARTIFACT] project=%s canonical=%s — live alias scan capped "
                "at %d; refusing silent partial twin match",
                project_id,
                canonical,
                _RESTORE_QUERY_LIMIT,
            )
            raise AliasScanIncomplete(
                project_id, canonical, _RESTORE_QUERY_LIMIT
            )
        matched: List[Dict[str, Any]] = []
        for doc in docs:
            raw = doc.get("path") or ""
            if not raw:
                continue
            try:
                key = workspace_path(raw)
            except ValueError:
                key = raw
            if key == canonical:
                matched.append(doc)
        return matched

    async def _find_live_file(
        self, project_id: str, canonical: str
    ) -> Optional[Dict[str, Any]]:
        matched = await self._live_docs_matching_canonical(project_id, canonical)
        if not matched:
            return None
        return max(matched, key=self._live_recency_key)

    @staticmethod
    def _live_state_as_revision(doc: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "checkpoint_sequence": doc.get("checkpoint_sequence"),
            "version": doc.get("version") or 1,
            "content": doc.get("content"),
            "spilled": bool(doc.get("spilled")),
            "archive_ref_id": doc.get("archive_ref_id"),
            "size_bytes": doc.get("size_bytes"),
            "content_type": doc.get("content_type"),
            "run_id": doc.get("run_id"),
        }

    @classmethod
    def _merge_revision_histories(
        cls,
        keep: List[Dict[str, Any]],
        other: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        by_seq: Dict[Any, Dict[str, Any]] = {}
        for rev in other + keep:
            by_seq[rev.get("checkpoint_sequence")] = rev
        return sorted(
            by_seq.values(),
            key=lambda r: (
                r.get("checkpoint_sequence") is None,
                r.get("checkpoint_sequence") or 0,
            ),
        )

    def _revision_budget_bytes(self, live_bytes: int) -> int:
        return min(
            _MAX_REVISION_PAYLOAD_BYTES,
            max(
                0,
                _MONGO_DOC_SOFT_CEILING_BYTES - max(0, live_bytes) - 512 * 1024,
            ),
        )

    def _merged_alias_history_exceeds_budget(
        self,
        keep_revisions: List[Dict[str, Any]],
        twins: List[Dict[str, Any]],
        live_bytes: int,
    ) -> bool:
        """True when folding twin histories into keep would not fit without
        dropping a stamp restore could still reach while twins were live."""
        if not twins:
            return False
        merged = list(keep_revisions)
        for doc in twins:
            other_hist = list(doc.get("revisions") or [])
            other_hist.append(self._live_state_as_revision(doc))
            merged = self._merge_revision_histories(merged, other_hist)
        budget = self._revision_budget_bytes(live_bytes)
        folded_bytes = sum(self._revision_payload_bytes(r) for r in merged)
        return folded_bytes > budget or len(merged) > 40

    async def _soft_delete_other_aliases(
        self,
        project_id: str,
        canonical: str,
        keep_id: Any,
    ) -> None:
        """Hide twin path spellings after keep wins, folding their earlier
        checkpoint history into keep so message revert can still rewind.

        Persist the fold on keep before any ``deleted_at`` write so a crash
        mid-way leaves either both twins live or a survivor that revert can
        still rewind.
        """
        now = datetime.utcnow()
        keep = await self.collection.find_one({"_id": keep_id})
        if keep is None:
            return
        keep_revisions = list(keep.get("revisions") or [])
        keep_birth = self._birth_sequence(keep)
        twins = [
            doc
            for doc in await self._live_docs_matching_canonical(
                project_id, canonical
            )
            if doc.get("_id") != keep_id
        ]
        if not twins:
            return
        for doc in twins:
            other_birth = self._birth_sequence(doc)
            if other_birth < keep_birth:
                keep_birth = other_birth
            other_hist = list(doc.get("revisions") or [])
            other_hist.append(self._live_state_as_revision(doc))
            keep_revisions = self._merge_revision_histories(
                keep_revisions, other_hist
            )
        if keep.get("spilled"):
            live_bytes = 256
        elif isinstance(keep.get("content"), str):
            live_bytes = len(
                keep["content"].encode("utf-8", errors="replace")
            )
        else:
            live_bytes = int(keep.get("size_bytes") or 0)
        budget = self._revision_budget_bytes(live_bytes)
        folded_bytes = sum(
            self._revision_payload_bytes(r) for r in keep_revisions
        )
        if folded_bytes > budget or len(keep_revisions) > 40:
            logger.warning(
                "[ARTIFACT] project=%s path=%s — refuse alias soft-delete; "
                "folded twin history (%d B, %d revs) exceeds revision budget",
                project_id,
                canonical,
                folded_bytes,
                len(keep_revisions),
            )
            return
        await self.collection.update_one(
            {"_id": keep_id},
            {
                "$set": {
                    "birth_sequence": keep_birth,
                    "revisions": keep_revisions,
                }
            },
        )
        for doc in twins:
            await self.collection.update_one(
                {"_id": doc["_id"]},
                {"$set": {"deleted_at": now}},
            )

    async def _identical_may_stamp_run_id(
        self,
        project_id: str,
        run_id: str,
        checkpoint_sequence: Optional[int],
    ) -> bool:
        """A later run's gate snapshot re-saves the same bytes. Tagging on run_id
        alone would move an earlier run's untagged create into the later run's
        chat and revert scope, so the file's position must fall inside this
        run's message window.
        """
        if not run_id or checkpoint_sequence is None:
            return False
        if self.message_store is None:
            return False
        try:
            bounds = await self.message_store.get_run_sequence_bounds(project_id, run_id)
        except Exception:
            logger.exception(
                "[ARTIFACT] get_run_sequence_bounds failed project=%s run=%s",
                project_id,
                run_id,
            )
            return False
        if not bounds:
            return False
        seq_min, seq_max = bounds
        seq = int(checkpoint_sequence)
        if seq < int(seq_min):
            return False
        try:
            project_msg_max = await self.message_store.get_max_message_sequence(project_id)
        except Exception:
            logger.exception(
                "[ARTIFACT] get_max_message_sequence failed project=%s", project_id,
            )
            return False
        open_end = int(seq_max) >= int(project_msg_max)
        return open_end or seq <= int(seq_max)

    async def save_file(
        self,
        project_id: str,
        path: str,
        content: str,
        run_id: Optional[str] = None,
        creator: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Save or update a file artifact.

        Bytes identical to the live record are not rewritten: no new sequence
        slot, no version bump, updated_at unchanged. The result is status
        "updated" with the stored version and checkpoint_sequence, because
        callers count only created/updated as success. Such a save may still
        write run_id onto a record that has none (see _identical_may_stamp_run_id).

        `creator` is stored on insert only; later saves, including identical-bytes
        ones, never change it.
        """
        if self.collection is None:
            logger.warning("ArtifactStore not initialized, skipping save")
            return {"status": "skipped", "reason": "not_initialized"}

        original_path = path
        try:
            path = workspace_path_for_store(path)
        except ValueError as exc:
            logger.warning(
                "[ARTIFACT] project=%s path=%r — refused: %s",
                project_id,
                original_path,
                exc,
            )
            return {
                "status": "error",
                "reason": "invalid_path",
                "path": original_path,
                "error": str(exc),
            }

        now = datetime.utcnow()

        content_bytes = (
            content.encode("utf-8", errors="replace")
            if isinstance(content, str) else bytes(content or b"")
        )
        size_bytes = len(content_bytes)

        try:
            existing = await self._find_live_file(project_id, path)
        except AliasScanIncomplete:
            return {
                "status": "error",
                "reason": "too_many_live_files",
                "path": path,
            }

        if existing is not None and await self._live_bytes_match(existing, content_bytes):
            version = existing.get("version") or 1
            checkpoint_sequence = existing.get("checkpoint_sequence")
            stamp: Dict[str, Any] = {}
            if existing.get("path") != path:
                stamp["path"] = path
            if run_id and not existing.get("run_id"):
                if await self._identical_may_stamp_run_id(
                    project_id, run_id, checkpoint_sequence,
                ):
                    stamp["run_id"] = run_id
            if stamp:
                await self.collection.update_one(
                    {"_id": existing["_id"]},
                    {"$set": stamp},
                )
            await self._soft_delete_other_aliases(
                project_id, path, existing["_id"]
            )
            logger.debug(
                "[ARTIFACT] %s/%s unchanged — keeping v%s seq=%s",
                project_id, path, version, checkpoint_sequence,
            )
            return {
                "status": "updated",
                "project_id": project_id,
                "path": path,
                "version": version,
                "checkpoint_sequence": checkpoint_sequence,
                "spilled": bool(existing.get("spilled")),
            }

        # Inline vs spill, decided by byte size. A file over the tenant's
        # threshold goes to object storage as an archive_ref and the document
        # keeps only a locator — otherwise a large .geojson/.html would breach
        # Mongo's 16 MB per-document cap and fail the write outright. Spill fields
        # are set in BOTH branches so overwriting a spilled file with a small one
        # (or vice versa) leaves no stale locator behind.
        spill_meta = None
        if self.archive_store is not None and size_bytes > 0:
            tenant_id = await self._resolve_tenant(project_id)
            if tenant_id in (None, "__default__"):
                tenant_id = "__root__"
            threshold = await self.archive_store.resolve_threshold_bytes(tenant_id)
            if size_bytes > threshold:
                spill_meta = await self.archive_store.spill_file(
                    content_bytes, path=path, project_id=project_id,
                    run_id=run_id, tenant_id=tenant_id,
                )
                if spill_meta is None:
                    if size_bytes > HARD_SPILL_CEILING_BYTES:
                        # Spill failed and the file is too big to inline without
                        # breaching the 16 MiB document cap — inlining anyway is
                        # rejected, swallowed by the caller, and the file is lost.
                        logger.error(
                            "[ARTIFACT] %s/%s is %d B and spill failed — refusing inline write over the document cap",
                            project_id, path, size_bytes,
                        )
                        return {
                            "status": "error",
                            "reason": "spill_failed_oversized",
                            "path": path,
                            "size_bytes": size_bytes,
                        }
                    logger.warning(
                        "[ARTIFACT] %s/%s is %d B over threshold %d but spill failed — storing inline",
                        project_id, path, size_bytes, threshold,
                    )
        if spill_meta is not None:
            content_fields: Dict[str, Any] = {
                "content": None,
                "spilled": True,
                "archive_ref_id": spill_meta["ref_id"],
                "size_bytes": spill_meta["size_bytes"],
                "content_type": spill_meta.get("content_type"),
            }
        else:
            content_fields = {
                "content": content,
                "spilled": False,
                "archive_ref_id": None,
                "size_bytes": size_bytes,
                "content_type": None,
            }

        # Atomically claim the next position from the project's coordinate
        # (single counter shared with MessageStore.append). The claimed slot
        # is strictly greater than every record that existed at call time —
        # restore_files_to_checkpoint(target) with target < claimed slot
        # will sweep this file; revert symmetry holds even when other
        # coroutines are appending messages concurrently. The legacy read-
        # then-stamp pattern raced under cooperative scheduling and landed
        # files at stale positions. Sentinel `0` is no longer produced at
        # runtime; it remains reserved for legacy records written by the
        # migration backfill, preserved by any positive-target restore.
        if self.message_store is None:
            raise RuntimeError(
                f"ArtifactStore.save_file requires message_store to claim a "
                f"position slot (project_id={project_id} path={path}). "
                f"Refusing to stamp the pre-fix `0` sentinel at runtime."
            )
        checkpoint_sequence = await self.message_store.claim_next_sequence(project_id)

        if existing:
            new_version = (existing.get("version") or 0) + 1
            prior = {
                "checkpoint_sequence": existing.get("checkpoint_sequence"),
                "version": existing.get("version") or 1,
                "content": existing.get("content"),
                "spilled": bool(existing.get("spilled")),
                "archive_ref_id": existing.get("archive_ref_id"),
                "size_bytes": existing.get("size_bytes"),
                "content_type": existing.get("content_type"),
                "run_id": existing.get("run_id"),
            }
            revisions = list(existing.get("revisions") or [])
            revisions.append(prior)
            # Trim budgets the live Mongo row, not logical payload size:
            # a spilled locator is ~256 B (same as _revision_payload_bytes).
            live_bytes = 256 if spill_meta is not None else size_bytes
            twins = [
                doc
                for doc in await self._live_docs_matching_canonical(
                    project_id, path
                )
                if doc.get("_id") != existing["_id"]
            ]
            # Fold only when the full pre-trim keep+twin history fits. If it
            # does not, do not trim keep either: trimming then leaving twins
            # live lets a later save fold and restore the older twin body.
            skip_fold = self._merged_alias_history_exceeds_budget(
                revisions, twins, live_bytes
            )
            if skip_fold:
                keep_bytes = sum(
                    self._revision_payload_bytes(r) for r in revisions
                )
                budget = self._revision_budget_bytes(live_bytes)
                if keep_bytes > budget or len(revisions) > 40:
                    logger.warning(
                        "[ARTIFACT] project=%s path=%s — refuse content "
                        "update; keep history (%d B, %d revs) exceeds budget "
                        "and folding twins would drop a mid restore stamp",
                        project_id,
                        path,
                        keep_bytes,
                        len(revisions),
                    )
                    return {
                        "status": "error",
                        "reason": "revision_budget_with_aliases",
                        "path": path,
                        "project_id": project_id,
                    }
                logger.warning(
                    "[ARTIFACT] project=%s path=%s — skip alias fold after "
                    "content update; pre-trim twin+keep history exceeds "
                    "revision budget",
                    project_id,
                    path,
                )
            else:
                revisions = self._trim_revisions(
                    revisions, new_content_bytes=live_bytes
                )
            birth_sequence = self._birth_sequence(existing)
            await self.collection.update_one(
                {"_id": existing["_id"]},
                {
                    "$set": {
                        **content_fields,
                        "path": path,
                        "version": new_version,
                        "updated_at": now,
                        "run_id": run_id or existing.get("run_id"),
                        "checkpoint_sequence": checkpoint_sequence,
                        "birth_sequence": birth_sequence,
                        "revisions": revisions,
                    }
                }
            )
            if not skip_fold:
                await self._soft_delete_other_aliases(
                    project_id, path, existing["_id"]
                )
            logger.debug(f"Updated artifact: {project_id}/{path} v{new_version} seq={checkpoint_sequence}")
            return {
                "status": "updated",
                "project_id": project_id,
                "path": path,
                "version": new_version,
                "checkpoint_sequence": checkpoint_sequence,
                "spilled": spill_meta is not None,
            }

        doc = {
            "project_id": project_id,
            "path": path,
            **content_fields,
            "version": 1,
            "run_id": run_id,
            "created_at": now,
            "updated_at": now,
            "deleted_at": None,
            "checkpoint_sequence": checkpoint_sequence,
            "birth_sequence": checkpoint_sequence,
            "revisions": [],
            "creator": creator,
        }
        await self.collection.insert_one(doc)
        logger.debug(f"Created artifact: {project_id}/{path} v1 seq={checkpoint_sequence}")
        return {
            "status": "created",
            "project_id": project_id,
            "path": path,
            "version": 1,
            "checkpoint_sequence": checkpoint_sequence,
            "spilled": spill_meta is not None,
        }

    async def get_file(
        self,
        project_id: str,
        path: str,
    ) -> Optional[Dict[str, Any]]:
        """
        Get a file artifact by path.
        
        Returns the latest non-deleted version.
        """
        if self.collection is None:
            return None

        try:
            path = workspace_path(path)
        except ValueError:
            return None

        doc = await self._find_live_file(project_id, path)
        if not doc:
            return None

        return {
            "project_id": doc["project_id"],
            "path": path,
            "content": doc.get("content"),
            "version": doc.get("version", 1),
            "run_id": doc.get("run_id"),
            "created_at": doc.get("created_at"),
            "updated_at": doc.get("updated_at"),
            "creator": doc.get("creator"),
            **_spill_fields(doc),
        }

    async def get_all_files(
        self,
        project_id: str,
        run_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """
        Get all file artifacts for a project, deduplicated by path.
        
        Returns only the LATEST version of each file (by updated_at).
        Used for container recovery and deployment.
        
        Args:
            project_id: Project identifier
            run_id: Optional filter by run
            
        Returns:
            List of artifact dicts with path and content (latest version per path)
        """
        if self.collection is None:
            return []
        
        query = {
            "project_id": project_id,
            "deleted_at": None,
        }
        if run_id:
            query["run_id"] = run_id
        
        cursor = self.collection.find(query)
        docs = await cursor.to_list(length=_RESTORE_QUERY_LIMIT + 1)
        if len(docs) > _RESTORE_QUERY_LIMIT:
            logger.warning(
                "[ARTIFACT] project=%s — get_all_files capped at %d; "
                "refusing silent partial listing",
                project_id,
                _RESTORE_QUERY_LIMIT,
            )
            raise AliasScanIncomplete(
                project_id, "*", _RESTORE_QUERY_LIMIT
            )

        # Dedupe by workspace key; emit that key (not a legacy raw spelling)
        # so populate and read_file share one sandbox location.
        best_by_key: Dict[str, Dict[str, Any]] = {}
        for doc in docs:
            raw = doc.get("path", "")
            if not raw:
                continue
            try:
                key = workspace_path(raw)
            except ValueError:
                key = raw
            prev = best_by_key.get(key)
            if prev is None or self._live_recency_key(doc) > self._live_recency_key(
                prev
            ):
                best_by_key[key] = doc

        winners = sorted(
            best_by_key.items(),
            key=lambda item: self._live_recency_key(item[1]),
            reverse=True,
        )
        return [
            {
                "project_id": doc["project_id"],
                "path": key,
                "content": doc.get("content"),
                "version": doc.get("version", 1),
                "run_id": doc.get("run_id"),
                "updated_at": doc.get("updated_at"),
                "creator": doc.get("creator"),
                **_spill_fields(doc),
            }
            for key, doc in winners
        ]

    async def chat_files_revision(self, project_id: str) -> str:
        """Changes when a live file is added, edited or deleted. It does not
        change when only run_id is stamped onto an unchanged file, nor when a
        run's message window moves.
        """
        if self.collection is None:
            return "0"
        pipeline = [
            {
                "$match": {
                    "project_id": project_id,
                    "deleted_at": None,
                    "checkpoint_sequence": {"$gt": 0},
                }
            },
            {
                "$group": {
                    "_id": None,
                    "n": {"$sum": 1},
                    "max_seq": {"$max": "$checkpoint_sequence"},
                    "max_updated": {"$max": "$updated_at"},
                }
            },
        ]
        rows = await self.collection.aggregate(pipeline).to_list(length=1)
        if not rows:
            return "0"
        row = rows[0]
        return f"{row.get('n')}:{row.get('max_seq')}:{row.get('max_updated')}"

    async def list_chat_file_metadata(self, project_id: str) -> List[Dict[str, Any]]:
        """Legacy records stamped 0 have no position in the thread and are skipped;
        bodies are excluded — the chat card fetches content on View/Download.
        """
        if self.collection is None:
            return []
        cursor = self.collection.find(
            {
                "project_id": project_id,
                "deleted_at": None,
                "checkpoint_sequence": {"$gt": 0},
            },
            {"_id": 0, "content": 0},
        ).sort("checkpoint_sequence", 1)
        docs = await cursor.to_list(length=10000)
        result: List[Dict[str, Any]] = []
        for doc in docs:
            path = doc.get("path")
            if not path:
                continue
            result.append({
                "path": path,
                "version": doc.get("version") or 1,
                "run_id": doc.get("run_id"),
                "checkpoint_sequence": doc.get("checkpoint_sequence"),
                "created_at": doc.get("created_at"),
                "updated_at": doc.get("updated_at"),
                **_spill_fields(doc),
            })
        return result

    async def list_trace_metadata(self, project_id: str, limit: int = 1000) -> Dict[str, Any]:
        """Return a bounded, content-free artifact view for Execution Trace.

        Trace needs to identify produced files, never their source content.
        Keeping this projection here prevents an aggregate read-model from
        accidentally fetching file bodies solely to render a filename.
        """
        if self.collection is None:
            return {"items": [], "limit_reached": False}
        cursor = self.collection.find(
            {"project_id": project_id, "deleted_at": None},
            {"_id": 0, "project_id": 1, "run_id": 1, "path": 1, "version": 1, "updated_at": 1},
        ).sort([("updated_at", -1), ("path", 1)]).limit(limit + 1)
        docs = await cursor.to_list(length=limit + 1)
        capped = len(docs) > limit
        return {
            "items": [{
                "project_id": doc.get("project_id"), "run_id": doc.get("run_id"), "path": doc.get("path"),
                "version": doc.get("version"), "updated_at": doc.get("updated_at"),
            } for doc in docs[:limit]],
            "limit_reached": capped,
        }
    
    async def delete_file(
        self,
        project_id: str,
        path: str,
    ) -> bool:
        """
        Soft-delete a file artifact.
        
        Returns True if file was deleted, False if not found.
        """
        if self.collection is None:
            return False

        try:
            path = workspace_path_for_store(path)
        except ValueError:
            return False

        now = datetime.utcnow()
        deleted_any = False
        for doc in await self._live_docs_matching_canonical(project_id, path):
            result = await self.collection.update_one(
                {"_id": doc["_id"], "deleted_at": None},
                {"$set": {"deleted_at": now}},
            )
            if result.modified_count > 0:
                deleted_any = True
        return deleted_any
    
    async def delete_all_files(
        self,
        project_id: str,
        run_id: Optional[str] = None,
    ) -> int:
        """
        Soft-delete all file artifacts for a project.
        
        Returns count of deleted files.
        """
        if self.collection is None:
            return 0
        
        query = {
            "project_id": project_id,
            "deleted_at": None,
        }
        if run_id:
            query["run_id"] = run_id
        
        result = await self.collection.update_many(
            query,
            {"$set": {"deleted_at": datetime.utcnow()}}
        )
        
        return result.modified_count
    
    async def count_files(self, project_id: str) -> int:
        """Count non-deleted files for a project."""
        if self.collection is None:
            return 0
        
        return await self.collection.count_documents({
            "project_id": project_id,
            "deleted_at": None,
        })
    
    async def get_total_size(self, project_id: str) -> int:
        """Get total size of all file contents for a project."""
        if self.collection is None:
            return 0
        
        # A spilled file has no inline content; its byte size lives in size_bytes.
        pipeline = [
            {"$match": {"project_id": project_id, "deleted_at": None}},
            {"$project": {"size": {"$cond": [
                {"$eq": ["$spilled", True]},
                {"$ifNull": ["$size_bytes", 0]},
                {"$strLenBytes": {"$ifNull": ["$content", ""]}},
            ]}}},
            {"$group": {"_id": None, "total": {"$sum": "$size"}}},
        ]
        
        result = await self.collection.aggregate(pipeline).to_list(length=1)
        return result[0]["total"] if result else 0
    
    async def snapshot_from_artifacts(
        self,
        project_id: str,
        artifacts: List[Dict[str, Any]],
        run_id: Optional[str] = None,
        force: bool = False,
    ) -> Dict[str, Any]:
        """
        Snapshot files from a list of artifacts (from container/repo) to DB.
        
        Called when user input is awaited (approval gates) to persist
        current file state for recovery and history display.
        
        Args:
            project_id: Project identifier
            artifacts: List of {"path": str, "content": str} dicts
            run_id: Optional run identifier
            force: Skip confirmation check for large saves
            
        Returns:
            Dict with status, saved count, and confirmation_required flag
        """
        from config.artifacts import (
            should_include_file, 
            MAX_FILES_WITHOUT_CONFIRMATION,
            MAX_FILES_HARD_LIMIT,
        )
        
        if self.collection is None or not artifacts:
            return {"status": "skipped", "saved": 0, "reason": "no_artifacts"}
        
        # Filter artifacts using centralized config
        filtered = []
        for artifact in artifacts:
            path = artifact.get("path")
            content = artifact.get("content")
            if not path or content is None:
                continue
            if should_include_file(path):
                filtered.append(artifact)
        
        # Check if confirmation is needed for large saves
        if len(filtered) > MAX_FILES_WITHOUT_CONFIRMATION and not force:
            logger.warning(
                f"Large artifact save requested: {len(filtered)} files for {project_id}. "
                f"Threshold is {MAX_FILES_WITHOUT_CONFIRMATION}. Requires confirmation."
            )
            return {
                "status": "confirmation_required",
                "saved": 0,
                "file_count": len(filtered),
                "threshold": MAX_FILES_WITHOUT_CONFIRMATION,
                "files": [a.get("path") for a in filtered[:50]],  # Preview first 50
            }
        
        # Enforce hard limit
        if len(filtered) > MAX_FILES_HARD_LIMIT:
            logger.warning(
                f"Artifact save exceeds hard limit: {len(filtered)} > {MAX_FILES_HARD_LIMIT}. "
                f"Truncating to {MAX_FILES_HARD_LIMIT} files."
            )
            filtered = filtered[:MAX_FILES_HARD_LIMIT]
        
        saved = 0
        for artifact in filtered:
            path = artifact.get("path")
            content = artifact.get("content")
            try:
                result = await self.save_file(project_id, path, content, run_id)
                if result.get("status") in {"created", "updated"}:
                    saved += 1
                else:
                    # save_file refuses some writes (e.g. an oversized file whose
                    # spill failed) by return value, not by raising.
                    logger.warning(
                        "[ARTIFACT] batch did not save %s: %s",
                        path, result.get("reason") or result.get("status"),
                    )
            except Exception as e:
                logger.warning(f"Failed to snapshot {path}: {e}")
        
        logger.info(f"Snapshotted {saved} files for project {project_id}")
        return {"status": "saved", "saved": saved}
    
    # =========================================================================
    # File Checkpoints (stamp-on-write — see save_file)
    # =========================================================================

    async def get_files_at_checkpoint(
        self,
        project_id: str,
        checkpoint_sequence: int,
        run_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """
        Get all files that existed at a specific checkpoint.
        
        Returns files where checkpoint_sequence <= target sequence.
        Used for restore operations.
        """
        if self.collection is None:
            return []
        
        query = {
            "project_id": project_id,
            "checkpoint_sequence": {"$lte": checkpoint_sequence},
            "deleted_at": None,
        }
        if run_id:
            query["run_id"] = run_id
        
        cursor = self.collection.find(query).sort("path", 1)
        docs = await cursor.to_list(length=_RESTORE_QUERY_LIMIT + 1)
        if len(docs) > _RESTORE_QUERY_LIMIT:
            logger.warning(
                "[ARTIFACT] project=%s sequence=%s — get_files_at_checkpoint "
                "capped at %d; refusing silent partial listing",
                project_id,
                checkpoint_sequence,
                _RESTORE_QUERY_LIMIT,
            )
            raise AliasScanIncomplete(
                project_id, "*", _RESTORE_QUERY_LIMIT
            )

        return [
            {
                "path": doc["path"],
                "content": doc.get("content"),
                "version": doc.get("version", 1),
                "checkpoint_sequence": doc.get("checkpoint_sequence"),
                **_spill_fields(doc),
            }
            for doc in docs
        ]
    
    @staticmethod
    def _birth_sequence(doc: Dict[str, Any]) -> int:
        """First live stamp of this path. Legacy rows without birth_sequence:
        version 1 → current stamp; version ≥ 2 → 0 so we attempt rewind
        instead of deleting a file that may have predated the checkpoint."""
        birth = doc.get("birth_sequence")
        if birth is not None:
            return int(birth)
        if (doc.get("version") or 1) <= 1:
            return int(doc.get("checkpoint_sequence") or 0)
        return 0

    @staticmethod
    def _revision_payload_bytes(rev: Dict[str, Any]) -> int:
        if rev.get("spilled"):
            return 256
        content = rev.get("content")
        if isinstance(content, str):
            return len(content.encode("utf-8", errors="replace"))
        if isinstance(content, (bytes, bytearray)):
            return len(content)
        size = rev.get("size_bytes")
        return int(size) if isinstance(size, int) and size > 0 else 0

    @classmethod
    def _trim_revisions(
        cls,
        revisions: List[Dict[str, Any]],
        *,
        new_content_bytes: int,
    ) -> List[Dict[str, Any]]:
        budget = min(
            _MAX_REVISION_PAYLOAD_BYTES,
            max(0, _MONGO_DOC_SOFT_CEILING_BYTES - max(0, int(new_content_bytes)) - 512 * 1024),
        )
        out = list(revisions)
        while out and sum(cls._revision_payload_bytes(r) for r in out) > budget:
            out.pop(0)
        while len(out) > 40:
            out.pop(0)
        return out

    async def restore_files_to_checkpoint(
        self,
        project_id: str,
        checkpoint_sequence: int,
        run_id: Optional[str] = None,
        *,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """
        Restore file state to a specific checkpoint.

        - Deletes records born strictly after the checkpoint (created-after)
        - Rewinds records born at/before the checkpoint whose stamp moved
          past it (edited-after) from `revisions`
        - When `run_id` is set: plan that run **or** unscoped, then also
          any live path-alias of a touched workspace key (other run_ids)
        - Preserves legacy `0`-stamped records (migration backfill sentinel)
        - ``dry_run=True``: plan only (no mutations) — callers probe before
          truncating messages

        Returns sandbox_ops for the caller to mirror deletes/rewinds into
        the project sandbox. If a rewind lacks a usable revision, nothing
        is mutated and status is ``incomplete``.
        """
        if self.collection is None:
            return {"status": "skipped", "reason": "not_initialized"}

        # Under atomic-claim save_file, every runtime stamp is > the user
        # message that triggered the write, so $gt is the correct boundary.
        # Hard-delete only: no reader queries soft-deleted file records.
        query: Dict[str, Any] = {
            "project_id": project_id,
            "deleted_at": None,
            "checkpoint_sequence": {"$gt": checkpoint_sequence},
        }
        if run_id:
            query["$or"] = [
                {"run_id": run_id},
                {"run_id": None},
                {"run_id": {"$exists": False}},
            ]

        cursor = self.collection.find(query)
        docs = await cursor.to_list(length=_RESTORE_QUERY_LIMIT + 1)
        if len(docs) > _RESTORE_QUERY_LIMIT:
            logger.warning(
                "[ARTIFACT] project=%s sequence=%s — restore capped at %d "
                "matching file(s); refusing silent partial restore",
                project_id,
                checkpoint_sequence,
                _RESTORE_QUERY_LIMIT,
            )
            return {
                "status": "incomplete",
                "checkpoint_sequence": checkpoint_sequence,
                "files_restored": False,
                "reason": "too_many_files_after_checkpoint",
                "failed_paths": [],
                "deleted_count": 0,
                "rewound_count": 0,
                "remaining_count": await self.count_files(project_id),
                "sandbox_ops": [],
            }

        plan_delete: List[Dict[str, Any]] = []
        plan_rewind: List[tuple] = []
        failed: List[str] = []

        def _plan_workspace_key(doc: Dict[str, Any]) -> str:
            raw = doc.get("path") or ""
            try:
                return workspace_path(raw)
            except ValueError:
                return raw

        for doc in docs:
            birth = self._birth_sequence(doc)
            # Sentinel 0 predates the coordinate fix — never treat as created-after.
            if birth == 0 and (doc.get("checkpoint_sequence") or 0) == 0:
                continue
            if birth > checkpoint_sequence:
                plan_delete.append(doc)
                continue
            revisions = list(doc.get("revisions") or [])
            eligible = [
                r
                for r in revisions
                if (r.get("checkpoint_sequence") or 0) <= checkpoint_sequence
            ]
            if not eligible:
                failed.append(doc.get("path") or "?")
                continue
            best = max(eligible, key=lambda r: r.get("checkpoint_sequence") or 0)
            plan_rewind.append((doc, best, revisions))

        # Scoped run_id omits other-run rows, but aliases share one sandbox
        # path — pull those twins into the same delete/rewind plan.
        planned_ids = {d["_id"] for d in plan_delete} | {
            d["_id"] for d, _, _ in plan_rewind
        }
        touched_keys = {
            k
            for k in (
                {_plan_workspace_key(d) for d in plan_delete}
                | {_plan_workspace_key(d) for d, _, _ in plan_rewind}
            )
            if k not in (".", "")
        }
        try:
            for key in touched_keys:
                for sib in await self._live_docs_matching_canonical(
                    project_id, key
                ):
                    if sib.get("_id") in planned_ids:
                        continue
                    birth = self._birth_sequence(sib)
                    if birth == 0 and (sib.get("checkpoint_sequence") or 0) == 0:
                        continue
                    seq = int(sib.get("checkpoint_sequence") or 0)
                    if birth <= checkpoint_sequence and seq <= checkpoint_sequence:
                        continue
                    if birth > checkpoint_sequence:
                        plan_delete.append(sib)
                        planned_ids.add(sib["_id"])
                        continue
                    revisions = list(sib.get("revisions") or [])
                    eligible = [
                        r
                        for r in revisions
                        if (r.get("checkpoint_sequence") or 0)
                        <= checkpoint_sequence
                    ]
                    if not eligible:
                        failed.append(sib.get("path") or "?")
                        continue
                    best = max(
                        eligible, key=lambda r: r.get("checkpoint_sequence") or 0
                    )
                    plan_rewind.append((sib, best, revisions))
                    planned_ids.add(sib["_id"])
        except AliasScanIncomplete:
            return {
                "status": "incomplete",
                "checkpoint_sequence": checkpoint_sequence,
                "files_restored": False,
                "reason": "too_many_live_files",
                "failed_paths": [],
                "deleted_count": 0,
                "rewound_count": 0,
                "remaining_count": await self.count_files(project_id),
                "sandbox_ops": [],
            }

        if failed:
            logger.warning(
                "[ARTIFACT] project=%s sequence=%s — cannot rewind %d file(s): %s",
                project_id,
                checkpoint_sequence,
                len(failed),
                failed[:10],
            )
            return {
                "status": "incomplete",
                "checkpoint_sequence": checkpoint_sequence,
                "files_restored": False,
                "reason": "no_revision_at_checkpoint",
                "failed_paths": failed,
                "deleted_count": 0,
                "rewound_count": 0,
                "remaining_count": await self.count_files(project_id),
                "sandbox_ops": [],
            }

        if dry_run:
            return {
                "status": "restored",
                "checkpoint_sequence": checkpoint_sequence,
                "files_restored": True,
                "dry_run": True,
                "deleted_count": len(plan_delete),
                "rewound_count": len(plan_rewind),
                "remaining_count": await self.count_files(project_id),
                "sandbox_ops": [],
            }

        sandbox_ops: List[Dict[str, Any]] = []
        delete_ids = {doc["_id"] for doc in plan_delete}
        rewind_ids = {doc["_id"] for doc, _, _ in plan_rewind}
        sandbox_keys_covered: set = set()

        def _alias_emit_key(doc: Dict[str, Any]) -> tuple:
            if run_id:
                doc_run = doc.get("run_id")
                in_scope = doc_run == run_id or doc_run is None
                return (in_scope, self._live_recency_key(doc))
            return (True, self._live_recency_key(doc))

        for doc in plan_delete:
            raw_path = doc.get("path") or ""
            try:
                key = workspace_path(raw_path)
            except ValueError:
                key = raw_path
            siblings = await self._live_docs_matching_canonical(
                project_id, key or raw_path
            )
            live_survivors = [
                s for s in siblings if s.get("_id") not in delete_ids
            ]
            await self.collection.delete_one({"_id": doc["_id"]})
            if key in (".", "") or key in sandbox_keys_covered:
                continue
            if live_survivors:
                # Any twin on plan_rewind must emit mid-checkpoint bytes —
                # do not cover the key with a fresher at-checkpoint sibling.
                if any(s.get("_id") in rewind_ids for s in live_survivors):
                    continue
                survivor = max(live_survivors, key=_alias_emit_key)
                sandbox_keys_covered.add(key)
                op = {
                    "action": "rewound",
                    "path": key,
                    "spilled": bool(survivor.get("spilled")),
                    "archive_ref_id": survivor.get("archive_ref_id"),
                }
                if not survivor.get("spilled"):
                    op["content"] = survivor.get("content")
                sandbox_ops.append(op)
                await self.collection.update_one(
                    {"_id": survivor["_id"]},
                    {"$set": {"updated_at": datetime.utcnow()}},
                )
                for sib in live_survivors:
                    if sib.get("_id") == survivor["_id"]:
                        continue
                    await self.collection.update_one(
                        {"_id": sib["_id"]},
                        {"$set": {"updated_at": datetime.min}},
                    )
            else:
                sandbox_keys_covered.add(key)
                sandbox_ops.append({"action": "deleted", "path": key or raw_path})

        plan_rewind.sort(
            key=lambda item: _alias_emit_key(item[0]), reverse=True
        )
        for doc, best, revisions in plan_rewind:
            raw_path = doc.get("path") or ""
            try:
                key = workspace_path(raw_path)
            except ValueError:
                key = raw_path
            emit = key not in (".", "") and key not in sandbox_keys_covered
            if emit:
                sandbox_keys_covered.add(key)
            kept = [
                r
                for r in revisions
                if (r.get("checkpoint_sequence") or 0) < (best.get("checkpoint_sequence") or 0)
            ]
            content_fields = {
                "content": best.get("content"),
                "spilled": bool(best.get("spilled")),
                "archive_ref_id": best.get("archive_ref_id"),
                "size_bytes": best.get("size_bytes"),
                "content_type": best.get("content_type"),
            }
            await self.collection.update_one(
                {"_id": doc["_id"]},
                {
                    "$set": {
                        **content_fields,
                        "version": best.get("version") or 1,
                        "checkpoint_sequence": best.get("checkpoint_sequence"),
                        "run_id": best.get("run_id"),
                        "revisions": kept,
                        "updated_at": (
                            datetime.utcnow()
                            if emit
                            else (doc.get("updated_at") or datetime.min)
                        ),
                    }
                },
            )
            if not emit:
                continue
            op: Dict[str, Any] = {
                "action": "rewound",
                "path": key,
                "spilled": bool(best.get("spilled")),
                "archive_ref_id": best.get("archive_ref_id"),
            }
            if not best.get("spilled"):
                op["content"] = best.get("content")
            sandbox_ops.append(op)
            # Rewound seq can be lower than an at-checkpoint twin; demote
            # other live spellings so get_file matches the sandbox emit.
            for sib in await self._live_docs_matching_canonical(
                project_id, key
            ):
                if sib.get("_id") == doc["_id"]:
                    continue
                await self.collection.update_one(
                    {"_id": sib["_id"]},
                    {"$set": {"updated_at": datetime.min}},
                )

        remaining = await self.count_files(project_id)
        logger.info(
            "[ARTIFACT] Restored files to checkpoint: project=%s sequence=%s "
            "deleted=%s rewound=%s remaining=%s",
            project_id,
            checkpoint_sequence,
            len(plan_delete),
            len(plan_rewind),
            remaining,
        )

        return {
            "status": "restored",
            "checkpoint_sequence": checkpoint_sequence,
            "files_restored": True,
            "deleted_count": len(plan_delete),
            "rewound_count": len(plan_rewind),
            "remaining_count": remaining,
            "sandbox_ops": sandbox_ops,
        }
