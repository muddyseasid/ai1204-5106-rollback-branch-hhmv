"""Core ring ledger managing WAL-backed generation staging, CAS pointer swaps, and rollbacks."""

from __future__ import annotations

from typing import Any

from freight_lane_index.core.lane_wal_repo import (
    GenerationConflictError,
    LaneWalRepository,
    canonical_sha256,
)
from freight_lane_index.lane_version_ring.contracts import (
    GenerationCommitResult,
    GenerationManifest,
    GenerationRingPointer,
    RollbackResult,
)
from freight_lane_index.waybill_stream_buf.contracts import ShiftRecord


class GenerationRingLedger:
    """Optimistic-CAS generation pointer ring backed by SQLite WAL."""

    def __init__(self, repo: LaneWalRepository, max_ring_generations: int = 16) -> None:
        if max_ring_generations < 2:
            raise ValueError("max_ring_generations must be >= 2 to guarantee rollback capability")
        self._repo = repo
        self._max_ring_generations = max_ring_generations

    def current_pointer(self) -> GenerationRingPointer:
        return GenerationRingPointer.from_row(self._repo.get_pointer())

    def load_generation_shifts(self, generation_id: int) -> list[ShiftRecord]:
        raw_rows = self._repo.get_generation_shifts(generation_id)
        return [ShiftRecord.from_dict(item) for item in raw_rows]

    def load_all_committed_shifts(self) -> list[ShiftRecord]:
        """Load canonical ShiftRecords persisted in every immutable generation."""
        return [
            ShiftRecord.from_dict(item["payload"])
            for item in self._repo.list_all_generation_shift_payloads()
        ]

    def load_active_shifts(self) -> tuple[int, list[ShiftRecord]]:
        ptr = self.current_pointer()
        return ptr.active_generation, self.load_generation_shifts(ptr.active_generation)

    def stage_generation(
        self,
        parent_generation: int,
        shifts: list[ShiftRecord],
        policy_digest: str,
        tombstones: list[dict[str, Any]] | None = None,
        segment_checksum: str = "",
        notes: str = "",
    ) -> GenerationManifest:
        """Persist an immutable generation snapshot in STAGED state before CAS promotion."""
        next_gen = self._repo.next_generation_id()
        ordered_shifts = sorted(shifts, key=lambda rec: rec.shift_id)
        serialized_shifts = [rec.to_dict() for rec in ordered_shifts]
        tomb_list = list(tombstones or [])
        computed_checksum = segment_checksum or canonical_sha256({
            "generation_id": next_gen,
            "policy_digest": policy_digest,
            "shift_ids": [rec.shift_id for rec in ordered_shifts],
            "revisions": [rec.revision_seq for rec in ordered_shifts],
            "tombstones": sorted(t["shift_id"] for t in tomb_list),
        })
        self._repo.write_generation_snapshot(
            generation_id=next_gen,
            parent_generation=parent_generation,
            status="STAGED",
            policy_digest=policy_digest,
            shifts=serialized_shifts,
            tombstones=tomb_list,
            segment_checksum=computed_checksum,
            notes=notes or f"staged from parent={parent_generation}",
        )
        manifest_row = self._repo.get_generation(next_gen)
        assert manifest_row is not None
        return GenerationManifest.from_row(manifest_row)

    def promote_generation_cas(
        self,
        expected_generation: int,
        staged_generation: int,
        policy_digest: str,
        reason: str,
    ) -> GenerationCommitResult:
        """Atomically switch active generation pointer if current pointer equals expected_generation."""
        target_row = self._repo.get_generation(staged_generation)
        if target_row is None:
            raise ValueError(f"Staged generation {staged_generation} not found")
        if staged_generation <= 0:
            raise ValueError("Cannot promote bootstrap generation 0 via publish CAS")

        updated_ptr = self._repo.compare_and_swap_active_generation(
            expected_generation=expected_generation,
            target_generation=staged_generation,
            reason=reason,
            policy_digest=policy_digest,
            target_status="ACTIVE",
        )
        manifest_row = self._repo.get_generation(staged_generation)
        assert manifest_row is not None
        return GenerationCommitResult(
            generation_id=int(updated_ptr["active_generation"]),
            previous_generation=int(updated_ptr["previous_generation"]),
            shift_count=int(manifest_row["shift_count"]),
            tombstone_count=int(manifest_row["tombstone_count"]),
            policy_digest=str(updated_ptr["policy_digest"]),
            segment_checksum=str(manifest_row["segment_checksum"]),
            reason=reason,
            updated_at=str(updated_ptr["updated_at"]),
        )

    def rollback_generation_cas(
        self,
        expected_generation: int,
        target_generation: int,
        reason: str,
    ) -> RollbackResult:
        """Atomically roll back active pointer to a verified prior generation using CAS."""
        if target_generation < 0:
            raise ValueError("target_generation cannot be negative")
        if target_generation == expected_generation:
            raise ValueError(f"Rollback target {target_generation} matches expected active generation")
        target_row = self._repo.get_generation(target_generation)
        if target_row is None:
            raise ValueError(f"Rollback target generation {target_generation} does not exist")

        current_ptr = self.current_pointer()
        if current_ptr.active_generation != expected_generation:
            raise GenerationConflictError(
                expected_generation=expected_generation,
                actual_generation=current_ptr.active_generation,
                message=(
                    f"Rollback CAS rejected: expected active={expected_generation}, "
                    f"actual={current_ptr.active_generation}"
                ),
            )

        updated_ptr = self._repo.compare_and_swap_active_generation(
            expected_generation=expected_generation,
            target_generation=target_generation,
            reason=reason,
            policy_digest=str(target_row["policy_digest"]),
            target_status="ROLLED_BACK_ACTIVE",
        )
        protected = self.protected_generation_ids()
        return RollbackResult(
            from_generation=expected_generation,
            to_generation=target_generation,
            restored_shift_count=int(target_row["shift_count"]),
            reason=reason,
            updated_at=str(updated_ptr["updated_at"]),
            protected_ring_ids=sorted(protected),
        )

    def find_latest_rollback_candidate(self, current_generation: int) -> GenerationManifest | None:
        """Find the most recent healthy prior generation in the ring suitable for rollback."""
        manifests = self.list_ring_history(limit=self._max_ring_generations + 4)
        for manifest in manifests:
            if manifest.generation_id >= current_generation:
                continue
            if manifest.generation_id > 0 and manifest.shift_count > 0:
                return manifest
        return None

    def list_ring_history(self, limit: int | None = None) -> list[GenerationManifest]:
        cap = limit if limit is not None else self._max_ring_generations
        rows = self._repo.list_generations(limit=cap)
        return [GenerationManifest.from_row(r) for r in rows]

    def protected_generation_ids(self) -> set[int]:
        """Return generation IDs protected by the ring retention window (active, previous, recent ring)."""
        ptr = self.current_pointer()
        protected = {0, ptr.active_generation, ptr.previous_generation}
        recent = self.list_ring_history(limit=min(4, self._max_ring_generations))
        for manifest in recent:
            protected.add(manifest.generation_id)
        return protected
