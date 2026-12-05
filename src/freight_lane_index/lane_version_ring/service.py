"""Public service facade for M3 lane_version_ring."""

from __future__ import annotations

from typing import Any

from freight_lane_index.core.lane_wal_repo import GenerationConflictError, LaneWalRepository
from freight_lane_index.lane_version_ring.contracts import (
    GenerationCommitResult,
    GenerationManifest,
    GenerationRingPointer,
    RollbackResult,
)
from freight_lane_index.lane_version_ring.ring_ledger import GenerationRingLedger
from freight_lane_index.waybill_stream_buf.contracts import ShiftRecord


class LaneVersionRingService:
    """Service managing WAL active lane generation pointers, atomic publishing, and rollback."""

    def __init__(self, repo: LaneWalRepository, max_ring_generations: int = 16) -> None:
        self._repo = repo
        self._ledger = GenerationRingLedger(repo=repo, max_ring_generations=max_ring_generations)

    def get_active_pointer(self) -> GenerationRingPointer:
        return self._ledger.current_pointer()

    def get_active_shifts(self) -> tuple[int, list[ShiftRecord]]:
        return self._ledger.load_active_shifts()

    def get_shifts_for_generation(self, generation_id: int) -> list[ShiftRecord]:
        return self._ledger.load_generation_shifts(generation_id)

    def load_all_committed_shifts(self) -> list[ShiftRecord]:
        """Return all shift snapshots committed across the generation ring."""
        return self._ledger.load_all_committed_shifts()

    def stage_new_generation(
        self,
        parent_generation: int,
        shifts: list[ShiftRecord],
        policy_digest: str,
        tombstones: list[dict[str, Any]] | None = None,
        segment_checksum: str = "",
        notes: str = "",
    ) -> GenerationManifest:
        return self._ledger.stage_generation(
            parent_generation=parent_generation,
            shifts=shifts,
            policy_digest=policy_digest,
            tombstones=tombstones,
            segment_checksum=segment_checksum,
            notes=notes,
        )

    def publish_with_cas(
        self,
        expected_generation: int,
        shifts: list[ShiftRecord],
        policy_digest: str,
        reason: str,
        tombstones: list[dict[str, Any]] | None = None,
        segment_checksum: str = "",
    ) -> GenerationCommitResult:
        """Stage a generation snapshot and atomically switch the ring pointer with CAS."""
        current_ptr = self._ledger.current_pointer()
        if current_ptr.active_generation != expected_generation:
            raise GenerationConflictError(
                expected_generation=expected_generation,
                actual_generation=current_ptr.active_generation,
            )
        staged = self._ledger.stage_generation(
            parent_generation=expected_generation,
            shifts=shifts,
            policy_digest=policy_digest,
            tombstones=tombstones,
            segment_checksum=segment_checksum,
            notes=reason,
        )
        return self._ledger.promote_generation_cas(
            expected_generation=expected_generation,
            staged_generation=staged.generation_id,
            policy_digest=policy_digest,
            reason=reason,
        )

    def promote_staged_generation(
        self,
        expected_generation: int,
        staged_generation: int,
        policy_digest: str,
        reason: str,
    ) -> GenerationCommitResult:
        return self._ledger.promote_generation_cas(
            expected_generation=expected_generation,
            staged_generation=staged_generation,
            policy_digest=policy_digest,
            reason=reason,
        )

    def rollback_to_generation(
        self,
        expected_generation: int,
        target_generation: int,
        reason: str,
    ) -> RollbackResult:
        return self._ledger.rollback_generation_cas(
            expected_generation=expected_generation,
            target_generation=target_generation,
            reason=reason,
        )

    def find_rollback_candidate(self, current_generation: int) -> GenerationManifest | None:
        return self._ledger.find_latest_rollback_candidate(current_generation)

    def list_history(self, limit: int = 16) -> list[GenerationManifest]:
        return self._ledger.list_ring_history(limit=limit)

    def get_protected_generations(self) -> set[int]:
        return self._ledger.protected_generation_ids()

    def wal_journal_mode(self) -> str:
        return self._repo.journal_mode()
