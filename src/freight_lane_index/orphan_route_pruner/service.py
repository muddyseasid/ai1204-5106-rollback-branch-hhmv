"""Public service facade for M6 orphan_route_pruner."""

from __future__ import annotations

from freight_lane_index.core.lane_wal_repo import LaneWalRepository, utc_now_iso
from freight_lane_index.corridor_dual_index.contracts import DualIndexSegment
from freight_lane_index.orphan_route_pruner.contracts import (
    CompactionReport,
    OrphanScanResult,
    ShiftTombstone,
)
from freight_lane_index.orphan_route_pruner.tombstone_compactor import (
    compact_segment_without_orphans,
    scan_segment_orphans,
)


class OrphanRoutePrunerService:
    """Service managing shift tombstones, orphan pruning, and obsolete segment compaction."""

    def __init__(self, repo: LaneWalRepository, compaction_dead_ratio: float = 0.25) -> None:
        self._repo = repo
        self._compaction_dead_ratio = compaction_dead_ratio

    def register_tombstones(
        self,
        generation_id: int,
        shift_ids: list[str],
        corridor_code: str,
        reason: str,
        alert_id: str,
    ) -> list[ShiftTombstone]:
        """Persist tombstones for halted/cancelled shifts into SQLite WAL."""
        now = utc_now_iso()
        records = [
            {
                "generation_id": generation_id,
                "shift_id": sid,
                "corridor_code": corridor_code,
                "reason": reason,
                "alert_id": alert_id,
                "tombstoned_at": now,
                "compacted": False,
            }
            for sid in sorted(set(shift_ids))
        ]
        self._repo.save_tombstones(generation_id, records)
        return [ShiftTombstone.from_row(item) for item in records]

    def get_tombstones(self, generation_id: int) -> list[ShiftTombstone]:
        rows = self._repo.get_tombstones(generation_id)
        return [ShiftTombstone.from_row(r) for r in rows]

    def get_tombstoned_shift_ids(self, generation_id: int) -> set[str]:
        return {t.shift_id for t in self.get_tombstones(generation_id)}

    def scan_orphans(
        self,
        segment: DualIndexSegment,
        now_epoch_min: int | None = None,
    ) -> OrphanScanResult:
        """Inspect a materialized dual-mode segment for tombstoned, dangling, or expired shifts."""
        tomb_ids = self.get_tombstoned_shift_ids(segment.generation_id)
        return scan_segment_orphans(
            segment=segment,
            tombstoned_ids=tomb_ids,
            now_epoch_min=now_epoch_min,
            compaction_dead_ratio=self._compaction_dead_ratio,
        )

    def prune_and_compact(
        self,
        segment: DualIndexSegment,
        protected_generations: set[int],
        now_epoch_min: int | None = None,
        persist_segment: bool = True,
    ) -> tuple[DualIndexSegment, CompactionReport]:
        """Prune tombstoned/dangling/expired shifts and delete obsolete non-protected WAL segments."""
        tomb_ids = self.get_tombstoned_shift_ids(segment.generation_id)
        scan_before = scan_segment_orphans(
            segment=segment,
            tombstoned_ids=tomb_ids,
            now_epoch_min=now_epoch_min,
            compaction_dead_ratio=self._compaction_dead_ratio,
        )
        drop_ids = (
            set(scan_before.tombstoned_in_postings)
            | set(scan_before.missing_from_catalog)
            | set(scan_before.expired_shift_ids)
            | set(scan_before.dangling_vector_ids)
            | tomb_ids
        )
        compacted_seg, pruned_ids = compact_segment_without_orphans(
            segment=segment,
            drop_shift_ids=drop_ids,
            tombstoned_ids=tomb_ids,
        )
        compacted_count = self._repo.mark_tombstones_compacted(
            segment.generation_id,
            sorted(tomb_ids),
        )
        if persist_segment:
            posting_count = sum(len(v) for v in compacted_seg.od_postings.values())
            self._repo.save_index_segment(
                generation_id=compacted_seg.generation_id,
                policy_digest=compacted_seg.policy_digest,
                segment_checksum=compacted_seg.segment_checksum,
                posting_count=posting_count,
                vector_count=len(compacted_seg.route_vectors),
                dead_count=0,
                segment_payload=compacted_seg.to_dict(),
            )
        safe_protected = set(protected_generations) | {segment.generation_id, 0}
        deleted_segments = self._repo.delete_obsolete_segments(safe_protected)
        scan_after = scan_segment_orphans(
            segment=compacted_seg,
            tombstoned_ids=tomb_ids,
            now_epoch_min=now_epoch_min,
            compaction_dead_ratio=self._compaction_dead_ratio,
        )
        report = CompactionReport(
            generation_id=compacted_seg.generation_id,
            pruned_shift_ids=pruned_ids,
            compacted_tombstones=compacted_count,
            deleted_obsolete_segments=deleted_segments,
            remaining_active_shifts=compacted_seg.total_active_shifts,
            dead_ratio_before=scan_before.dead_ratio,
            dead_ratio_after=scan_after.dead_ratio,
            new_segment_checksum=compacted_seg.segment_checksum,
            protected_generations=sorted(safe_protected),
        )
        return compacted_seg, report
