"""Public contracts for M6 orphan_route_pruner."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class ShiftTombstone:
    """Tombstone record marking a halted or cancelled shift for exclusion and compaction."""

    generation_id: int
    shift_id: str
    corridor_code: str
    reason: str
    alert_id: str
    tombstoned_at: str = ""
    compacted: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> ShiftTombstone:
        return cls(
            generation_id=int(row["generation_id"]),
            shift_id=str(row["shift_id"]),
            corridor_code=str(row["corridor_code"]),
            reason=str(row["reason"]),
            alert_id=str(row["alert_id"]),
            tombstoned_at=str(row.get("tombstoned_at", "")),
            compacted=bool(row.get("compacted", False)),
        )


@dataclass(frozen=True)
class OrphanScanResult:
    """Diagnostic report of dangling posting/vector references found in a dual-mode segment."""

    generation_id: int
    tombstoned_in_postings: list[str] = field(default_factory=list)
    missing_from_catalog: list[str] = field(default_factory=list)
    expired_shift_ids: list[str] = field(default_factory=list)
    dangling_vector_ids: list[str] = field(default_factory=list)
    dead_ratio: float = 0.0
    compaction_recommended: bool = False

    @property
    def total_orphans(self) -> int:
        unique = set(self.tombstoned_in_postings)
        unique.update(self.missing_from_catalog)
        unique.update(self.expired_shift_ids)
        unique.update(self.dangling_vector_ids)
        return len(unique)

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["total_orphans"] = self.total_orphans
        return payload


@dataclass(frozen=True)
class CompactionReport:
    """Outcome of pruning orphan shifts and compacting obsolete dual-mode index segments."""

    generation_id: int
    pruned_shift_ids: list[str]
    compacted_tombstones: int
    deleted_obsolete_segments: int
    remaining_active_shifts: int
    dead_ratio_before: float
    dead_ratio_after: float
    new_segment_checksum: str
    protected_generations: list[int] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
