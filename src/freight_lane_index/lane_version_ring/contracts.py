"""Public contracts for M3 lane_version_ring."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class GenerationRingPointer:
    """Snapshot of the active generation pointer stored in SQLite WAL."""

    active_generation: int
    previous_generation: int
    policy_digest: str
    reason: str
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> GenerationRingPointer:
        return cls(
            active_generation=int(row.get("active_generation", 0)),
            previous_generation=int(row.get("previous_generation", 0)),
            policy_digest=str(row.get("policy_digest", "")),
            reason=str(row.get("reason", "")),
            updated_at=str(row.get("updated_at", "")),
        )


@dataclass(frozen=True)
class GenerationManifest:
    """Metadata describing an immutable trunk-line shift generation in the ring."""

    generation_id: int
    parent_generation: int
    status: str
    policy_digest: str
    shift_count: int
    tombstone_count: int
    segment_checksum: str
    created_at: str
    notes: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> GenerationManifest:
        return cls(
            generation_id=int(row["generation_id"]),
            parent_generation=int(row["parent_generation"]),
            status=str(row["status"]),
            policy_digest=str(row["policy_digest"]),
            shift_count=int(row["shift_count"]),
            tombstone_count=int(row["tombstone_count"]),
            segment_checksum=str(row["segment_checksum"]),
            created_at=str(row["created_at"]),
            notes=str(row["notes"]),
        )


@dataclass(frozen=True)
class GenerationCommitResult:
    """Result returned after staging and CAS-switching a new active generation."""

    generation_id: int
    previous_generation: int
    shift_count: int
    tombstone_count: int
    policy_digest: str
    segment_checksum: str
    reason: str
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RollbackResult:
    """Outcome of rolling back the active pointer to a prior verified generation."""

    from_generation: int
    to_generation: int
    restored_shift_count: int
    reason: str
    updated_at: str
    protected_ring_ids: list[int] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
