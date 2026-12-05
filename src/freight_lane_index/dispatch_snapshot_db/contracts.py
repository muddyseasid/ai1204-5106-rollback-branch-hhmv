"""Public contracts for M7 dispatch_snapshot_db."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class ReplayLedgerTotals:
    """Cumulative event and shift ledger inputs for conservation verification."""

    total_events_received: int = 0
    accepted_delta_count: int = 0
    rejected_event_count: int = 0
    unique_baseline_plus_accepted: int = 0
    expected_halted_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ConservationCheckResult:
    """Result of checking shift count, tonnage, volume, and dual-index parity."""

    generation_id: int
    wal_shift_count: int
    segment_shift_count: int
    posting_shift_count: int
    vector_shift_count: int
    wal_remaining_tons: float
    segment_remaining_tons: float
    wal_remaining_cbm: float
    segment_remaining_cbm: float
    tombstone_count: int
    event_accounting_ok: bool
    index_parity_ok: bool
    capacity_conservation_ok: bool
    conservation_ok: bool
    discrepancies: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class GhostRouteAuditResult:
    """Verification that zero tombstoned or weather-halted shifts leak into live retrieval."""

    generation_id: int
    checked_tombstone_ids: list[str]
    probed_od_pairs: list[str]
    segment_ghost_ids: list[str]
    matcher_ghost_ids: list[str]
    ghost_count: int
    zero_ghosts_ok: bool

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class AuditSnapshotRecord:
    """Complete signed-digest audit snapshot persisted to WAL and exported atomically as JSON."""

    audit_id: str
    generation_id: int
    policy_digest: str
    segment_checksum: str
    conservation: ConservationCheckResult
    ghost_audit: GhostRouteAuditResult
    conservation_ok: bool
    ghost_count: int
    export_path: str
    manifest_sha256: str
    created_at: str
    halt_receipt_ids: list[str] = field(default_factory=list)
    verified_halt_receipt_count: int = 0
    rejected_halt_receipt_count: int = 0
    rejected_halt_receipts: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "audit_id": self.audit_id,
            "generation_id": self.generation_id,
            "policy_digest": self.policy_digest,
            "segment_checksum": self.segment_checksum,
            "conservation": self.conservation.to_dict(),
            "ghost_audit": self.ghost_audit.to_dict(),
            "conservation_ok": self.conservation_ok,
            "ghost_count": self.ghost_count,
            "export_path": self.export_path,
            "manifest_sha256": self.manifest_sha256,
            "created_at": self.created_at,
            "halt_receipt_ids": list(self.halt_receipt_ids),
            "verified_halt_receipt_count": self.verified_halt_receipt_count,
            "rejected_halt_receipt_count": self.rejected_halt_receipt_count,
            "rejected_halt_receipts": [dict(item) for item in self.rejected_halt_receipts],
        }
