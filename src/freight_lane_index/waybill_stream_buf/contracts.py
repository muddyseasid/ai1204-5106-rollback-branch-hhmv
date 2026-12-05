"""Public contracts for M1 waybill_stream_buf."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

VALID_SERVICE_TIERS: frozenset[str] = frozenset({
    "express_trunk",
    "trunk_direct",
    "hub_relay",
    "cold_chain_express",
})

VALID_SHIFT_STATUSES: frozenset[str] = frozenset({
    "ACTIVE",
    "HALTED",
    "CANCELLED",
    "COMPLETED",
})


@dataclass(frozen=True)
class ShiftDeltaEvent:
    """Raw incoming telemetry/dispatch event describing a trunk shift capacity update."""

    event_id: str
    shift_id: str
    revision_seq: int
    origin_city: str
    dest_city: str
    hub_city: str
    corridor_code: str
    vehicle_bay: str
    depart_epoch_min: int
    arrive_epoch_min: int
    capacity_tons: float
    remaining_tons: float
    capacity_cbm: float
    remaining_cbm: float
    on_time_rate: float
    rate_per_ton: float
    service_tier: str
    cold_chain: bool = False
    hazmat_certified: bool = False
    status: str = "ACTIVE"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ShiftRecord:
    """Validated canonical trunk-line shift record ready for dual-mode indexing."""

    shift_id: str
    revision_seq: int
    origin_city: str
    dest_city: str
    hub_city: str
    corridor_code: str
    vehicle_bay: str
    depart_epoch_min: int
    arrive_epoch_min: int
    capacity_tons: float
    remaining_tons: float
    capacity_cbm: float
    remaining_cbm: float
    on_time_rate: float
    rate_per_ton: float
    service_tier: str
    cold_chain: bool
    hazmat_certified: bool
    status: str
    source_event_id: str

    @property
    def transit_minutes(self) -> int:
        return self.arrive_epoch_min - self.depart_epoch_min

    @property
    def corridor_pair(self) -> tuple[str, str]:
        return (self.origin_city, self.dest_city)

    @property
    def weight_slack_ratio(self) -> float:
        if self.capacity_tons <= 0.0:
            return 0.0
        return max(0.0, min(1.0, self.remaining_tons / self.capacity_tons))

    @property
    def volume_slack_ratio(self) -> float:
        if self.capacity_cbm <= 0.0:
            return 0.0
        return max(0.0, min(1.0, self.remaining_cbm / self.capacity_cbm))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ShiftRecord:
        return cls(
            shift_id=str(data["shift_id"]),
            revision_seq=int(data["revision_seq"]),
            origin_city=str(data["origin_city"]),
            dest_city=str(data["dest_city"]),
            hub_city=str(data["hub_city"]),
            corridor_code=str(data["corridor_code"]),
            vehicle_bay=str(data["vehicle_bay"]),
            depart_epoch_min=int(data["depart_epoch_min"]),
            arrive_epoch_min=int(data["arrive_epoch_min"]),
            capacity_tons=float(data["capacity_tons"]),
            remaining_tons=float(data["remaining_tons"]),
            capacity_cbm=float(data["capacity_cbm"]),
            remaining_cbm=float(data["remaining_cbm"]),
            on_time_rate=float(data["on_time_rate"]),
            rate_per_ton=float(data["rate_per_ton"]),
            service_tier=str(data["service_tier"]),
            cold_chain=bool(data["cold_chain"]),
            hazmat_certified=bool(data["hazmat_certified"]),
            status=str(data["status"]),
            source_event_id=str(data.get("source_event_id", "")),
        )


@dataclass(frozen=True)
class RejectedShiftEvent:
    """Quarantined shift event carrying a deterministic rejection reason code."""

    event_id: str
    shift_id: str
    reason_code: str
    detail: str
    raw_revision_seq: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class BatchIngestReport:
    """Structured outcome of validating and deduplicating an incoming shift change stream."""

    batch_id: str
    total_received: int
    accepted_records: list[ShiftRecord] = field(default_factory=list)
    rejected_events: list[RejectedShiftEvent] = field(default_factory=list)
    duplicate_event_ids: list[str] = field(default_factory=list)
    stale_revision_events: list[str] = field(default_factory=list)
    schedule_conflicts: list[dict[str, Any]] = field(default_factory=list)

    @property
    def accepted_count(self) -> int:
        return len(self.accepted_records)

    @property
    def rejected_count(self) -> int:
        return len(self.rejected_events)

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "total_received": self.total_received,
            "accepted_count": len(self.accepted_records),
            "rejected_count": len(self.rejected_events),
            "duplicate_count": len(self.duplicate_event_ids),
            "stale_revision_count": len(self.stale_revision_events),
            "schedule_conflict_count": len(self.schedule_conflicts),
            "rejected_events": [r.to_dict() for r in self.rejected_events],
            "schedule_conflicts": list(self.schedule_conflicts),
        }
