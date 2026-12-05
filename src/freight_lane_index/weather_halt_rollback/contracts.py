"""Public contracts for M5 weather_halt_rollback."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

VALID_SEVERITIES: frozenset[str] = frozenset({"YELLOW", "ORANGE", "RED", "BLACK"})


@dataclass(frozen=True)
class WeatherClosureNotice:
    """Highway closure or severe weather halt notice affecting trunk corridors."""

    alert_id: str
    corridor_code: str
    origin_city: str
    dest_city: str
    weather_type: str
    severity: str
    issued_by: str
    effective_from_min: int
    effective_until_min: int
    reason: str
    force_full_rollback: bool = False
    rollback_target_generation: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> WeatherClosureNotice:
        target = data.get("rollback_target_generation")
        return cls(
            alert_id=str(data["alert_id"]).strip(),
            corridor_code=str(data.get("corridor_code", "")).strip().upper(),
            origin_city=str(data.get("origin_city", "")).strip().upper(),
            dest_city=str(data.get("dest_city", "")).strip().upper(),
            weather_type=str(data.get("weather_type", "SEVERE_WEATHER")).strip().upper(),
            severity=str(data.get("severity", "RED")).strip().upper(),
            issued_by=str(data.get("issued_by", "highway-control")).strip(),
            effective_from_min=int(data.get("effective_from_min", 0)),
            effective_until_min=int(data.get("effective_until_min", 10_000_000)),
            reason=str(data.get("reason", "highway closure")).strip(),
            force_full_rollback=bool(data.get("force_full_rollback", False)),
            rollback_target_generation=int(target) if target is not None else None,
        )


@dataclass(frozen=True)
class HaltImpactAssessment:
    """Blast-radius estimate before executing emergency corridor halt or generation rollback."""

    alert_id: str
    active_generation: int
    total_active_shifts: int
    affected_shift_ids: list[str]
    affected_corridors: list[str]
    cancelled_tons: float
    cancelled_cbm: float
    affected_ratio: float
    recommended_action: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class HaltRollbackReceipt:
    """HMAC-signed receipt proving atomic cancellation and generation pointer transition."""

    receipt_id: str
    alert_id: str
    corridor_code: str
    weather_type: str
    severity: str
    action_mode: str
    from_generation: int
    to_generation: int
    cancelled_shift_ids: list[str]
    surviving_shift_count: int
    cancelled_tons: float
    cancelled_cbm: float
    tombstone_count: int
    reason: str
    issued_at: str
    signature_hex: str
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> HaltRollbackReceipt:
        return cls(
            receipt_id=str(data["receipt_id"]),
            alert_id=str(data["alert_id"]),
            corridor_code=str(data["corridor_code"]),
            weather_type=str(data.get("weather_type", "")),
            severity=str(data.get("severity", "")),
            action_mode=str(data["action_mode"]),
            from_generation=int(data["from_generation"]),
            to_generation=int(data["to_generation"]),
            cancelled_shift_ids=list(data.get("cancelled_shift_ids", [])),
            surviving_shift_count=int(data.get("surviving_shift_count", 0)),
            cancelled_tons=float(data.get("cancelled_tons", 0.0)),
            cancelled_cbm=float(data.get("cancelled_cbm", 0.0)),
            tombstone_count=int(data.get("tombstone_count", 0)),
            reason=str(data.get("reason", "")),
            issued_at=str(data.get("issued_at", "")),
            signature_hex=str(data.get("signature_hex", "")),
            details=dict(data.get("details", {})),
        )
