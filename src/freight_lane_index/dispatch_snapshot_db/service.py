"""Public service facade for M7 dispatch_snapshot_db."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable

from freight_lane_index.core.lane_wal_repo import (
    LaneWalRepository,
    atomic_write_json,
    canonical_sha256,
    utc_now_iso,
)
from freight_lane_index.corridor_dual_index.service import CorridorDualIndexService
from freight_lane_index.dispatch_snapshot_db.conservation_auditor import (
    audit_zero_ghost_routes,
    verify_generation_conservation,
)
from freight_lane_index.dispatch_snapshot_db.contracts import (
    AuditSnapshotRecord,
    ReplayLedgerTotals,
)
from freight_lane_index.lane_version_ring.service import LaneVersionRingService
from freight_lane_index.orphan_route_pruner.service import OrphanRoutePrunerService
from freight_lane_index.route_matcher_core.service import RouteMatcherService


class DispatchSnapshotDbService:
    """Service running replay conservation audits, ghost-route probes, and atomic JSON exports."""

    def __init__(
        self,
        repo: LaneWalRepository,
        ring_service: LaneVersionRingService,
        index_service: CorridorDualIndexService,
        matcher_service: RouteMatcherService,
        pruner_service: OrphanRoutePrunerService,
        receipt_verifier: Callable[[dict[str, Any]], bool] | None = None,
    ) -> None:
        self._repo = repo
        self._ring = ring_service
        self._index = index_service
        self._matcher = matcher_service
        self._pruner = pruner_service
        self._receipt_verifier = receipt_verifier

    def _classify_halt_receipts(
        self, receipts: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Split stored receipts into signature-verified and forged/invalid sets.

        Receipts whose HMAC-SHA256 verification fails (including forged receipts
        with a bogus signature) are never trusted for tombstone enrichment and
        are not embedded in the audit report; they are recorded separately as
        rejected security events.
        """
        verified: list[dict[str, Any]] = []
        rejected: list[dict[str, Any]] = []
        for receipt in receipts:
            is_valid = True
            if self._receipt_verifier is not None:
                try:
                    is_valid = bool(self._receipt_verifier(receipt))
                except Exception:  # noqa: BLE001 - any verification failure means untrusted
                    is_valid = False
            if is_valid:
                verified.append(receipt)
            else:
                rejected.append(
                    {
                        "receipt_id": receipt.get("receipt_id"),
                        "alert_id": receipt.get("alert_id"),
                        "corridor_code": receipt.get("corridor_code"),
                        "action_mode": receipt.get("action_mode"),
                        "from_generation": receipt.get("from_generation"),
                        "to_generation": receipt.get("to_generation"),
                        "signature_hex": str(receipt.get("signature_hex", ""))[:16],
                        "reason": "HALT_RECEIPT_SIGNATURE_VERIFICATION_FAILED",
                    }
                )
        return verified, rejected

    def audit_and_export(
        self,
        export_path: str | Path | None = None,
        ledger: ReplayLedgerTotals | None = None,
        extra_probe_pairs: list[tuple[str, str]] | None = None,
    ) -> AuditSnapshotRecord:
        """Audit the active generation for conservation and zero ghosts, then atomically export JSON."""
        active_gen, wal_shifts = self._ring.get_active_shifts()
        tomb_ids = self._pruner.get_tombstoned_shift_ids(active_gen)
        stored_receipts = self._repo.list_halt_receipts(limit=50)
        receipts, rejected_receipts = self._classify_halt_receipts(stored_receipts)
        for rcpt in receipts:
            if int(rcpt.get("to_generation", -1)) == active_gen:
                tomb_ids.update(rcpt.get("cancelled_shift_ids", []))

        segment = self._index.materialize_segment(
            generation_id=active_gen,
            shifts=wal_shifts,
            tombstoned_shift_ids=tomb_ids,
            persist=True,
        )
        conservation = verify_generation_conservation(
            generation_id=active_gen,
            wal_shifts=wal_shifts,
            segment=segment,
            tombstone_ids=tomb_ids,
            ledger=ledger,
        )

        probe_pairs: list[tuple[str, str]] = list(extra_probe_pairs or [])
        for od_key in segment.od_postings:
            if "->" in od_key:
                origin, dest = od_key.split("->", 1)
                probe_pairs.append((origin, dest))
        for rec in wal_shifts:
            probe_pairs.append((rec.origin_city, rec.dest_city))

        ghost_audit = audit_zero_ghost_routes(
            generation_id=active_gen,
            segment=segment,
            tombstone_ids=tomb_ids,
            matcher_service=self._matcher,
            probe_od_pairs=probe_pairs,
        )

        created_at = utc_now_iso()
        receipt_ids = [str(r["receipt_id"]) for r in receipts]
        audit_id = "aud-" + canonical_sha256({
            "generation_id": active_gen,
            "segment_checksum": segment.segment_checksum,
            "created_at": created_at,
            "ghost_count": ghost_audit.ghost_count,
        })[:14]

        snapshot_payload: dict[str, Any] = {
            "audit_id": audit_id,
            "generation_id": active_gen,
            "policy_digest": segment.policy_digest,
            "segment_checksum": segment.segment_checksum,
            "created_at": created_at,
            "active_shifts": [rec.to_dict() for rec in wal_shifts if rec.shift_id not in tomb_ids],
            "tombstoned_shift_ids": sorted(tomb_ids),
            "halt_receipts": receipts,
            "verified_halt_receipt_count": len(receipts),
            "rejected_halt_receipt_count": len(rejected_receipts),
            "rejected_halt_receipts": rejected_receipts,
            "conservation": conservation.to_dict(),
            "ghost_audit": ghost_audit.to_dict(),
        }

        resolved_export = ""
        if export_path is not None:
            dest = Path(export_path)
            manifest_sha = atomic_write_json(dest, snapshot_payload)
            resolved_export = str(dest)
        else:
            manifest_sha = canonical_sha256(snapshot_payload)

        record = AuditSnapshotRecord(
            audit_id=audit_id,
            generation_id=active_gen,
            policy_digest=segment.policy_digest,
            segment_checksum=segment.segment_checksum,
            conservation=conservation,
            ghost_audit=ghost_audit,
            conservation_ok=conservation.conservation_ok,
            ghost_count=ghost_audit.ghost_count,
            export_path=resolved_export,
            manifest_sha256=manifest_sha,
            created_at=created_at,
            halt_receipt_ids=receipt_ids,
            verified_halt_receipt_count=len(receipts),
            rejected_halt_receipt_count=len(rejected_receipts),
            rejected_halt_receipts=rejected_receipts,
        )
        self._repo.save_audit_snapshot(record.to_dict())
        return record

    def list_audit_history(self, limit: int = 20) -> list[dict[str, Any]]:
        return self._repo.list_audit_snapshots(limit=limit)
