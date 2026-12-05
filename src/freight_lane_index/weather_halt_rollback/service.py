"""Public service facade for M5 weather_halt_rollback."""

from __future__ import annotations

from freight_lane_index.core.lane_wal_repo import LaneWalRepository, canonical_sha256, utc_now_iso
from freight_lane_index.corridor_dual_index.service import CorridorDualIndexService
from freight_lane_index.lane_version_ring.service import LaneVersionRingService
from freight_lane_index.orphan_route_pruner.service import OrphanRoutePrunerService
from freight_lane_index.waybill_stream_buf.contracts import ShiftRecord
from freight_lane_index.weather_halt_rollback.contracts import (
    HaltImpactAssessment,
    HaltRollbackReceipt,
    WeatherClosureNotice,
)
from freight_lane_index.weather_halt_rollback.halt_coordinator import (
    assess_closure_impact,
    sign_halt_payload,
    verify_halt_receipt_signature,
)


class WeatherHaltRollbackService:
    """Coordinates emergency weather corridor halts, CAS generation rollback, and signed receipts."""

    def __init__(
        self,
        repo: LaneWalRepository,
        ring_service: LaneVersionRingService,
        index_service: CorridorDualIndexService,
        pruner_service: OrphanRoutePrunerService,
        signing_key: str = "ltl-trunk-dispatch-hmac-key",
    ) -> None:
        self._repo = repo
        self._ring = ring_service
        self._index = index_service
        self._pruner = pruner_service
        self._signing_key = signing_key

    def assess_impact(self, notice: WeatherClosureNotice) -> HaltImpactAssessment:
        """Compute blast radius of a weather closure alert against the active generation."""
        active_gen, active_shifts = self._ring.get_active_shifts()
        assessment, _, _ = assess_closure_impact(
            active_generation=active_gen,
            active_shifts=active_shifts,
            notice=notice,
            full_rollback_affected_ratio=self._index.policy.full_rollback_affected_ratio,
        )
        return assessment

    def _publish_rollback_branch(
        self,
        notice: WeatherClosureNotice,
        from_generation: int,
        target_generation: int,
        affected: list[ShiftRecord],
        issued_at: str,
        policy_digest: str,
    ) -> dict[str, Any]:
        """Mint a fresh rollback-branch generation from a historical target snapshot.

        The target generation is read only. Its committed shifts and tombstone
        set are copied into the new generation together with the new weather
        closure tombstones; the pointer then CAS-switches from
        ``from_generation`` to the freshly minted branch id. No row belonging to
        ``target_generation`` (or any other historical generation) is updated.
        """
        target_shifts = self._ring.get_shifts_for_generation(target_generation)
        inherited_tombs = [t.to_dict() for t in self._pruner.get_tombstones(target_generation)]
        merged_tombs_map: dict[str, dict[str, Any]] = {item["shift_id"]: item for item in inherited_tombs}

        new_tomb_ids: list[str] = []
        for rec in sorted(affected, key=lambda item: item.shift_id):
            if rec.shift_id in merged_tombs_map:
                # Already tombstoned in the restored lineage: keep the inherited
                # record (copied into the new generation) rather than rewriting it.
                continue
            tomb = {
                "shift_id": rec.shift_id,
                "corridor_code": rec.corridor_code or notice.corridor_code or "MULTI",
                "reason": notice.reason,
                "alert_id": notice.alert_id,
                "tombstoned_at": issued_at,
                "compacted": False,
            }
            merged_tombs_map[rec.shift_id] = tomb
            new_tomb_ids.append(rec.shift_id)

        merged_tombs = [merged_tombs_map[key] for key in sorted(merged_tombs_map)]
        tomb_ids = {item["shift_id"] for item in merged_tombs}
        # The restored snapshot keeps the target's live shifts minus every
        # tombstoned closure shift carried into the branch.
        rollback_shifts = [
            rec
            for rec in sorted(target_shifts, key=lambda item: item.shift_id)
            if rec.shift_id not in tomb_ids
        ]

        commit = self._ring.publish_with_cas(
            expected_generation=from_generation,
            shifts=rollback_shifts,
            policy_digest=policy_digest,
            reason=f"weather_halt_full_rollback:{notice.alert_id}:restore={target_generation}",
            tombstones=merged_tombs,
        )
        return {
            "generation_id": commit.generation_id,
            "shifts": rollback_shifts,
            "tomb_dicts": merged_tombs,
            "new_tomb_ids": sorted(new_tomb_ids),
            "inherited_tombstone_count": len(inherited_tombs),
        }

    def execute_halt_or_rollback(
        self,
        notice: WeatherClosureNotice,
        expected_generation: int | None = None,
    ) -> HaltRollbackReceipt:
        """Atomically halt affected corridors or roll back the generation pointer and issue receipt."""
        ptr = self._ring.get_active_pointer()
        from_gen = ptr.active_generation if expected_generation is None else expected_generation
        active_shifts = self._ring.get_shifts_for_generation(ptr.active_generation)
        assessment, affected, surviving = assess_closure_impact(
            active_generation=ptr.active_generation,
            active_shifts=active_shifts,
            notice=notice,
            full_rollback_affected_ratio=self._index.policy.full_rollback_affected_ratio,
        )

        issued_at = utc_now_iso()
        cancelled_ids = [rec.shift_id for rec in affected]
        action_mode = assessment.recommended_action
        to_gen = ptr.active_generation
        surviving_count = len(surviving)
        tombstone_count = 0
        details: dict[str, object] = {
            "affected_corridors": assessment.affected_corridors,
            "affected_ratio": assessment.affected_ratio,
            "issued_by": notice.issued_by,
        }

        if action_mode == "FULL_GENERATION_ROLLBACK":
            target_gen = notice.rollback_target_generation
            if target_gen is None:
                candidate = self._ring.find_rollback_candidate(ptr.active_generation)
                target_gen = candidate.generation_id if candidate is not None else 0
            target_manifest = (
                self._repo.get_generation(int(target_gen)) if target_gen is not None else None
            )
            # Immutable branch rollback (TRAP-55): restore the historical target
            # content into a BRAND-NEW generation and carry the closure tombstones
            # into that new generation. The old generation row, its tombstone
            # rows and its persisted inverted segment are never UPDATE/REPLACE'd
            # in place, so the pre-rollback history stays recoverable.
            if (
                target_manifest is not None
                and int(target_gen) >= 1
                and int(target_gen) != ptr.active_generation
            ):
                branch = self._publish_rollback_branch(
                    notice=notice,
                    from_generation=from_gen,
                    target_generation=int(target_gen),
                    affected=affected,
                    issued_at=issued_at,
                    policy_digest=self._index.policy.policy_digest(),
                )
                to_gen = branch["generation_id"]
                rollback_shifts = branch["shifts"]
                merged_tombs = branch["tomb_dicts"]
                tombstone_count = len(merged_tombs)
                tomb_ids = {item["shift_id"] for item in merged_tombs}
                seg = self._index.materialize_segment(
                    generation_id=to_gen,
                    shifts=rollback_shifts,
                    tombstoned_shift_ids=tomb_ids,
                    persist=True,
                )
                surviving_count = seg.total_active_shifts
                details["rollback_target_generation"] = int(target_gen)
                details["rollback_branch_generation"] = to_gen
                details["rollback_from_generation"] = from_gen
                details["inherited_tombstone_count"] = branch["inherited_tombstone_count"]
                details["new_closure_tombstone_ids"] = branch["new_tomb_ids"]
                details["history_immutable"] = True
                details["segment_checksum"] = seg.segment_checksum
            else:
                # No verifiable distinct historical target: degrade to a forward
                # targeted corridor halt on the active generation.
                action_mode = "TARGETED_CORRIDOR_HALT"

        if action_mode == "TARGETED_CORRIDOR_HALT":
            existing_tombs = [t.to_dict() for t in self._pruner.get_tombstones(ptr.active_generation)]
            new_tombs = [
                {
                    "shift_id": rec.shift_id,
                    "corridor_code": rec.corridor_code,
                    "reason": notice.reason,
                    "alert_id": notice.alert_id,
                    "tombstoned_at": issued_at,
                    "compacted": False,
                }
                for rec in affected
            ]
            merged_tombs_map = {item["shift_id"]: item for item in existing_tombs}
            for item in new_tombs:
                merged_tombs_map[item["shift_id"]] = item
            merged_tombs = [merged_tombs_map[k] for k in sorted(merged_tombs_map)]

            commit = self._ring.publish_with_cas(
                expected_generation=from_gen,
                shifts=surviving,
                policy_digest=self._index.policy.policy_digest(),
                reason=f"weather_halt:{notice.alert_id}:{notice.corridor_code}",
                tombstones=merged_tombs,
            )
            to_gen = commit.generation_id
            tombstone_count = len(merged_tombs)
            tomb_ids = {item["shift_id"] for item in merged_tombs}
            seg = self._index.materialize_segment(
                generation_id=to_gen,
                shifts=surviving,
                tombstoned_shift_ids=tomb_ids,
                persist=True,
            )
            surviving_count = seg.total_active_shifts
            details["segment_checksum"] = seg.segment_checksum

        receipt_seed = f"{notice.alert_id}:{from_gen}->{to_gen}:{','.join(cancelled_ids)}"
        receipt_id = "rcpt-" + canonical_sha256(receipt_seed)[:14]
        unsigned = {
            "receipt_id": receipt_id,
            "alert_id": notice.alert_id,
            "corridor_code": notice.corridor_code or f"{notice.origin_city}->{notice.dest_city}",
            "weather_type": notice.weather_type,
            "severity": notice.severity,
            "action_mode": action_mode,
            "from_generation": from_gen,
            "to_generation": to_gen,
            "cancelled_shift_ids": cancelled_ids,
            "surviving_shift_count": surviving_count,
            "cancelled_tons": assessment.cancelled_tons,
            "cancelled_cbm": assessment.cancelled_cbm,
            "tombstone_count": tombstone_count,
            "reason": notice.reason,
            "issued_at": issued_at,
            "signature_hex": "",
            "details": details,
        }
        signature = sign_halt_payload(unsigned, self._signing_key)
        unsigned["signature_hex"] = signature
        receipt = HaltRollbackReceipt.from_dict(unsigned)
        self._repo.save_halt_receipt(receipt.to_dict())
        return receipt

    def verify_receipt(self, receipt: HaltRollbackReceipt) -> bool:
        return verify_halt_receipt_signature(receipt, self._signing_key)

    def verify_receipt_payload(self, payload: dict[str, Any]) -> bool:
        """Verify a stored receipt payload (as returned by the WAL ledger).

        Returns ``False`` for malformed or forged receipts instead of raising so
        the audit entry point can quarantine unverifiable receipts.
        """
        try:
            receipt = HaltRollbackReceipt.from_dict(payload)
            return verify_halt_receipt_signature(receipt, self._signing_key)
        except (KeyError, TypeError, ValueError):
            return False

    def list_receipts(self, limit: int = 20) -> list[HaltRollbackReceipt]:
        return [HaltRollbackReceipt.from_dict(item) for item in self._repo.list_halt_receipts(limit=limit)]
