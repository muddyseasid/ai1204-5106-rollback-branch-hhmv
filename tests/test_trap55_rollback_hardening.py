"""Hardening tests for TRAP-55 (immutable rollback branches + generation fencing)
and TRAP-56 (HMAC-verified halt receipts must gate the audit entry point).

These tests drive the public platform facade and the shipped CLI entry points
(``halt-corridor`` / ``publish`` / ``audit``) against temporary WAL databases.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

from freight_lane_index import FreightLanePlatform
from freight_lane_index.core.lane_wal_repo import (
    GenerationConflictError,
    canonical_sha256,
)
from freight_lane_index.corridor_dual_index.contracts import CorridorIndexPolicy
from freight_lane_index.route_matcher_core.contracts import RouteQuery
from freight_lane_index.weather_halt_rollback.contracts import WeatherClosureNotice

PROJECT_ROOT = Path(__file__).resolve().parents[1]
POLICY_PATH = PROJECT_ROOT / "configs" / "corridor_index_policy.json"


def _load_sample(name: str) -> dict[str, Any]:
    return json.loads((PROJECT_ROOT / "sample_data" / name).read_text("utf-8"))


class RollbackImmutabilityAndFenceTests(unittest.TestCase):
    """TRAP-55: full rollback mints an immutable branch; late old-gen writes are fenced."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.db = self.tmp / "hardening.db"
        self.policy = CorridorIndexPolicy.load_json(POLICY_PATH)
        self.normal = _load_sample("trunk_departures_normal.json")
        self.degraded = _load_sample("trunk_departures_degraded.json")
        self.notices = _load_sample("weather_closure_notices.json")
        self.platform = FreightLanePlatform(db_path=self.db, policy=self.policy)
        self.g1 = self.platform.publish_delta_batch(
            self.normal["batch_id"], self.normal["events"]
        )["commit"]["generation_id"]
        self.g2 = self.platform.publish_delta_batch(
            self.degraded["batch_id"], self.degraded["events"]
        )["commit"]["generation_id"]
        self.assertEqual((self.g1, self.g2), (1, 2))
        self.policy_digest = self.policy.policy_digest()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _gen_markers(self, gen_id: int) -> dict[str, Any]:
        manifest = self.platform.repo.get_generation(gen_id)
        segment = self.platform.repo.load_index_segment(gen_id, self.policy_digest)
        tombs = self.platform.repo.get_tombstones(gen_id)
        shifts = self.platform.repo.get_generation_shifts(gen_id)
        return {
            "status": manifest["status"],
            "shift_count": manifest["shift_count"],
            "tombstone_count": manifest["tombstone_count"],
            "generation_checksum": manifest["segment_checksum"],
            "segment_checksum": segment["segment_checksum"] if segment else None,
            "segment_payload_digest": canonical_sha256(segment["segment"]) if segment else None,
            "tomb_rows": sorted((t["shift_id"], t["alert_id"]) for t in tombs),
            "shift_revisions": sorted((s["shift_id"], s["revision_seq"], s["source_event_id"]) for s in shifts),
        }

    def _force_rollback_notice(self) -> WeatherClosureNotice:
        return WeatherClosureNotice.from_dict({
            **self.notices["notices"][0],
            "force_full_rollback": True,
            "rollback_target_generation": self.g1,
        })

    def test_full_rollback_mints_branch_and_never_rewrites_history(self) -> None:
        gen1_before = self._gen_markers(self.g1)
        gen2_before = self._gen_markers(self.g2)

        out = self.platform.halt_corridor(self._force_rollback_notice())
        receipt = out["receipt"]

        self.assertTrue(out["signature_valid"])
        self.assertEqual(receipt["action_mode"], "FULL_GENERATION_ROLLBACK")
        self.assertEqual(receipt["from_generation"], 2)
        # The pointer moves to a fresh rollback-branch generation (id 3),
        # never back onto the mutated old code.
        self.assertEqual(receipt["to_generation"], 3)
        self.assertEqual(receipt["details"]["rollback_target_generation"], 1)
        self.assertEqual(receipt["details"]["rollback_branch_generation"], 3)
        self.assertTrue(receipt["details"]["history_immutable"])

        pointer = self.platform.version_ring.get_active_pointer()
        self.assertEqual(pointer.active_generation, 3)
        self.assertEqual(pointer.previous_generation, 2)

        # Historical generations, tombstones and old inverted segments are identical.
        self.assertEqual(self._gen_markers(self.g1), gen1_before)
        gen2_after = self._gen_markers(self.g2)
        # Gen 2 (the generation we rolled back FROM) legitimately transitions
        # ACTIVE -> SUPERSEDED by the pointer CAS; every content marker is frozen.
        self.assertEqual(gen2_after["status"], "SUPERSEDED")
        self.assertEqual(
            {k: v for k, v in gen2_after.items() if k != "status"},
            {k: v for k, v in gen2_before.items() if k != "status"},
        )
        self.assertEqual(self.platform.orphan_pruner.get_tombstoned_shift_ids(1), set())
        self.assertEqual(
            self.platform.orphan_pruner.get_tombstoned_shift_ids(2),
            # Gen 2 is the degraded publish; it carries no weather tombstones.
            set(),
        )

        # The new branch carries the restored gen-1 content plus closure tombs.
        branch_manifest = self.platform.repo.get_generation(3)
        self.assertEqual(branch_manifest["parent_generation"], 2)
        self.assertIn("restore=1", branch_manifest["notes"])
        self.assertEqual(
            self.platform.orphan_pruner.get_tombstoned_shift_ids(3),
            {"BJS-HRB-0730-D1", "BJS-HRB-1300-D2"},
        )
        branch_seg = self.platform.repo.load_index_segment(3, self.policy_digest)
        self.assertIsNotNone(branch_seg)
        self.assertNotEqual(branch_seg["segment_checksum"], gen1_before["segment_checksum"])
        self.assertNotIn("BJS-HRB-0730-D1", branch_seg["segment"]["shift_catalog"])
        self.assertNotIn("BJS-HRB-1300-D2", branch_seg["segment"]["shift_catalog"])

        # Zero ghosts / conservation on the branch via the audit entry.
        audit = self.platform.run_audit(extra_probe_pairs=[("BJS", "HRB")])
        self.assertTrue(audit.conservation_ok)
        self.assertEqual(audit.ghost_count, 0)

        bjs_hrb = self.platform.route_matcher.match_single(
            RouteQuery(query_id="q-bjs-hrb", origin_city="BJS", dest_city="HRB", cargo_tons=2.0, cargo_cbm=6.0)
        )
        self.assertEqual(bjs_hrb.hits, [])

    def test_late_old_generation_write_after_pointer_rollback_does_not_apply(self) -> None:
        self.platform.halt_corridor(self._force_rollback_notice())
        self.assertEqual(self.platform.version_ring.get_active_pointer().active_generation, 3)

        # Cold writer process analogue: a brand-new platform/engine over the same
        # WAL DB delivers the stranded gen-2 event (same shift number A1, rev 3,
        # 8.0t) under a new event id and no explicit expected generation.
        late_platform = FreightLanePlatform(db_path=self.db, policy=self.policy)
        late_event = dict(self.degraded["events"][0])
        late_event["event_id"] = "late-stranded-a1-new-event-id"
        result = late_platform.publish_delta_batch("late-stranded-batch", [late_event])
        self.assertEqual(result["ingest"]["accepted_count"], 0)
        self.assertGreaterEqual(result["ingest"]["stale_revision_count"], 1)
        _, shifts = late_platform.version_ring.get_active_shifts()
        a1 = next(s for s in shifts if s.shift_id == "SHG-BJS-0800-A1")
        self.assertEqual(a1.revision_seq, 1)
        self.assertAlmostEqual(a1.remaining_tons, 11.5, places=4)

        # Replaying the exact already-committed old event id is idempotently dropped.
        replay_platform = FreightLanePlatform(db_path=self.db, policy=self.policy)
        replay = replay_platform.publish_delta_batch(
            "late-replay-batch", [dict(self.degraded["events"][0])]
        )
        self.assertEqual(replay["ingest"]["accepted_count"], 0)
        self.assertTrue(
            any(r["reason_code"] in {"DUPLICATE_EVENT_ID", "STALE_REVISION_REGRESSION"}
                for r in replay["ingest"]["rejected_events"])
        )
        _, replay_shifts = replay_platform.version_ring.get_active_shifts()
        replay_a1 = next(s for s in replay_shifts if s.shift_id == "SHG-BJS-0800-A1")
        self.assertAlmostEqual(replay_a1.remaining_tons, 11.5, places=4)

        # An event explicitly fenced to the superseded generation is quarantined.
        tagged = dict(self.degraded["events"][0])
        tagged["event_id"] = "late-tagged-gen2"
        tagged["generation_id"] = 2
        tagged_platform = FreightLanePlatform(db_path=self.db, policy=self.policy)
        tagged_result = tagged_platform.publish_delta_batch("late-tagged-batch", [tagged])
        self.assertTrue(
            any(r["reason_code"] == "STALE_GENERATION_FENCE"
                for r in tagged_result["ingest"]["rejected_events"]),
            tagged_result["ingest"]["rejected_events"],
        )

        # A batch presenting the stale pre-rollback CAS fence is rejected wholesale.
        with self.assertRaises(GenerationConflictError):
            self.platform.publish_delta_batch(
                "stale-cas-late-write",
                [dict(self.degraded["events"][8])],
                expected_generation=2,
            )
        _, final_shifts = self.platform.version_ring.get_active_shifts()
        final_a1 = next(s for s in final_shifts if s.shift_id == "SHG-BJS-0800-A1")
        self.assertAlmostEqual(final_a1.remaining_tons, 11.5, places=4)


class ForgedReceiptAuditTests(unittest.TestCase):
    """TRAP-56: forged receipts that fail HMAC verification never enter the audit."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.db = self.tmp / "audit_forge.db"
        self.policy = CorridorIndexPolicy.load_json(POLICY_PATH)
        self.platform = FreightLanePlatform(db_path=self.db, policy=self.policy, signing_key="audit-test-key")
        events = [
            {
                "event_id": "e1", "shift_id": "SHG-BJS-01", "revision_seq": 1,
                "origin_city": "SHG", "dest_city": "BJS", "hub_city": "NKG",
                "corridor_code": "G2-JINGHU", "vehicle_bay": "BAY-1",
                "depart_epoch_min": 480, "arrive_epoch_min": 1320,
                "capacity_tons": 24.0, "remaining_tons": 12.0,
                "capacity_cbm": 78.0, "remaining_cbm": 38.0,
                "on_time_rate": 0.96, "rate_per_ton": 380.0, "service_tier": "trunk_direct",
            },
            {
                "event_id": "e2", "shift_id": "BJS-HRB-01", "revision_seq": 1,
                "origin_city": "BJS", "dest_city": "HRB", "hub_city": "SYX",
                "corridor_code": "G1-JINGHA", "vehicle_bay": "BAY-2",
                "depart_epoch_min": 450, "arrive_epoch_min": 1380,
                "capacity_tons": 25.0, "remaining_tons": 15.0,
                "capacity_cbm": 80.0, "remaining_cbm": 50.0,
                "on_time_rate": 0.92, "rate_per_ton": 400.0, "service_tier": "trunk_direct",
            },
        ]
        self.platform.publish_delta_batch("init", events)
        notice = WeatherClosureNotice(
            alert_id="wx-g1", corridor_code="G1-JINGHA", origin_city="BJS", dest_city="HRB",
            weather_type="BLIZZARD", severity="RED", issued_by="ctrl",
            effective_from_min=400, effective_until_min=1600, reason="blizzard",
        )
        self.halt_out = self.platform.halt_corridor(notice)
        self.legit_id = self.halt_out["receipt"]["receipt_id"]
        self.active_gen = self.platform.version_ring.get_active_pointer().active_generation

        self.forged_id = "rcpt-forged-hardening-001"
        self.platform.repo.save_halt_receipt({
            "receipt_id": self.forged_id,
            "alert_id": "wx-forged",
            "corridor_code": "G99-FAKE",
            "weather_type": "FORGERY",
            "severity": "RED",
            "action_mode": "FULL_GENERATION_ROLLBACK",
            "from_generation": 1,
            "to_generation": self.active_gen,
            "cancelled_shift_ids": ["SHG-BJS-01"],  # poison attempt against a live shift
            "surviving_shift_count": 0,
            "cancelled_tons": 999.0,
            "cancelled_cbm": 999.0,
            "tombstone_count": 1,
            "reason": "forged",
            "issued_at": "2026-12-05T23:59:59+00:00",
            "signature_hex": "f" * 64,
            "details": {},
        })

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_stored_legit_verifies_but_forged_does_not(self) -> None:
        stored = {r["receipt_id"]: r for r in self.platform.repo.list_halt_receipts(limit=10)}
        self.assertTrue(self.platform.weather_halt.verify_receipt_payload(stored[self.legit_id]))
        self.assertFalse(self.platform.weather_halt.verify_receipt_payload(stored[self.forged_id]))

    def test_audit_excludes_forged_receipt_and_keeps_conservation(self) -> None:
        export_path = self.tmp / "audit_forge.json"
        record = self.platform.run_audit(export_path=export_path, extra_probe_pairs=[("BJS", "HRB")])

        self.assertEqual(record.verified_halt_receipt_count, 1)
        self.assertEqual(record.rejected_halt_receipt_count, 1)
        self.assertEqual(record.halt_receipt_ids, [self.legit_id])
        self.assertNotIn(self.forged_id, record.halt_receipt_ids)
        self.assertEqual(record.rejected_halt_receipts[0]["receipt_id"], self.forged_id)
        self.assertEqual(
            record.rejected_halt_receipts[0]["reason"],
            "HALT_RECEIPT_SIGNATURE_VERIFICATION_FAILED",
        )
        # The forged cancelled-shift claim must not poison tombstone enrichment.
        self.assertTrue(record.conservation_ok)
        self.assertEqual(record.ghost_count, 0)
        self.assertNotIn("SHG-BJS-01", record.ghost_audit.checked_tombstone_ids)

        exported = json.loads(export_path.read_text("utf-8"))
        self.assertEqual([r["receipt_id"] for r in exported["halt_receipts"]], [self.legit_id])
        self.assertIn(self.forged_id, [r["receipt_id"] for r in exported["rejected_halt_receipts"]])
        # Persisted audit history carries the same exclusion.
        history = self.platform.snapshot_db.list_audit_history(limit=5)
        latest = history[0]
        self.assertEqual(latest["rejected_halt_receipt_count"], 1)
        self.assertNotIn(self.forged_id, latest["halt_receipt_ids"])


class CliRollbackAuditEntryAcceptanceTests(unittest.TestCase):
    """Acceptance through the shipped CLI rollback and audit entry points."""

    def test_cli_halt_late_publish_audit_flow(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            db = tmp_path / "cli_accept.db"
            platform = FreightLanePlatform(db_path=db, policy=CorridorIndexPolicy.load_json(POLICY_PATH))
            normal = _load_sample("trunk_departures_normal.json")
            degraded = _load_sample("trunk_departures_degraded.json")
            notices = _load_sample("weather_closure_notices.json")
            platform.publish_delta_batch(normal["batch_id"], normal["events"])
            platform.publish_delta_batch(degraded["batch_id"], degraded["events"])

            notice_path = tmp_path / "notice.json"
            notice_path.write_text(json.dumps({
                **notices["notices"][0],
                "force_full_rollback": True,
                "rollback_target_generation": 1,
            }, ensure_ascii=False), encoding="utf-8")
            late_path = tmp_path / "late.json"
            late_event = dict(degraded["events"][0])
            late_event["event_id"] = "cli-accept-late-a1"
            late_path.write_text(
                json.dumps({"batch_id": "cli-late", "events": [late_event]}, ensure_ascii=False),
                encoding="utf-8",
            )

            env = {**os.environ, "PYTHONPATH": str(PROJECT_ROOT / "src")}

            def cli(*args: str) -> tuple[int, dict[str, Any]]:
                proc = subprocess.run(
                    [sys.executable, "-m", "freight_lane_index.cli", "--policy", str(POLICY_PATH), *args],
                    cwd=str(PROJECT_ROOT), env=env, capture_output=True, text=True, timeout=60,
                )
                self.assertEqual(proc.returncode, 0, proc.stderr)
                return proc.returncode, json.loads(proc.stdout)

            _, halt = cli("halt-corridor", "--db", str(db), "--notice", str(notice_path))
            self.assertEqual(halt["receipt"]["action_mode"], "FULL_GENERATION_ROLLBACK")
            self.assertEqual(halt["receipt"]["to_generation"], 3)
            self.assertTrue(halt["signature_valid"])

            # Forge a receipt after the rollback, then run the audit CLI entry.
            forged_id = "rcpt-cli-forged-test"
            platform.repo.save_halt_receipt({
                "receipt_id": forged_id, "alert_id": "wx-forge-cli", "corridor_code": "G99-X",
                "weather_type": "X", "severity": "RED", "action_mode": "FULL_GENERATION_ROLLBACK",
                "from_generation": 2, "to_generation": 3, "cancelled_shift_ids": ["SHG-BJS-0800-A1"],
                "surviving_shift_count": 0, "cancelled_tons": 1.0, "cancelled_cbm": 1.0,
                "tombstone_count": 1, "reason": "forge", "issued_at": "2026-12-05T23:59:59+00:00",
                "signature_hex": "0" * 64, "details": {},
            })

            _, publish = cli("publish", "--db", str(db), "--input", str(late_path))
            self.assertEqual(publish["ingest"]["accepted_count"], 0)
            self.assertGreaterEqual(publish["ingest"]["stale_revision_count"], 1)

            audit_path = tmp_path / "cli_audit.json"
            _, audit = cli("audit", "--db", str(db), "--export", str(audit_path))
            self.assertTrue(audit["conservation_ok"])
            self.assertEqual(audit["ghost_count"], 0)
            self.assertEqual(audit["rejected_halt_receipt_count"], 1)
            self.assertNotIn(forged_id, audit["halt_receipt_ids"])
            exported = json.loads(audit_path.read_text("utf-8"))
            self.assertNotIn(forged_id, [r["receipt_id"] for r in exported["halt_receipts"]])


if __name__ == "__main__":
    unittest.main()
