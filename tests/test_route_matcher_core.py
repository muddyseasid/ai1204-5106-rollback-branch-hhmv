"""Unit tests for M4 route_matcher_core (TRAP-31, TRAP-43, TRAP-50, TRAP-53)."""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

from freight_lane_index.core.lane_wal_repo import LaneWalRepository
from freight_lane_index.corridor_dual_index.contracts import CorridorIndexPolicy
from freight_lane_index.corridor_dual_index.service import CorridorDualIndexService
from freight_lane_index.lane_version_ring.service import LaneVersionRingService
from freight_lane_index.orphan_route_pruner.service import OrphanRoutePrunerService
from freight_lane_index.route_matcher_core.contracts import RouteQuery
from freight_lane_index.route_matcher_core.service import RouteMatcherService
from freight_lane_index.waybill_stream_buf.contracts import ShiftRecord


def _mk_shift(
    shift_id: str,
    origin: str = "SHG",
    dest: str = "BJS",
    depart: int = 480,
    arrive: int = 1320,
    rem_tons: float = 12.0,
    rate: float = 380.0,
    on_time: float = 0.96,
    tier: str = "trunk_direct",
    cold: bool = False,
) -> ShiftRecord:
    return ShiftRecord(
        shift_id=shift_id,
        revision_seq=1,
        origin_city=origin,
        dest_city=dest,
        hub_city="NKG",
        corridor_code=f"COR-{origin}-{dest}",
        vehicle_bay=f"BAY-{shift_id}",
        depart_epoch_min=depart,
        arrive_epoch_min=arrive,
        capacity_tons=24.0,
        remaining_tons=rem_tons,
        capacity_cbm=78.0,
        remaining_cbm=45.0,
        on_time_rate=on_time,
        rate_per_ton=rate,
        service_tier=tier,
        cold_chain=cold,
        hazmat_certified=False,
        status="ACTIVE",
        source_event_id=f"e-{shift_id}",
    )


class TestRouteMatcherCore(unittest.TestCase):
    """Tests covering TRAP-31, TRAP-43, TRAP-50, and TRAP-53 in dual-mode route matching."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.repo = LaneWalRepository(Path(self._tmp.name) / "match.db")
        self.policy = CorridorIndexPolicy()
        self.ring = LaneVersionRingService(self.repo)
        self.index = CorridorDualIndexService(self.repo, self.policy)
        self.pruner = OrphanRoutePrunerService(self.repo)
        self.matcher = RouteMatcherService(self.ring, self.index, self.pruner)
        self.shifts = [
            _mk_shift("SHG-BJS-01", depart=480, arrive=1320, rem_tons=15.0, rate=390.0, on_time=0.98, tier="express_trunk", cold=True),
            _mk_shift("SHG-BJS-02", depart=540, arrive=1380, rem_tons=11.0, rate=360.0, on_time=0.94, tier="trunk_direct"),
            _mk_shift("WUH-CTU-01", origin="WUH", dest="CTU", depart=510, arrive=1350, rem_tons=10.0, rate=340.0, on_time=0.95),
        ]
        self.ring.publish_with_cas(0, self.shifts, self.policy.policy_digest(), "seed")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_trap31_extreme_positive_and_negative_logits_softmax_stable(self) -> None:
        """TRAP-31: Extreme logits (+950, -980) must calibrate stably with finite probabilities summing to 1."""
        high_probs = self.matcher.calibrate_logits([950.0, 949.0, 945.0], temperature=0.85)
        low_probs = self.matcher.calibrate_logits([-980.0, -981.0, -985.0], temperature=0.85)
        for probs in (high_probs, low_probs):
            self.assertEqual(len(probs), 3)
            self.assertTrue(all(math.isfinite(p) and 0.0 <= p <= 1.0 for p in probs))
            self.assertAlmostEqual(sum(probs), 1.0, places=6)
            self.assertGreater(probs[0], probs[1])
            self.assertGreater(probs[1], probs[2])

        lse = self.matcher.log_sum_exp([950.0, 950.0])
        self.assertTrue(math.isfinite(lse))
        self.assertAlmostEqual(lse, 950.0 + math.log(2.0), places=6)

    def test_trap31_query_with_extreme_logit_bias_never_overflows(self) -> None:
        """TRAP-31: Live match_single with huge score_logit_bias=+900 returns finite probabilities."""
        query = RouteQuery(
            query_id="q-bias",
            origin_city="SHG",
            dest_city="BJS",
            cargo_tons=3.0,
            cargo_cbm=10.0,
            score_logit_bias=900.0,
        )
        res = self.matcher.match_single(query)
        self.assertEqual(len(res.hits), 2)
        self.assertTrue(all(math.isfinite(h.calibrated_prob) for h in res.hits))
        self.assertAlmostEqual(sum(h.calibrated_prob for h in res.hits), 1.0, places=5)

    def test_trap43_empty_hit_unserved_corridor_safe_return(self) -> None:
        """TRAP-43: Unserved OD pair returns empty hits and zero entropy cleanly without ZeroDivisionError."""
        res = self.matcher.match_single(
            RouteQuery(query_id="q-none", origin_city="URC", dest_city="HAK", cargo_tons=2.0, cargo_cbm=5.0)
        )
        self.assertEqual(res.hits, [])
        self.assertEqual(res.candidate_count, 0)
        self.assertEqual(res.calibrated_entropy, 0.0)
        self.assertEqual(res.empty_reason, "corridor_unserved_or_halted")

    def test_trap43_all_candidates_filtered_by_capacity_safe_return(self) -> None:
        """TRAP-43: When cargo exceeds all shift capacities, matcher returns clean empty response."""
        res = self.matcher.match_single(
            RouteQuery(query_id="q-heavy", origin_city="SHG", dest_city="BJS", cargo_tons=99.0, cargo_cbm=200.0)
        )
        self.assertEqual(res.hits, [])
        self.assertEqual(res.empty_reason, "no_shift_meets_capacity_or_window_constraints")
        self.assertEqual(self.matcher.calibrate_logits([]), [])

    def test_trap50_single_and_batch_inference_strictly_invariant(self) -> None:
        """TRAP-50: Single query and shuffled multi-query batch must yield bit-for-bit identical results."""
        q1 = RouteQuery(query_id="q1", origin_city="SHG", dest_city="BJS", cargo_tons=4.0, cargo_cbm=12.0, preferred_tier="express_trunk")
        q2 = RouteQuery(query_id="q2", origin_city="WUH", dest_city="CTU", cargo_tons=2.0, cargo_cbm=8.0)
        q3 = RouteQuery(query_id="q3", origin_city="URC", dest_city="HAK", cargo_tons=1.0, cargo_cbm=2.0)

        single_1 = self.matcher.match_single(q1)
        single_2 = self.matcher.match_single(q2)
        batch_forward = self.matcher.match_batch([q1, q2, q3])
        batch_reversed = self.matcher.match_batch([q3, q2, q1])

        self.assertEqual(single_1.to_dict(), batch_forward.results[0].to_dict())
        self.assertEqual(single_1.to_dict(), batch_reversed.results[2].to_dict())
        self.assertEqual(single_2.to_dict(), batch_forward.results[1].to_dict())
        self.assertEqual(single_2.to_dict(), batch_reversed.results[1].to_dict())

    def test_trap53_deterministic_tie_breaking_across_input_permutations(self) -> None:
        """TRAP-53: Identical-score shifts break ties deterministically by (depart, rate, shift_id)."""
        tied_shifts = [
            _mk_shift("TIE-C", origin="NKG", dest="HGH", depart=600, arrive=900, rem_tons=10.0, rate=300.0, on_time=0.95),
            _mk_shift("TIE-A", origin="NKG", dest="HGH", depart=600, arrive=900, rem_tons=10.0, rate=300.0, on_time=0.95),
            _mk_shift("TIE-B", origin="NKG", dest="HGH", depart=540, arrive=840, rem_tons=10.0, rate=300.0, on_time=0.95),
        ]
        # Publish in reverse order
        self.ring.publish_with_cas(1, list(reversed(tied_shifts)), self.policy.policy_digest(), "tied-rev")
        q = RouteQuery(query_id="q-tie", origin_city="NKG", dest_city="HGH", cargo_tons=2.0, cargo_cbm=5.0, top_k=5)
        res_rev = self.matcher.match_single(q)

        # Publish in forward order
        self.ring.publish_with_cas(2, tied_shifts, self.policy.policy_digest(), "tied-fwd")
        res_fwd = self.matcher.match_single(q)

        order_rev = [h.shift_id for h in res_rev.hits]
        order_fwd = [h.shift_id for h in res_fwd.hits]
        self.assertEqual(order_rev, order_fwd)
        self.assertEqual(order_fwd, ["TIE-B", "TIE-A", "TIE-C"])

    def test_cold_chain_filter_excludes_ambient_shifts(self) -> None:
        q = RouteQuery(
            query_id="q-cold",
            origin_city="SHG",
            dest_city="BJS",
            cargo_tons=3.0,
            cargo_cbm=10.0,
            require_cold_chain=True,
        )
        res = self.matcher.match_single(q)
        self.assertEqual([h.shift_id for h in res.hits], ["SHG-BJS-01"])

    def test_tombstoned_shift_never_returned_by_matcher(self) -> None:
        self.pruner.register_tombstones(
            generation_id=1,
            shift_ids=["SHG-BJS-01"],
            corridor_code="COR-SHG-BJS",
            reason="snow halt",
            alert_id="wx-1",
        )
        res = self.matcher.match_single(
            RouteQuery(query_id="q-live", origin_city="SHG", dest_city="BJS", cargo_tons=2.0, cargo_cbm=5.0)
        )
        self.assertEqual([h.shift_id for h in res.hits], ["SHG-BJS-02"])


if __name__ == "__main__":
    unittest.main()
