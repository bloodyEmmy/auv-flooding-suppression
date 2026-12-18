import unittest

from anpa import ChannelConfig, SendStatus
from tests.support import drops, probes


class ChannelTests(unittest.TestCase):
    def test_arrival_time_and_range_boundary(self):
        sim, (a, b, c) = probes([(0, 0), (1500, 0), (1500.0001, 0)])
        a.send()
        sim.run(1_099_999)
        self.assertEqual(b.received, [])
        sim.run(1_100_000)
        packet, meta = b.received[0]
        self.assertEqual((meta.received_tick, meta.previous_sender, packet.hop_count), (1_100_000, 0, 1))
        self.assertEqual(c.received, [])

    def test_modem_arbitration_busy_ttl_and_touching(self):
        sim, (a, b) = probes([(0, 0), (0, 0)])
        ids = [a.send(), a.send(), a.send(ttl=0)]
        sim.schedule_at(100_000, a.send)
        sim.run()
        self.assertEqual(a.results[:3], list(zip(ids, [SendStatus.STARTED, SendStatus.BUSY,
                                                       SendStatus.TTL_EXPIRED])))
        self.assertEqual([meta.received_tick for _, meta in b.received], [100_000, 200_000])
        self.assertEqual(sim.snapshot_metrics()["overhead_bytes"], 200)

    def test_zero_distance_positive_minimum_duration(self):
        sim, (a, b) = probes([(0, 0), (0, 0)], bitrate_bps=1e12)
        a.send(size=1)
        sim.run(0)
        self.assertFalse(b.received)
        sim.run(1)
        self.assertEqual(b.received[0][1].received_tick, 1)

    def test_chained_interference_includes_corrupted_signal(self):
        sim, (a, b, c, sink) = probes([(0, 0)] * 4)
        a.send()
        sim.schedule_at(75_000, b.send)
        sim.schedule_at(150_000, c.send)
        sim.run()
        self.assertEqual(len(drops(sim, "collision", 3)), 3)
        self.assertFalse(sink.received)

    def test_coincident_tx_order_has_same_physical_outcome(self):
        def losses(order):
            sim, ps = probes([(-150, 0), (150, 0), (0, 0)])
            for sender in order:
                ps[sender].send()
            sim.run()
            return sorted(x["tx_node"] for x in drops(sim, "collision", 2))
        self.assertEqual(losses((0, 1)), [0, 1])
        self.assertEqual(losses((1, 0)), [0, 1])

    def test_collision_at_arrival_despite_disjoint_transmissions(self):
        sim, (a, b, sink) = probes([(1500, 0), (150, 0), (0, 0)])
        a.send()
        sim.schedule_at(950_000, b.send)
        sim.run()
        self.assertEqual(len(drops(sim, "collision", 2)), 2)
        self.assertFalse(sink.received)

    def test_local_tx_during_rx_and_rx_during_local_tx(self):
        for start in (50_000, 150_000):
            with self.subTest(local_tx_start=start):
                sim, (a, b) = probes([(0, 0), (150, 0)])
                a.send()
                sim.schedule_at(start, b.send)
                sim.run()
                self.assertEqual(len(drops(sim, "half_duplex", 1)), 1)
                self.assertFalse(b.received)

    def test_unicast_interferes_at_other_modems(self):
        sim, (a, target, other, b) = probes([(0, 0)] * 4)
        a.send(next_hop=1)
        sim.run(100_000)
        self.assertEqual(len(target.received), 1)
        self.assertFalse(other.received)
        sim.schedule_at(200_000, a.send, 100, 1)
        sim.schedule_at(200_000, b.send, 100, 2)
        sim.run()
        self.assertEqual(len(drops(sim, "collision", 2)), 2)
        self.assertFalse(other.received)

    def test_random_loss_limits_and_stream_stability(self):
        def trial(prob, extra=False):
            coords = [(0, 0), (150, 0)]
            if extra:
                coords.extend([(0, 150), (100, 0)])
            sim, ps = probes(coords, loss_probability=prob)
            for i in range(32):
                sim.schedule_at(i * 500_000, ps[0].send)
                if extra:
                    ps[0].ctx.random()
            sim.run()
            return [packet.uid for packet, _ in ps[1].received]
        self.assertEqual(len(trial(0)), 32)
        self.assertEqual(trial(1), [])
        first = trial(0.5)
        self.assertTrue(0 < len(first) < 32)
        self.assertEqual(first, trial(0.5, True))

    def test_exact_deadline_delivery_cancels_timer_in_both_orders(self):
        for early in (True, False):
            sim, (a, b) = probes([(0, 0), (150, 0)])
            fired = []
            def arm():
                b.timer = b.ctx.call_later(200_000 - sim.now_tick, lambda: fired.append(True))
            if early:
                arm()
            else:
                sim.schedule_at(1, arm)
            b.on_packet = lambda packet, meta: self.assertTrue(b.timer.cancel())
            a.send()
            sim.run()
            self.assertFalse(fired)

    def test_config_validation(self):
        for field, value in (("range_m", 0), ("bitrate_bps", True), ("sound_speed_m_s", float("inf")),
                             ("loss_probability", float("nan")), ("loss_probability", 1.01)):
            with self.assertRaises(ValueError):
                ChannelConfig(**{field: value})
