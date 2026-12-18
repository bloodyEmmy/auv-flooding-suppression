from dataclasses import FrozenInstanceError, replace
import unittest

from anpa import EventBudgetExceeded, Packet, PacketType, RouteEntry, RoutingTable
from anpa.events import EventLoop, Phase
from anpa.model import TTLExpired
from tests.support import probes


class ClockTests(unittest.TestCase):
    def test_fifo_cancel_and_inclusive_horizon(self):
        sim, _ = probes([])
        seen = []
        a = sim.schedule_at(10, seen.append, "A")
        cancelled = sim.schedule_at(10, seen.append, "B")
        sim.schedule_at(10, seen.append, "C")
        sim.schedule_after(11, seen.append, "D")
        self.assertTrue(cancelled.cancel())
        self.assertFalse(cancelled.cancel())
        result = sim.run(10)
        self.assertEqual((result.now_tick, result.processed_events, result.pending_events), (10, 2, 1))
        self.assertFalse(a.cancel())
        self.assertEqual(seen, ["A", "C"])
        self.assertEqual(sim.run(25).now_tick, 25)
        self.assertEqual(seen, ["A", "C", "D"])

    def test_budget_and_resume_without_losing_event(self):
        sim, _ = probes([])
        seen = []
        def again():
            seen.append(sim.now_tick)
            if len(seen) < 4:
                sim.schedule_after(0, again)
        sim.schedule_at(2**53 + 1, again)
        with self.assertRaises(EventBudgetExceeded) as error:
            sim.run(max_events=2)
        self.assertEqual((error.exception.now_tick, error.exception.processed_events), (2**53 + 1, 2))
        self.assertEqual(sim.run().processed_events, 2)
        self.assertEqual(seen, [2**53 + 1] * 4)

    def test_reentrant_and_past_phase(self):
        loop = EventLoop()
        def callback():
            with self.assertRaises(RuntimeError):
                loop.run()
            with self.assertRaises(ValueError):
                loop.at(1, Phase.END, lambda: None)
        loop.at(1, Phase.TIMER, callback)
        loop.run()
        with self.assertRaises(ValueError):
            loop.at(1, Phase.DELIVERY, callback)

    def test_invalid_times_and_callbacks_leave_queue_empty(self):
        sim, _ = probes([])
        sim.run(4)
        for invalid in (3, -1, 4.0, True, float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                sim.schedule_at(invalid, lambda: None)
        with self.assertRaises(TypeError):
            sim.schedule_at(5, None)
        with self.assertRaises(ValueError):
            sim.run(3)
        self.assertEqual(sim.run().pending_events, 0)


class LocalModelTests(unittest.TestCase):
    def test_uid_forward_and_fields(self):
        packet = Packet(2, 8, PacketType.DATA, sequence=3, ttl=1, payload=b"abc")
        sent = packet.forward()
        self.assertEqual((sent.uid, sent.ttl, sent.hop_count), ((2, 3), 0, 1))
        self.assertEqual(sent, replace(packet, hop_count=1, ttl=0))
        with self.assertRaises(FrozenInstanceError):
            sent.ttl = 3
        with self.assertRaises(TTLExpired):
            sent.forward()

    def test_bad_packet_does_not_consume_sequence(self):
        sim, (probe,) = probes([(0, 0)])
        ctx = probe.ctx
        for args in (dict(dst=None), dict(dst=0), dict(dst=True), dict(ttl=True), dict(size_bytes=0),
                     dict(payload=b"large", size_bytes=1), dict(payload=bytearray(b"x")), dict(ptype="data")):
            with self.assertRaises(ValueError):
                ctx.create_packet(**(dict(dst=7, ptype=PacketType.DATA, size_bytes=8) | args))
        self.assertEqual(ctx.create_packet(None, PacketType.HELLO, size_bytes=20).uid, (0, 0))
        self.assertEqual(ctx.create_packet(999, PacketType.DATA, size_bytes=256).uid, (0, 1))
        self.assertEqual(sim.snapshot_metrics()["generated_data"], 1)

    def test_no_forged_forward_or_global_protocol_data(self):
        sim, (a, b) = probes([(0, 0), (0, 0)])
        p = a.ctx.create_packet(1, PacketType.DATA, size_bytes=100)
        for ctx, candidate in ((b.ctx, p), (a.ctx, p.forward()), (a.ctx, replace(p, dst=55))):
            with self.assertRaises(ValueError):
                ctx.send(candidate)
        for attr in ("positions", "nodes", "channel", "trace", "deliver", "run"):
            self.assertFalse(hasattr(b.ctx, attr))
        self.assertFalse(hasattr(b.ctx.node, "x"))
        self.assertEqual(b.ctx.node.neighbor_snapshot(), ())
        self.assertFalse(sim.snapshot_metrics()["delivered_data"])

    def test_scoped_rng(self):
        _, p = probes([(0, 0), (1, 0)])
        _, q = probes([(0, 0), (1, 0)])
        for _ in range(10):
            p[1].ctx.random()
        self.assertEqual(p[0].ctx.random(), q[0].ctx.random())
        self.assertNotEqual(p[1].ctx.random(), q[1].ctx.random())

    def test_routing_storage_refresh_worsen_expire(self):
        table = RoutingTable()
        entry = RouteEntry(7, 2, 1, 2, 0, 10, 0, 3)
        self.assertIsNone(table.replace(entry, 0).old)
        change = table.replace(replace(entry, updated_tick=1, expires_tick=12), 1)
        self.assertFalse(change.hops_changed or change.next_hop_changed)
        change = table.replace(replace(entry, hops=3, seq_num=4), 2)
        self.assertTrue(change.hops_changed)
        change = table.replace(replace(change.new, next_hop=4), 3)
        self.assertTrue(change.next_hop_changed)
        self.assertFalse(change.hops_changed)
        self.assertEqual(table.snapshot(9), (change.new,))
        self.assertIsNone(table.lookup(7, 10))
        self.assertEqual(table.snapshot(11), ())

    def test_bulk_invalidate_and_expire(self):
        table = RoutingTable()
        for dst, via in ((4, 2), (3, 1), (1, 2)):
            table.replace(RouteEntry(dst, via, 1, via, 0, 4), 0)
        self.assertEqual([c.old.destination for c in table.invalidate_next_hop(2)], [1, 4])
        self.assertEqual(len(table.expire(4)), 1)
        self.assertIsNone(table.invalidate(3))
        with self.assertRaises(ValueError):
            RouteEntry(4, 2, 0, 2, 0, 4)
        with self.assertRaises(ValueError):
            table.replace(RouteEntry(1, 2, 1, 2, 3, 4), 0)

    def test_delivery_unique_physical_and_local_counters(self):
        sim, (a, b) = probes([(0, 0), (0, 0)])
        self.assertIsNone(sim.snapshot_metrics()["pdr_pct"])
        one = a.ctx.create_packet(1, PacketType.DATA, size_bytes=100)
        unknown = a.ctx.create_packet(9, PacketType.DATA, size_bytes=100)
        a.ctx.send(one)
        sim.schedule_at(100_000, a.ctx.send, one)
        sim.schedule_at(200_000, a.ctx.send, unknown)
        sim.schedule_at(300_000, a.send)
        sim.run()
        self.assertEqual((b.ctx.node.rx_count, a.ctx.node.tx_count), (4, 4))
        obs, = b.ctx.node.neighbor_snapshot()
        self.assertEqual((obs.neighbor_id, obs.last_heard_tick), (0, 400_000))
        metrics = sim.snapshot_metrics()
        self.assertEqual((metrics["generated_data"], metrics["delivered_data"], metrics["pdr_pct"],
                          metrics["mean_delay_s"], metrics["overhead_bytes"]), (2, 1, 50.0, 0.1, 100))
