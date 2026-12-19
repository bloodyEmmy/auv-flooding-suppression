import unittest

from anpa import (
    ChannelConfig,
    NetworkSimulator,
    Node,
    Packet,
    PacketType,
    PhysicalTopology,
    ReceiveMetadata,
    control_topology,
)
from anpa.flooding import Flooding
from tests.support import drops


class DummyContext:
    def __init__(self, node_id, is_critical=False, now_tick=0, rand_value=0.0):
        self.node = Node(node_id, is_critical=is_critical)
        self.now_tick = now_tick
        self._rand_value = rand_value
        self._seq = 0
        self.sent = []
        self.drops = []
        self.timers = []

    def create_packet(self, dst, ptype, *, payload=b"", ttl=16, size_bytes=64):
        packet = Packet(
            src=self.node.id,
            dst=dst,
            ptype=ptype,
            sequence=self._seq,
            payload=payload,
            ttl=ttl,
            created_tick=self.now_tick,
            size_bytes=size_bytes,
        )
        self._seq += 1
        return packet

    def send(self, packet, next_hop=None):
        self.sent.append((packet, next_hop))
        return len(self.sent)

    def call_later(self, delay_ticks, callback):
        self.timers.append(delay_ticks)
        callback()

    def random(self):
        return self._rand_value

    def record_drop(self, packet, reason):
        self.drops.append((packet.uid, reason))


def _make_control_packet(src, seq, hops, ttl=10, ptype=PacketType.PERIODIC_UPDATE, payload=b"\x00"):
    return Packet(
        src=src,
        dst=None,
        ptype=ptype,
        sequence=seq,
        payload=payload,
        ttl=ttl,
        hop_count=hops,
        size_bytes=36,
    )


class FloodingUnitTests(unittest.TestCase):
    def test_shorter_duplicate_updates_route_without_rebroadcast(self):
        ctx = DummyContext(node_id=1, now_tick=100)
        proto = Flooding(ctx, jitter_ticks=0)

        long_copy = _make_control_packet(src=9, seq=0, hops=3, payload=b"\x00")
        short_copy = _make_control_packet(src=9, seq=0, hops=1, payload=b"\x00")

        proto.on_packet(long_copy, ReceiveMetadata(previous_sender=4, received_tick=100))
        proto.on_packet(short_copy, ReceiveMetadata(previous_sender=2, received_tick=100))

        entry = ctx.node.routing_table.lookup(9, 100)
        self.assertIsNotNone(entry)
        self.assertEqual(entry.next_hop, 2)
        self.assertEqual(entry.hops, 1)
        self.assertEqual(entry.cr_flag, 0)
        self.assertEqual(len(ctx.sent), 1)
        self.assertEqual(ctx.drops, [((9, 0), "duplicate")])

    def test_equal_hops_tie_breaks_by_smaller_sender_id(self):
        ctx = DummyContext(node_id=1, now_tick=100)
        proto = Flooding(ctx, jitter_ticks=0)

        first = _make_control_packet(src=9, seq=0, hops=2, payload=b"\x01")
        second = _make_control_packet(src=9, seq=0, hops=2, payload=b"\x01")

        proto.on_packet(first, ReceiveMetadata(previous_sender=5, received_tick=100))
        proto.on_packet(second, ReceiveMetadata(previous_sender=3, received_tick=100))

        entry = ctx.node.routing_table.lookup(9, 100)
        self.assertEqual(entry.next_hop, 3)
        self.assertEqual(entry.hops, 2)

        third = _make_control_packet(src=9, seq=0, hops=2, payload=b"\x01")
        proto.on_packet(third, ReceiveMetadata(previous_sender=7, received_tick=100))

        entry = ctx.node.routing_table.lookup(9, 100)
        self.assertEqual(entry.next_hop, 3)

    def test_older_sequence_does_not_overwrite_newer_route(self):
        ctx = DummyContext(node_id=1, now_tick=100)
        proto = Flooding(ctx, jitter_ticks=0)

        newer = _make_control_packet(src=9, seq=2, hops=3, payload=b"\x00")
        older = _make_control_packet(src=9, seq=1, hops=1, payload=b"\x00")

        proto.on_packet(newer, ReceiveMetadata(previous_sender=4, received_tick=100))
        proto.on_packet(older, ReceiveMetadata(previous_sender=2, received_tick=100))

        entry = ctx.node.routing_table.lookup(9, 100)
        self.assertEqual(entry.seq_num, 2)
        self.assertEqual(entry.next_hop, 4)
        self.assertEqual(entry.hops, 3)

    def test_newer_sequence_replaces_shorter_old_route(self):
        ctx = DummyContext(node_id=1, now_tick=100)
        proto = Flooding(ctx, jitter_ticks=0)

        old_short = _make_control_packet(src=9, seq=1, hops=1, payload=b"\x00")
        new_long = _make_control_packet(src=9, seq=2, hops=4, payload=b"\x01")

        proto.on_packet(old_short, ReceiveMetadata(previous_sender=2, received_tick=100))
        proto.on_packet(new_long, ReceiveMetadata(previous_sender=6, received_tick=100))

        entry = ctx.node.routing_table.lookup(9, 100)
        self.assertEqual(entry.seq_num, 2)
        self.assertEqual(entry.next_hop, 6)
        self.assertEqual(entry.hops, 4)
        self.assertEqual(entry.cr_flag, 1)

    def test_invalid_payload_defaults_cr_flag_to_one(self):
        ctx = DummyContext(node_id=1, now_tick=100)
        proto = Flooding(ctx, jitter_ticks=0)

        empty_pkt = _make_control_packet(src=5, seq=0, hops=1, payload=b"")
        bad_pkt = _make_control_packet(src=6, seq=0, hops=1, payload=b"\x05")

        proto.on_packet(empty_pkt, ReceiveMetadata(previous_sender=5, received_tick=100))
        proto.on_packet(bad_pkt, ReceiveMetadata(previous_sender=6, received_tick=100))

        self.assertEqual(ctx.node.routing_table.lookup(5, 100).cr_flag, 1)
        self.assertEqual(ctx.node.routing_table.lookup(6, 100).cr_flag, 1)

    def test_self_control_packet_and_data_do_not_create_routes(self):
        ctx = DummyContext(node_id=1, now_tick=100)
        proto = Flooding(ctx, jitter_ticks=0)

        own_pkt = _make_control_packet(src=1, seq=0, hops=2, payload=b"\x00")
        data_pkt = Packet(src=4, dst=1, ptype=PacketType.DATA, sequence=0, ttl=10, hop_count=1, size_bytes=256)

        proto.on_packet(own_pkt, ReceiveMetadata(previous_sender=2, received_tick=100))
        proto.on_packet(data_pkt, ReceiveMetadata(previous_sender=4, received_tick=100))

        self.assertIsNone(ctx.node.routing_table.lookup(1, 100))
        self.assertIsNone(ctx.node.routing_table.lookup(4, 100))

    def test_originate_validation(self):
        ctx = DummyContext(node_id=1, now_tick=10)
        proto = Flooding(ctx, jitter_ticks=0)

        foreign = Packet(src=2, dst=None, ptype=PacketType.HELLO, size_bytes=20)
        forwarded = Packet(src=1, dst=None, ptype=PacketType.HELLO, hop_count=1, size_bytes=20)
        valid = ctx.create_packet(None, PacketType.HELLO, size_bytes=20)

        with self.assertRaises(ValueError):
            proto.originate(foreign)
        with self.assertRaises(ValueError):
            proto.originate(forwarded)

        proto.originate(valid)
        with self.assertRaises(ValueError):
            proto.originate(valid)

    def test_only_local_context_is_needed(self):
        ctx = DummyContext(node_id=0, is_critical=True, now_tick=50, rand_value=0.5)
        proto = Flooding(ctx, jitter_ticks=20)

        sent_packet = proto.announce(ttl=8)
        self.assertEqual(sent_packet.ptype, PacketType.PERIODIC_UPDATE)
        self.assertEqual(sent_packet.payload, b"\x00")
        self.assertEqual(sent_packet.size_bytes, 36)
        self.assertEqual(len(ctx.sent), 1)
        self.assertIsNone(ctx.sent[0][1])

        proto.send_data(destination=3)
        self.assertEqual(ctx.drops, [((0, 1), "no_route")])


class FloodingSimulationTests(unittest.TestCase):
    def test_send_hello_reaches_only_direct_neighbors(self):
        sim = NetworkSimulator(control_topology("chain"), ChannelConfig(), seed=2597)
        sim.nodes[0].is_critical = True
        protocols = {}
        for node_id in sim.nodes:
            protocols[node_id] = sim.attach_protocol(node_id, Flooding)

        sim.schedule_at(0, protocols[0].send_hello)
        sim.run()

        self.assertEqual(sim.snapshot_metrics()["overhead_packets"], 1)
        self.assertEqual(sim.snapshot_metrics()["overhead_bytes"], 20)
        entry = sim.nodes[1].routing_table.lookup(0, sim.now_tick)
        self.assertIsNotNone(entry)
        self.assertEqual((entry.next_hop, entry.hops, entry.cr_flag), (0, 1, 0))
        self.assertIsNone(sim.nodes[2].routing_table.lookup(0, sim.now_tick))
        self.assertEqual(len(drops(sim, "ttl_expired", 1)), 1)

    def test_normal_and_critical_nodes_flood_identically(self):
        overheads = []
        for is_critical in (False, True):
            sim = NetworkSimulator(control_topology("chain"), ChannelConfig(), seed=2597)
            sim.nodes[3].is_critical = is_critical
            protocols = {}
            for node_id in sim.nodes:
                protocols[node_id] = sim.attach_protocol(node_id, Flooding)
            sim.schedule_at(0, protocols[3].announce)
            sim.run()
            overheads.append(sim.snapshot_metrics()["overhead_bytes"])
            expected_flag = 0 if is_critical else 1
            self.assertEqual(sim.nodes[0].routing_table.lookup(3, sim.now_tick).cr_flag, expected_flag)

        self.assertEqual(overheads[0], overheads[1])

    def test_busy_modem_drops_second_packet_at_same_tick(self):
        topology = PhysicalTopology([(0, 0, 0), (1, 500, 0)])
        sim = NetworkSimulator(topology, ChannelConfig(), seed=2597)
        protocols = {}
        for node_id in sim.nodes:
            protocols[node_id] = sim.attach_protocol(node_id, Flooding)

        sim.schedule_at(0, protocols[0].announce)
        sim.schedule_at(0, protocols[0].send_hello)
        sim.run()

        self.assertEqual(len(drops(sim, "busy", 0)), 1)
        self.assertEqual(sim.snapshot_metrics()["overhead_packets"], 2)


if __name__ == "__main__":
    unittest.main()