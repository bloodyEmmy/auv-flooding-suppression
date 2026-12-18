from collections import Counter
import csv
import math
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from anpa import (ChannelConfig, NetworkSimulator, Node, Packet, PacketType, PhysicalTopology,
                  ReceiveMetadata, Seeds, control_topology, grid, rgg)
from anpa.demo import experiment, write_trace
from anpa.flooding import Flooding
from tests.support import Probe, drops


def fixture(name, seed=2597, jitter=0):
    sim = NetworkSimulator(control_topology(name), ChannelConfig(), seed)
    protocols = [sim.attach_protocol(i, lambda ctx: Flooding(ctx, jitter_ticks=jitter)) for i in sim.nodes]
    return sim, protocols


def events(trace, kind, packet_type):
    return [row for row in trace if row["event_type"] == kind and row["packet_type"] == packet_type]


class TopologyTests(unittest.TestCase):
    def test_actual_edges_of_control_graphs(self):
        for name, edges in (("chain", {(0, 1), (1, 2), (2, 3)}),
                            ("fork", {(0, 1), (1, 2), (1, 3)}),
                            ("cycle", {(0, 1), (1, 2), (2, 3), (0, 3)})):
            positions = control_topology(name).positions
            actual = {(a, b) for a in positions for b in positions
                      if a < b and math.dist(positions[a], positions[b]) <= 1000}
            self.assertEqual(actual, edges)

    def test_every_size_and_seeded_positions(self):
        for count in range(10, 51):
            for topo in (grid(count), rgg(count, seed=11)):
                self.assertEqual(set(topo.positions), set(range(count)))
        self.assertEqual(dict(rgg(50, seed=3).positions), dict(rgg(50, seed=3).positions))
        self.assertNotEqual(dict(rgg(50, seed=3).positions), dict(rgg(50, seed=4).positions))
        self.assertEqual(grid(10, 50).positions[9], (50, 100))
        seeds = Seeds.from_master(2597)
        self.assertEqual(len({seeds.topology, seeds.traffic, seeds.channel, seeds.protocol}), 4)
        with self.assertRaises(ValueError):
            PhysicalTopology([(1, 2, 3), (1, 0, 0)])
        with self.assertRaises(ValueError):
            grid(10, float("nan"))

    def test_sizes_10_to_50_repeat_entire_runs(self):
        for n in (10, 20, 30, 40, 50):
            for name in ("grid", "rgg"):
                with self.subTest(n=n, name=name):
                    first = experiment(name, n, seed=2597, loss=0.01)
                    self.assertEqual(first, experiment(name, n, seed=2597, loss=0.01))
                    metrics = first[0]["metrics"]
                    self.assertEqual(metrics["generated_data"], 10)
                    self.assertLessEqual(metrics["delivered_data"], 10)
                    ctl = [r for r in first[1] if r["event_type"] == "TX_START" and r["packet_type"] != "DATA"]
                    self.assertEqual(metrics["overhead_bytes"], sum(r["size_bytes"] for r in ctl))


class BaselineTests(unittest.TestCase):
    def test_protocol_runs_with_only_local_capabilities(self):
        class LocalContext:
            node = Node(1)
            now_tick = 55
            def __init__(self):
                self.actions = []
            def random(self):
                return 0.5
            def call_later(self, delay, callback):
                self.actions.append(("timer", delay))
                callback()
            def send(self, packet, next_hop=None):
                self.actions.append(("send", packet.uid, next_hop))
            def record_drop(self, packet, reason):
                self.actions.append(("drop", packet.uid, reason))
        ctx = LocalContext()
        baseline = Flooding(ctx, jitter_ticks=10)
        advert = Packet(7, None, PacketType.OFS, payload=b"\x00", ttl=3).forward()
        incoming = ReceiveMetadata(previous_sender=7, received_tick=55)
        baseline.on_packet(advert, incoming)
        baseline.on_packet(advert, incoming)
        data = Packet(0, 7, PacketType.DATA).forward()
        baseline.on_packet(data, ReceiveMetadata(0, 55))
        self.assertEqual(ctx.actions, [("timer", 5), ("send", (7, 0), None),
                                       ("drop", (7, 0), "duplicate"), ("send", (0, 0), 7)])
        self.assertEqual(ctx.node.routing_table.lookup(7, 55).cr_flag, 0)

    def test_chain_three_hops_analytic_and_one_tx_per_update(self):
        result, trace = experiment("chain")
        self.assertEqual([(r["node_id"], r["next_hop"], r["ttl"]) for r in events(trace, "TX_START", "DATA")],
                         [(0, 1, 15), (1, 2, 14), (2, 3, 13)])
        self.assertEqual(len(events(trace, "DELIVER", "DATA")), 1)
        self.assertEqual(result["metrics"]["mean_delay_s"], 3 * (600_000 + 426_667) / 1e6)
        self.assertEqual(result["metrics"]["overhead_bytes"], 4 * 36)

    def test_ttl_bound_for_data_including_last_hop(self):
        for ttl in (0, 1, 2, 3):
            sim, p = fixture("chain")
            sim.schedule_at(0, p[3].announce)
            sim.schedule_at(10_000_000, p[0].send_data, 3, ttl)
            sim.run()
            self.assertEqual(len(events(sim.trace, "TX_START", "DATA")), ttl)
            self.assertEqual(sim.snapshot_metrics()["delivered_data"], int(ttl == 3))
            if ttl < 3:
                self.assertEqual(len(drops(sim, "ttl_expired", ttl)), 1)

    def test_ttl_duplicate_and_data_contract_on_each_graph(self):
        for name, sink, hops, seed in (("chain", 3, 3, 2597), ("fork", 2, 2, 2597),
                                       ("cycle", 2, 2, 2598)):
            with self.subTest(topology=name):
                sim, p = fixture(name, seed, 200_000)
                sim.schedule_at(0, p[sink].announce)
                sim.schedule_at(20_000_000, p[0].send_data, sink, hops - 1)
                sim.schedule_at(30_000_000, p[0].send_data, sink, hops)
                sim.run()
                self.assertEqual(sim.snapshot_metrics()["pdr_pct"], 50)
                self.assertTrue(any(r.get("reason") == "duplicate" for r in sim.trace))
                self.assertTrue(any(r.get("reason") == "ttl_expired" and r["packet_type"] == "DATA"
                                    for r in sim.trace))
                delivery, = events(sim.trace, "DELIVER", "DATA")
                self.assertEqual((delivery["node_id"], delivery["ttl"], delivery["hop_count"]),
                                 (sink, 0, hops))

    def test_ttl_one_control_reaches_only_center_of_fork(self):
        sim, p = fixture("fork")
        sim.schedule_at(0, p[0].announce, 1)
        sim.run()
        self.assertEqual([r["node_id"] for r in events(sim.trace, "RX_SUCCESS", "PERIODIC_UPDATE")], [1])
        self.assertEqual(sim.snapshot_metrics()["overhead_packets"], 1)
        self.assertEqual(len(drops(sim, "ttl_expired", 1)), 1)

    def test_fork_single_broadcast_two_children_and_collision(self):
        sim, p = fixture("fork")
        sim.schedule_at(0, p[0].announce)
        sim.run()
        rows = events(sim.trace, "TX_START", "PERIODIC_UPDATE")
        center, = [r for r in rows if r["node_id"] == 1]
        children = {r["node_id"] for r in events(sim.trace, "RX_SUCCESS", "PERIODIC_UPDATE")
                    if r["tx_id"] == center["tx_id"]}
        self.assertTrue({2, 3}.issubset(children))
        self.assertEqual({r["tx_node"] for r in drops(sim, "collision", 1)}, {2, 3})
        self.assertEqual(sim.snapshot_metrics()["overhead_packets"], 4)
        result, trace = experiment("fork")
        self.assertEqual(result["metrics"]["delivered_data"], 1)
        self.assertEqual([r["next_hop"] for r in events(trace, "TX_START", "DATA")], [1, 2])

    def test_cycle_two_copies_forward_once_and_data_delivered_once(self):
        result, trace = experiment("cycle", seed=2598)
        received = events(trace, "RX_SUCCESS", "PERIODIC_UPDATE")
        self.assertEqual({r["tx_node"] for r in received if r["node_id"] == 0}, {1, 3})
        self.assertTrue(any(r.get("reason") == "duplicate" and r["node_id"] == 0 for r in trace))
        senders = Counter(r["node_id"] for r in events(trace, "TX_START", "PERIODIC_UPDATE"))
        self.assertEqual(senders, {0: 1, 1: 1, 2: 1, 3: 1})
        self.assertEqual(result["metrics"]["delivered_data"], 1)
        self.assertEqual(len(events(trace, "DELIVER", "DATA")), 1)
        self.assertEqual(result["run"]["pending_events"], 0)

    def test_cycle_collision_can_prevent_route(self):
        result, trace = experiment("cycle", seed=2597)
        self.assertTrue(any(r.get("reason") == "collision" and r["node_id"] == 0 for r in trace))
        self.assertTrue(any(r.get("reason") == "no_route" and r["node_id"] == 0 for r in trace))
        self.assertFalse(events(trace, "TX_START", "DATA"))
        self.assertEqual(result["metrics"]["pdr_pct"], 0)
        self.assertIsNone(result["metrics"]["mean_delay_s"])

    def test_baseline_duplicate_data_physically_received_twice(self):
        sim = NetworkSimulator(control_topology("chain"))
        src = sim.attach_protocol(0, Probe)
        sim.attach_protocol(1, Flooding)
        packet = src.ctx.create_packet(1, PacketType.DATA, size_bytes=256)
        for time in (0, 2_000_000):
            sim.schedule_at(time, src.ctx.send, packet, 1)
        sim.run()
        self.assertEqual(len(events(sim.trace, "RX_SUCCESS", "DATA")), 2)
        self.assertEqual(len(drops(sim, "duplicate", 1)), 1)
        self.assertEqual(len(events(sim.trace, "DELIVER", "DATA")), 1)

    def test_no_route_after_route_lifetime(self):
        sim, p = fixture("chain")
        sim.schedule_at(0, p[3].announce)
        sim.schedule_at(305_000_000, p[0].send_data, 3)
        sim.run()
        self.assertEqual(len(drops(sim, "no_route", 0)), 1)
        self.assertEqual(sim.snapshot_metrics()["overhead_bytes"], 144)

    def test_csv_retains_physical_transmission_and_packet_ids(self):
        result, trace = experiment("fork")
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "events.csv"
            write_trace(path, trace)
            with path.open(encoding="utf-8-sig", newline="") as stream:
                rows = list(csv.DictReader(stream))
        tx = [r for r in rows if r["event_type"] == "TX_START"]
        self.assertEqual(len({r["tx_id"] for r in tx}), len(tx))
        generate, = events(rows, "GENERATE", "DATA")
        deliver, = events(rows, "DELIVER", "DATA")
        self.assertEqual(generate["packet_id"], deliver["packet_id"])
        self.assertEqual(int(deliver["time_tick"]) - int(generate["time_tick"]),
                         round(result["metrics"]["mean_delay_s"] * 1_000_000))
