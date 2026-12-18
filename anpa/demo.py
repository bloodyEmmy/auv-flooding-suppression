"""Run a static acoustic network with the integration Flooding baseline."""
import argparse
import csv
from dataclasses import asdict
import json
from pathlib import Path
import random

from .channel import ChannelConfig
from .flooding import Flooding
from .model import TICKS_PER_SECOND, integer
from .simulator import NetworkSimulator
from .topology import Seeds, control_topology, grid, rgg


def experiment(name="chain", count=10, seed=2597, loss=0.0, until_tick=None):
    seeds = Seeds.from_master(seed)
    if name in ("grid", "rgg"):
        if not 10 <= integer(count, "count") <= 50:
            raise ValueError("grid/RGG demo supports 10 to 50 nodes")
        topology = grid(count) if name == "grid" else rgg(count, seed=seeds.topology)
        sink = 0
        traffic = random.Random(seeds.traffic)
        sources = [traffic.randrange(1, count) for _ in range(10)]
    else:
        topology = control_topology(name)
        sink = 3 if name == "chain" else 2
        sources = [0]
    config = ChannelConfig(loss_probability=loss)
    sim = NetworkSimulator(topology, config, seeds)
    sim.nodes[sink].is_critical = True
    protocols = {i: sim.attach_protocol(i, Flooding) for i in sim.nodes}
    sim.schedule_at(0, protocols[sink].announce)
    for i, source in enumerate(sources):
        sim.schedule_at((30 + 15 * i) * TICKS_PER_SECOND, protocols[source].send_data, sink)
    result = sim.run(until_tick)
    return dict(topology=name, nodes=len(sim.nodes), sink=sink, master_seed=seed,
                seeds=asdict(seeds), channel=asdict(config), run=asdict(result),
                metrics=dict(sim.snapshot_metrics())), sim.trace


def write_trace(path, rows):
    fields = ("event_id", "time_tick", "time_s", "phase", "event_type", "node_id", "packet_id",
              "packet_type", "src", "dst", "tx_id", "tx_node", "rx_node", "request_id", "next_hop",
              "attempt_index", "created_at", "size_bytes", "ttl", "hop_count", "cr_flag", "reason",
              "collision", "half_duplex")
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            src, seq = row["packet_id"]
            writer.writerow(dict(row, packet_id=f"{src}:{seq}"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topology", choices=("chain", "fork", "cycle", "grid", "rgg"), default="chain")
    parser.add_argument("--nodes", type=int, default=10, help="size of grid/RGG (10..50)")
    parser.add_argument("--seed", type=int, default=2597)
    parser.add_argument("--loss", type=float, default=0.0)
    parser.add_argument("--until-tick", type=int, help="inclusive horizon in microseconds")
    parser.add_argument("--trace", type=Path, help="optional CSV event log")
    args = parser.parse_args()
    try:
        result, rows = experiment(args.topology, args.nodes, args.seed, args.loss, args.until_tick)
        if args.trace:
            write_trace(args.trace, rows)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
