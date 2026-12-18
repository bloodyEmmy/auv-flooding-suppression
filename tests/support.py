from anpa import ChannelConfig, NetworkSimulator, PacketType, PhysicalTopology


class Probe:
    def __init__(self, ctx):
        self.ctx = ctx
        self.received = []
        self.results = []

    def on_start(self):
        pass

    def on_packet(self, packet, metadata):
        self.received.append((packet, metadata))

    def on_send_result(self, request_id, status):
        self.results.append((request_id, status))

    def send(self, size=100, next_hop=None, ttl=4):
        packet = self.ctx.create_packet(None, PacketType.HELLO, size_bytes=size, ttl=ttl)
        return self.ctx.send(packet, next_hop)


def probes(coords, **channel):
    topology = PhysicalTopology((i, *xy) for i, xy in enumerate(coords))
    config = ChannelConfig(**dict({"range_m": 1500, "bitrate_bps": 8000}, **channel))
    sim = NetworkSimulator(topology, config, seed=2597)
    return sim, [sim.attach_protocol(i, Probe) for i in sim.nodes]


def drops(sim, reason, node):
    return [r for r in sim.trace if r.get("reason") == reason and r["node_id"] == node]
