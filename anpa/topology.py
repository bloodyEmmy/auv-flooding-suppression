from dataclasses import dataclass
from hashlib import sha256
import math
import random
from types import MappingProxyType

from .model import finite, integer


def derive_seed(seed, *parts):
    # All labels are internal constants, all indexes are integers.
    key = "/".join(map(str, (seed, *parts))).encode("ascii")
    return int.from_bytes(sha256(key).digest()[:8], "big")


@dataclass(frozen=True, slots=True)
class Seeds:
    topology: int
    traffic: int
    channel: int
    protocol: int

    def __post_init__(self):
        for value in (self.topology, self.traffic, self.channel, self.protocol):
            integer(value, "seed")

    @classmethod
    def from_master(cls, master):
        integer(master, "master seed")
        return cls(*(derive_seed(master, label) for label in ("topology", "traffic", "channel", "protocol")))


class PhysicalTopology:
    def __init__(self, coordinates=()):
        self._positions = {}
        for node_id, x, y in coordinates:
            self.add_node(node_id, x, y)

    @property
    def positions(self):
        return MappingProxyType(self._positions)

    def add_node(self, node_id, x, y):
        integer(node_id, "node ID")
        if node_id in self._positions:
            raise ValueError("duplicate node ID")
        self._positions[node_id] = (finite(x, "x"), finite(y, "y"))


def grid(count, spacing_m=800.0):
    integer(count, "count", 1)
    if finite(spacing_m, "spacing_m") <= 0:
        raise ValueError("spacing_m must be positive")
    width = math.ceil(math.sqrt(count))
    return PhysicalTopology((i, (i % width) * spacing_m, (i // width) * spacing_m)
                            for i in range(count))


def rgg(count, side_m=3000.0, seed=0):
    """Uniform independent positions. The channel range determines edges."""
    integer(count, "count", 1)
    if finite(side_m, "side_m") <= 0:
        raise ValueError("side_m must be positive")
    rng = random.Random(integer(seed, "topology seed"))
    return PhysicalTopology((i, rng.uniform(0, side_m), rng.uniform(0, side_m))
                            for i in range(count))


def control_topology(name):
    # With range 1000 m these have exactly the edges in the integration report.
    fixtures = {
        "chain": [(0, 0), (900, 0), (1800, 0), (2700, 0)],
        "fork": [(-900, 0), (0, 0), (600, 650), (600, -650)],
        "cycle": [(0, 0), (900, 0), (900, 900), (0, 900)],
    }
    return PhysicalTopology((i, x, y) for i, (x, y) in enumerate(fixtures[name]))
