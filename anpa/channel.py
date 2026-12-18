from collections import Counter, defaultdict
from dataclasses import dataclass
import math

from .events import Phase
from .model import Packet, SendStatus, TICKS_PER_SECOND, finite
from .topology import derive_seed


@dataclass(frozen=True, slots=True)
class ChannelConfig:
    range_m: float = 1000.0
    sound_speed_m_s: float = 1500.0
    bitrate_bps: float = 4800.0
    loss_probability: float = 0.0

    def __post_init__(self):
        for name in ("range_m", "sound_speed_m_s", "bitrate_bps"):
            if finite(getattr(self, name), name) <= 0:
                raise ValueError(f"{name} must be positive")
        if not 0 <= finite(self.loss_probability, "loss_probability") <= 1:
            raise ValueError("loss_probability must be in [0, 1]")


@dataclass(slots=True, eq=False)
class Reception:
    tx_id: int
    sender: int
    receiver: int
    next_hop: int | None
    packet: Packet
    attempt: int
    collision: bool = False
    half_duplex: bool = False


class AcousticChannel:
    """Track only intervals active at this tick. END always precedes START."""
    def __init__(self, sim, topology, config, seed):
        self.sim = sim
        self.config = config
        self.seed = seed
        self._active_tx = set()
        self._active_rx = defaultdict(list)
        self._attempts = Counter()
        self._links = {}
        positions = topology.positions
        for sender in sorted(positions):
            links = []
            for peer in sorted(positions):
                if sender == peer:
                    continue
                distance = math.dist(positions[sender], positions[peer])
                if distance <= config.range_m:
                    delay = math.ceil(distance * TICKS_PER_SECOND / config.sound_speed_m_s)
                    links.append((peer, delay))
            self._links[sender] = tuple(links)

    def start(self, sender, packet, next_hop, request_id):
        if packet.ttl == 0:
            return SendStatus.TTL_EXPIRED
        if sender in self._active_tx:
            return SendStatus.BUSY
        wire = packet.forward()
        duration = max(1, math.ceil(wire.size_bytes * 8 * TICKS_PER_SECOND / self.config.bitrate_bps))
        loop = self.sim._loop
        now = loop.now_tick
        self._active_tx.add(sender)
        for rx in self._active_rx[sender]:
            rx.half_duplex = True
        loop.at(now + duration, Phase.END, self._active_tx.remove, sender)
        key = (sender, packet.uid)
        self._attempts[key] += 1
        attempt = self._attempts[key]
        self.sim._started(sender, wire, request_id, next_hop, attempt)
        for receiver, delay in self._links[sender]:
            rx = Reception(request_id, sender, receiver, next_hop, wire, attempt)
            loop.at(now + delay, Phase.RX_START, self._begin_rx, rx)
            loop.at(now + delay + duration, Phase.END, self._end_rx, rx)
        return SendStatus.STARTED

    def _begin_rx(self, rx):
        active = self._active_rx[rx.receiver]
        if active:
            rx.collision = True
            for other in active:
                other.collision = True
        rx.half_duplex = rx.receiver in self._active_tx
        active.append(rx)

    def _end_rx(self, rx):
        self._active_rx[rx.receiver].remove(rx)
        reason = None
        if rx.half_duplex:
            reason = "half_duplex"
        elif rx.collision:
            reason = "collision"
        elif self.config.loss_probability:
            sample = derive_seed(self.seed, rx.sender, rx.receiver, *rx.packet.uid, rx.attempt)
            if sample < self.config.loss_probability * (1 << 64):
                reason = "random_loss"
        if reason:
            self.sim._record("DROP", rx.receiver, rx.packet, tx_id=rx.tx_id, tx_node=rx.sender,
                             rx_node=rx.receiver, reason=reason, collision=rx.collision,
                             half_duplex=rx.half_duplex)
        elif rx.next_hop is None or rx.next_hop == rx.receiver:
            self.sim._loop.at(self.sim.now_tick, Phase.DELIVERY, self.sim._received, rx)
