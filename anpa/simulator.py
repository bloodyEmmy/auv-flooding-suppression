from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from functools import partial
from itertools import count
import random
from types import MappingProxyType
from typing import Protocol

from .channel import AcousticChannel, ChannelConfig
from .events import EventHandle, EventLoop, Phase
from .model import Node, Packet, PacketType, SendStatus, TICKS_PER_SECOND, integer
from .topology import PhysicalTopology, Seeds, derive_seed


@dataclass(frozen=True, slots=True)
class ReceiveMetadata:
    previous_sender: int
    received_tick: int


class RoutingProtocol(Protocol):
    def on_start(self) -> None: ...
    def on_packet(self, packet: Packet, metadata: ReceiveMetadata) -> None: ...
    def on_send_result(self, request_id: int, status: SendStatus) -> None: ...


class ProtocolContext:
    """Capabilities of one modem. Scenario controls and global topology stay in the runner."""
    __slots__ = ("_node", "_rng", "_clock", "_create", "_send", "_later", "_drop")

    def __init__(self, node, seed, *, clock, create, send, later, drop):
        self._node = node
        self._rng = random.Random(seed)
        self._clock = clock
        self._create = create
        self._send = send
        self._later = later
        self._drop = drop

    @property
    def node(self) -> Node:
        return self._node

    @property
    def now_tick(self) -> int:
        return self._clock()

    def create_packet(self, dst, ptype, *, payload=b"", ttl=16, size_bytes) -> Packet:
        return self._create(dst, ptype, payload, ttl, size_bytes)

    def send(self, packet: Packet, next_hop: int | None = None) -> int:
        return self._send(packet, next_hop)

    def call_later(self, delay_ticks: int, callback: Callable[[], None]) -> EventHandle:
        return self._later(delay_ticks, callback)

    def random(self) -> float:
        return self._rng.random()

    def record_drop(self, packet, reason):
        self._drop(packet, reason)


class NetworkSimulator:
    def __init__(self, topology: PhysicalTopology, config=None, seed=0):
        self.seeds = seed if isinstance(seed, Seeds) else Seeds.from_master(seed)
        self._loop = EventLoop()
        self.nodes = MappingProxyType({i: Node(i) for i in sorted(topology.positions)})
        self._protocols = {}
        self._sequences = Counter()
        self._requests = count(1)
        self._known = {i: {} for i in self.nodes}
        self._generated = set()
        self._delays = {}
        self._overhead_packets = self._overhead_bytes = 0
        self.trace = []
        self._channel = AcousticChannel(self, topology, config or ChannelConfig(), self.seeds.channel)

    @property
    def now_tick(self):
        return self._loop.now_tick

    def attach_protocol(self, node_id, factory: Callable[[ProtocolContext], RoutingProtocol]):
        integer(node_id, "node ID")
        if node_id in self._protocols:
            raise ValueError("protocol already attached")
        node = self.nodes[node_id]
        ctx = ProtocolContext(node, derive_seed(self.seeds.protocol, node_id),
                              clock=lambda: self.now_tick, create=partial(self._create, node_id),
                              send=partial(self._request, node_id), later=self.schedule_after,
                              drop=partial(self._protocol_drop, node_id))
        protocol = factory(ctx)
        for name in ("on_start", "on_packet", "on_send_result"):
            if not callable(getattr(protocol, name, None)):
                raise TypeError(f"protocol requires {name}")
        self.schedule_at(self.now_tick, protocol.on_start)
        self._protocols[node_id] = protocol
        return protocol

    def schedule_at(self, at_tick, callback, *args):
        return self._loop.at(at_tick, Phase.TIMER, callback, *args)

    def schedule_after(self, delay_ticks, callback, *args):
        return self.schedule_at(self.now_tick + integer(delay_ticks, "delay_ticks"), callback, *args)

    def run(self, until_tick=None, max_events=1_000_000):
        return self._loop.run(until_tick, max_events)

    def _create(self, src, dst, ptype, payload, ttl, size_bytes):
        packet = Packet(src, dst, ptype, sequence=self._sequences[src], payload=payload,
                        ttl=ttl, size_bytes=size_bytes, created_tick=self.now_tick)
        self._sequences[src] += 1
        self._known[src][id(packet)] = packet
        if ptype == PacketType.DATA:
            self._generated.add(packet.uid)
        self._record("GENERATE", src, packet)
        return packet

    def _check_local(self, node, packet):
        if not isinstance(packet, Packet) or self._known[node].get(id(packet)) is not packet:
            raise ValueError("send requires a packet created or received by this node")

    def _request(self, sender, packet, next_hop):
        self._check_local(sender, packet)
        if next_hop is not None:
            integer(next_hop, "next_hop")
        request_id = next(self._requests)
        self._loop.at(self.now_tick, Phase.TX_START, self._transmit, sender, packet, next_hop, request_id)
        return request_id

    def _protocol_drop(self, node, packet, reason):
        self._check_local(node, packet)
        self._record("DROP", node, packet, reason=reason)

    def _transmit(self, sender, packet, next_hop, request_id):
        status = self._channel.start(sender, packet, next_hop, request_id)
        if status != SendStatus.STARTED:
            self._record("DROP", sender, packet, request_id=request_id, reason=status.value.lower())
        self._protocols[sender].on_send_result(request_id, status)

    def _started(self, sender, wire, request_id, next_hop, attempt):
        self.nodes[sender]._tx += 1
        if wire.ptype != PacketType.DATA:
            self._overhead_packets += 1
            self._overhead_bytes += wire.size_bytes
        self._record("TX_START", sender, wire, tx_id=request_id, request_id=request_id,
                     tx_node=sender, next_hop=next_hop, attempt_index=attempt)

    def _received(self, rx):
        receiver, packet = rx.receiver, rx.packet
        self.nodes[receiver]._heard(rx.sender, self.now_tick)
        self._known[receiver][id(packet)] = packet
        fields = dict(tx_id=rx.tx_id, tx_node=rx.sender, rx_node=receiver)
        self._record("RX_SUCCESS", receiver, packet, **fields)
        if (packet.ptype == PacketType.DATA and receiver == packet.dst
                and packet.uid in self._generated and packet.uid not in self._delays):
            self._delays[packet.uid] = self.now_tick - packet.created_tick
            self._record("DELIVER", receiver, packet, **fields)
        protocol = self._protocols.get(receiver)
        if protocol is not None:
            protocol.on_packet(packet, ReceiveMetadata(rx.sender, self.now_tick))

    def _record(self, event_type, node_id, packet, **fields):
        phase = self._loop.phase
        self.trace.append(dict(event_id=len(self.trace) + 1, time_tick=self.now_tick,
                               time_s=self.now_tick / TICKS_PER_SECOND,
                               phase=phase.name if phase is not None else "SETUP",
                               event_type=event_type, node_id=node_id, packet_id=packet.uid,
                               packet_type=packet.ptype.value, src=packet.src, dst=packet.dst,
                               ttl=packet.ttl, hop_count=packet.hop_count, size_bytes=packet.size_bytes,
                               created_at=packet.created_tick / TICKS_PER_SECOND,
                               cr_flag=int(not self.nodes[node_id].is_critical), **fields))

    def snapshot_metrics(self):
        generated, delivered = len(self._generated), len(self._delays)
        mean_delay = sum(self._delays.values()) / (delivered * TICKS_PER_SECOND) if delivered else None
        return MappingProxyType(dict(generated_data=generated, delivered_data=delivered,
                                     pdr_pct=100 * delivered / generated if generated else None,
                                     mean_delay_s=mean_delay,
                                     overhead_packets=self._overhead_packets, overhead_bytes=self._overhead_bytes))
