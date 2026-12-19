from functools import partial

from .model import PacketType, RouteEntry, TICKS_PER_SECOND, integer
from .simulator import ProtocolContext

CONTROL_PACKET_TYPES = (
    PacketType.HELLO,
    PacketType.OFS,
    PacketType.PERIODIC_UPDATE,
)

DEFAULT_TTL = 16
DEFAULT_DATA_SIZE_BYTES = 256
DEFAULT_ANNOUNCE_SIZE_BYTES = 36
DEFAULT_HELLO_SIZE_BYTES = 20
DEFAULT_JITTER_TICKS = 200_000
DEFAULT_ROUTE_LIFETIME_TICKS = 300 * TICKS_PER_SECOND


def _extract_cr_flag(payload):
    if len(payload) >= 1 and payload[0] in (0, 1):
        return payload[0]
    return 1


class Flooding:
    def __init__(
        self,
        context: ProtocolContext,
        *,
        jitter_ticks=DEFAULT_JITTER_TICKS,
        route_lifetime_ticks=DEFAULT_ROUTE_LIFETIME_TICKS,
    ):
        self.ctx = context
        self.jitter_ticks = integer(jitter_ticks, "jitter_ticks")
        self.route_lifetime_ticks = integer(route_lifetime_ticks, "route_lifetime_ticks", 1)
        self._seen = set()

    def on_start(self):
        pass

    def on_send_result(self, request_id, status):
        pass

    def _local_cr_payload(self):
        cr_flag = 0 if self.ctx.node.is_critical else 1
        return bytes([cr_flag])

    def announce(self, ttl=DEFAULT_TTL):
        packet = self.ctx.create_packet(
            None,
            PacketType.PERIODIC_UPDATE,
            ttl=ttl,
            size_bytes=DEFAULT_ANNOUNCE_SIZE_BYTES,
            payload=self._local_cr_payload(),
        )
        self.originate(packet)
        return packet

    def send_hello(self, ttl=1):
        packet = self.ctx.create_packet(
            None,
            PacketType.HELLO,
            ttl=ttl,
            size_bytes=DEFAULT_HELLO_SIZE_BYTES,
            payload=self._local_cr_payload(),
        )
        self.originate(packet)
        return packet

    def send_data(self, destination, ttl=DEFAULT_TTL, size_bytes=DEFAULT_DATA_SIZE_BYTES):
        packet = self.ctx.create_packet(
            destination,
            PacketType.DATA,
            ttl=ttl,
            size_bytes=size_bytes,
        )
        self.originate(packet)
        return packet

    def originate(self, packet):
        if packet.src != self.ctx.node.id or packet.hop_count != 0 or packet.uid in self._seen:
            raise ValueError("originate requires a new local packet")
        self._forward(packet)
        self._seen.add(packet.uid)

    def _forward(self, packet):
        if packet.ttl == 0:
            self.ctx.record_drop(packet, "ttl_expired")
            return

        if packet.ptype == PacketType.DATA:
            entry = self.ctx.node.routing_table.lookup(packet.dst, self.ctx.now_tick)
            if entry is None:
                self.ctx.record_drop(packet, "no_route")
                return
            self.ctx.send(packet, next_hop=entry.next_hop)
        else:
            self.ctx.send(packet)

    def _learn(self, packet, sender):
        if packet.src == self.ctx.node.id:
            return False
        if packet.ptype not in CONTROL_PACKET_TYPES:
            return False

        table = self.ctx.node.routing_table
        now = self.ctx.now_tick
        old = table.lookup(packet.src, now)

        if old is not None and old.seq_num is not None:
            if packet.sequence < old.seq_num:
                return False
            if packet.sequence == old.seq_num:
                if (packet.hop_count, sender) >= (old.hops, old.next_hop):
                    return False

        cr_flag = _extract_cr_flag(packet.payload)
        entry = RouteEntry(
            destination=packet.src,
            next_hop=sender,
            hops=packet.hop_count,
            learned_from=sender,
            updated_tick=now,
            expires_tick=now + self.route_lifetime_ticks,
            cr_flag=cr_flag,
            seq_num=packet.sequence,
        )
        table.replace(entry, now)
        return True

    def on_packet(self, packet, metadata):
        self._learn(packet, metadata.previous_sender)

        if packet.uid in self._seen:
            self.ctx.record_drop(packet, "duplicate")
            return
        self._seen.add(packet.uid)

        if packet.dst == self.ctx.node.id:
            return
        if packet.ttl == 0:
            self.ctx.record_drop(packet, "ttl_expired")
            return

        if packet.ptype == PacketType.DATA:
            self._forward(packet)
            return

        delay = int(self.ctx.random() * (self.jitter_ticks + 1))
        self.ctx.call_later(delay, partial(self._forward, packet))