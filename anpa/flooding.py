"""Integration baseline. Forwarding policy belongs here, outside the channel."""
from .model import PacketType, RouteEntry, TICKS_PER_SECOND, integer
from .simulator import ProtocolContext


class Flooding:
    def __init__(self, context: ProtocolContext, *, jitter_ticks=200_000,
                 route_lifetime_ticks=300 * TICKS_PER_SECOND):
        self.ctx = context
        self.jitter_ticks = integer(jitter_ticks, "jitter_ticks")
        self.route_lifetime_ticks = integer(route_lifetime_ticks, "route_lifetime_ticks", 1)
        self._seen = set()

    def on_start(self):
        pass

    def on_send_result(self, request_id, status):
        # This baseline makes one attempt. The core records any BUSY or TTL rejection.
        pass

    def announce(self, ttl=16):
        # Integration fixture: one advertised entry (self), 24 + 12 bytes on air.
        payload = bytes([int(not self.ctx.node.is_critical)])
        packet = self.ctx.create_packet(None, PacketType.PERIODIC_UPDATE, ttl=ttl,
                                        size_bytes=36, payload=payload)
        self.originate(packet)
        return packet

    def send_data(self, destination, ttl=16, size_bytes=256):
        packet = self.ctx.create_packet(destination, PacketType.DATA, ttl=ttl, size_bytes=size_bytes)
        self.originate(packet)
        return packet

    def originate(self, packet):
        if packet.src != self.ctx.node.id or packet.hop_count or packet.uid in self._seen:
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
        # Only the origin's own advertisement carries an origin sequence and CR.
        # Old advertisements cannot displace newer ones. For one sequence choose
        # fewer hops, then the smaller neighbor ID to resolve a tie consistently.
        if packet.src == self.ctx.node.id or packet.ptype not in (
                PacketType.HELLO, PacketType.OFS, PacketType.PERIODIC_UPDATE):
            return
        table, now = self.ctx.node.routing_table, self.ctx.now_tick
        old = table.lookup(packet.src, now)
        if old is not None and old.seq_num is not None:
            if packet.sequence < old.seq_num:
                return
            if packet.sequence == old.seq_num and (packet.hop_count, sender) >= (old.hops, old.next_hop):
                return
        flag = packet.payload[0] if packet.payload[:1] in (b"\x00", b"\x01") else 1
        table.replace(RouteEntry(packet.src, sender, packet.hop_count, sender, now,
                                 now + self.route_lifetime_ticks, flag, packet.sequence), now)

    def on_packet(self, packet, metadata):
        if packet.uid in self._seen:
            self.ctx.record_drop(packet, "duplicate")
            return
        self._seen.add(packet.uid)
        self._learn(packet, metadata.previous_sender)
        if packet.dst == self.ctx.node.id:
            return
        if packet.ttl == 0:
            self.ctx.record_drop(packet, "ttl_expired")
            return
        if packet.ptype == PacketType.DATA:
            self._forward(packet)
        else:
            delay = int(self.ctx.random() * (self.jitter_ticks + 1))
            self.ctx.call_later(delay, lambda: self._forward(packet))
