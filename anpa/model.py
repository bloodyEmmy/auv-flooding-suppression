"""Local data available to a routing protocol. All timestamps are in microseconds."""
from dataclasses import dataclass, replace
from enum import StrEnum
import math

TICKS_PER_SECOND = 1_000_000


def integer(value, name, minimum=0):
    if type(value) is not int or value < minimum:
        raise ValueError(f"{name} must be an integer >= {minimum}")
    return value


def finite(value, name):
    if type(value) not in (int, float) or not math.isfinite(value):
        raise ValueError(f"{name} must be a finite number")
    return value


class PacketType(StrEnum):
    DATA = "DATA"
    REQ = "REQ"
    OFS = "OFS"
    HELLO = "HELLO"
    PERIODIC_UPDATE = "PERIODIC_UPDATE"


class SendStatus(StrEnum):
    STARTED = "STARTED"
    BUSY = "BUSY"
    TTL_EXPIRED = "TTL_EXPIRED"


class TTLExpired(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class Packet:
    src: int
    dst: int | None
    ptype: PacketType
    sequence: int = 0
    payload: bytes = b""
    ttl: int = 16
    hop_count: int = 0
    created_tick: int = 0
    size_bytes: int = 64

    def __post_init__(self):
        for name in ("src", "sequence", "ttl", "hop_count", "created_tick"):
            integer(getattr(self, name), name)
        if self.dst is not None:
            integer(self.dst, "dst")
        if not isinstance(self.ptype, PacketType):
            raise ValueError("ptype must be a PacketType")
        if self.ptype == PacketType.DATA and self.dst in (None, self.src):
            raise ValueError("DATA requires a different destination")
        integer(self.size_bytes, "size_bytes", 1)
        if not isinstance(self.payload, bytes) or len(self.payload) > self.size_bytes:
            raise ValueError("size_bytes must accommodate the immutable payload")

    @property
    def uid(self):
        return self.src, self.sequence

    def forward(self):
        if self.ttl == 0:
            raise TTLExpired("TTL exhausted")
        return replace(self, ttl=self.ttl - 1, hop_count=self.hop_count + 1)


@dataclass(frozen=True, slots=True)
class RouteEntry:
    destination: int
    next_hop: int
    hops: int
    learned_from: int
    updated_tick: int
    expires_tick: int
    cr_flag: int = 1
    seq_num: int | None = None

    def __post_init__(self):
        for name in ("destination", "next_hop", "learned_from", "updated_tick"):
            integer(getattr(self, name), name)
        integer(self.hops, "hops", 1)
        integer(self.expires_tick, "expires_tick", self.updated_tick + 1)
        if integer(self.cr_flag, "cr_flag") > 1:
            raise ValueError("cr_flag must be 0 or 1")
        if self.seq_num is not None:
            integer(self.seq_num, "seq_num")


@dataclass(frozen=True, slots=True)
class RouteChange:
    old: RouteEntry | None
    new: RouteEntry | None

    @property
    def hops_changed(self):
        return self.old is None or self.new is None or self.old.hops != self.new.hops

    @property
    def next_hop_changed(self):
        return self.old is None or self.new is None or self.old.next_hop != self.new.next_hop


class RoutingTable:
    def __init__(self):
        self._entries: dict[int, RouteEntry] = {}

    def lookup(self, destination, now_tick):
        integer(destination, "destination")
        integer(now_tick, "now_tick")
        entry = self._entries.get(destination)
        if entry and entry.expires_tick <= now_tick:
            del self._entries[destination]
            return None
        return entry

    def replace(self, entry, now_tick):
        integer(now_tick, "now_tick")
        if not isinstance(entry, RouteEntry) or not entry.updated_tick <= now_tick < entry.expires_tick:
            raise ValueError("entry must be current at now_tick")
        old = self.lookup(entry.destination, now_tick)
        self._entries[entry.destination] = entry
        return RouteChange(old, entry)

    def invalidate(self, destination):
        old = self._entries.pop(integer(destination, "destination"), None)
        return RouteChange(old, None) if old else None

    def invalidate_next_hop(self, neighbor):
        integer(neighbor, "neighbor")
        return tuple(self.invalidate(dst) for dst in sorted(self._entries)
                     if self._entries[dst].next_hop == neighbor)

    def expire(self, now_tick):
        integer(now_tick, "now_tick")
        return tuple(self.invalidate(dst) for dst in sorted(self._entries)
                     if self._entries[dst].expires_tick <= now_tick)

    def snapshot(self, now_tick):
        self.expire(now_tick)
        return tuple(self._entries[dst] for dst in sorted(self._entries))


@dataclass(frozen=True, slots=True)
class NeighborObservation:
    neighbor_id: int
    last_heard_tick: int


class Node:
    __slots__ = ("_id", "is_critical", "routing_table", "_neighbors", "_tx", "_rx")

    def __init__(self, node_id: int, is_critical: bool = False):
        self._id = integer(node_id, "node ID")
        self.is_critical = is_critical
        self.routing_table = RoutingTable()
        self._neighbors: dict[int, int] = {}
        self._tx = 0
        self._rx = 0

    @property
    def id(self):
        return self._id

    @property
    def tx_count(self):
        return self._tx

    @property
    def rx_count(self):
        return self._rx

    def neighbor_snapshot(self):
        return tuple(NeighborObservation(peer, self._neighbors[peer])
                     for peer in sorted(self._neighbors))

    def _heard(self, sender, tick):
        self._neighbors[sender] = tick
        self._rx += 1
