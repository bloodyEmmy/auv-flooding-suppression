import json

INFO_EVENT_TYPES = (
    "GENERATE",
    "TX_START",
    "DELIVER",
    "DROP",
    "ROUTE_UPDATE",
    "SUPPRESS",
    "PHASE_CHANGE",
    "NODE_JOIN",
    "NODE_LEAVE",
    "LINK_DOWN",
    "LINK_UP",
)

VALID_LEVELS = ("info", "debug")
VALID_FORMATS = ("text", "jsonl")


def _format_packet_id(packet_id):
    if isinstance(packet_id, tuple):
        src, seq = packet_id
        return f"{src}:{seq}"
    return str(packet_id)


def _format_node(node_id):
    return f"Node-{node_id:02d}"


def _include_row(row, level):
    if level == "debug":
        return True
    if row["event_type"] not in INFO_EVENT_TYPES:
        return False
    if row["event_type"] == "DROP" and row.get("reason") == "duplicate":
        return False
    return True


def format_event_text(row):
    time_part = f"[t={row['time_s']:.3f}]"
    node_part = _format_node(row["node_id"])
    event_type = row["event_type"]
    pkt_id = _format_packet_id(row["packet_id"])
    pkt_part = f"{row['packet_type']}({pkt_id})"

    if event_type == "GENERATE":
        dst = row.get("dst")
        target = _format_node(dst) if dst is not None else "broadcast"
        return (
            f"{time_part} {node_part} GENERATE {pkt_part} "
            f"dst={target} ttl={row['ttl']} size={row['size_bytes']}B"
        )

    if event_type == "TX_START":
        next_hop = row.get("next_hop")
        target = _format_node(next_hop) if next_hop is not None else "broadcast"
        return (
            f"{time_part} {node_part} TX_START {pkt_part} -> {target} "
            f"ttl={row['ttl']} size={row['size_bytes']}B"
        )

    if event_type == "RX_SUCCESS":
        sender = _format_node(row["tx_node"])
        return (
            f"{time_part} {node_part} RX_SUCCESS {pkt_part} "
            f"from {sender} hops={row['hop_count']} ttl={row['ttl']}"
        )

    if event_type == "DELIVER":
        sender = _format_node(row["src"])
        delay = row["time_s"] - row["created_at"]
        return (
            f"{time_part} {node_part} DELIVER {pkt_part} "
            f"from {sender} hops={row['hop_count']} delay={delay:.3f}s"
        )

    if event_type == "DROP":
        reason = row.get("reason", "unknown")
        tx_node = row.get("tx_node")
        if tx_node is not None:
            sender = _format_node(tx_node)
            return f"{time_part} {node_part} DROP {pkt_part} from {sender} reason={reason}"
        return f"{time_part} {node_part} DROP {pkt_part} reason={reason}"

    reason = row.get("reason")
    if reason is not None:
        return f"{time_part} {node_part} {event_type} {pkt_part} reason={reason}"
    return f"{time_part} {node_part} {event_type} {pkt_part}"


def format_event_jsonl(row):
    record = dict(row)
    record["packet_id"] = _format_packet_id(row["packet_id"])
    return json.dumps(record, sort_keys=True)


def format_trace(rows, level="info", fmt="text"):
    if level not in VALID_LEVELS:
        raise ValueError("level must be 'info' or 'debug'")
    if fmt not in VALID_FORMATS:
        raise ValueError("fmt must be 'text' or 'jsonl'")

    formatter = format_event_text if fmt == "text" else format_event_jsonl
    lines = []
    for row in rows:
        if _include_row(row, level):
            lines.append(formatter(row))
    return lines


def write_log(path, rows, level="info", fmt="text"):
    lines = format_trace(rows, level=level, fmt=fmt)
    with path.open("w", encoding="utf-8", newline="\n") as stream:
        for line in lines:
            stream.write(line + "\n")