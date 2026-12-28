"""Calculate metrics from one anpa.demo CSV or JSONL trace."""
import argparse
import csv
import json
from pathlib import Path

TICKS_PER_SECOND = 1_000_000
FIELDS = {"event_type", "packet_type", "packet_id", "time_tick", "tx_id", "size_bytes"}


def read_events(path):
    path = Path(path)
    with path.open(encoding="utf-8-sig", newline="") as stream:
        if path.suffix.lower() == ".csv":
            reader = csv.DictReader(stream)
            missing = FIELDS.difference(reader.fieldnames or [])
            if missing:
                raise ValueError(f"Missing columns: {sorted(missing)}")
            yield from reader
        elif path.suffix.lower() == ".jsonl":
            for line in stream:
                if line.strip():
                    event = json.loads(line)
                    if not isinstance(event, dict):
                        raise ValueError("Expected a JSON object per line")
                    yield event
        else:
            raise ValueError("Expected .csv or .jsonl")


def number(value):
    if type(value) is int and value >= 0:
        return value
    if isinstance(value, str) and value.isdecimal():
        return int(value)
    raise ValueError(f"Invalid nonnegative integer: {value!r}")


def calculate_metrics(events):
    generated, delivered, transmissions = {}, {}, {}
    for index, row in enumerate(events, 1):
        try:
            kind, ptype, pid = row["event_type"], row["packet_type"], row["packet_id"]
            tick = number(row["time_tick"])
            if not kind or not ptype or not pid:
                raise ValueError("Missing event or packet information")
            if ptype == "DATA" and kind == "GENERATE":
                if generated.setdefault(pid, tick) != tick:
                    raise ValueError("Conflicting generation times")
            elif ptype == "DATA" and kind == "DELIVER":
                delivered[pid] = min(tick, delivered.get(pid, tick))
            elif ptype != "DATA" and kind == "TX_START":
                tx = number(row["tx_id"])
                size = number(row["size_bytes"])
                record = (tick, pid, ptype, size)
                if transmissions.setdefault(tx, record) != record:
                    raise ValueError("Conflicting transmission IDs")
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"Event {index}: {exc}") from exc

    delay_ticks = 0
    for pid, tick in delivered.items():
        if pid not in generated or tick < generated[pid]:
            raise ValueError(f"Missing or late GENERATE for {pid}")
        delay_ticks += tick - generated[pid]
    n, d = len(generated), len(delivered)
    return dict(generated_data=n, delivered_data=d, pdr_pct=100*d/n if n else None,
                mean_delay_s=delay_ticks/(d*TICKS_PER_SECOND) if d else None,
                overhead_packets=len(transmissions),
                overhead_bytes=sum(record[3] for record in transmissions.values()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    parser.add_argument("--check", type=Path, help="Compare with the demo JSON summary")
    args = parser.parse_args()
    try:
        metrics = calculate_metrics(read_events(args.trace))
        print(json.dumps(metrics, indent=2))
        if args.check:
            expected = json.loads(args.check.read_text(encoding="utf-8-sig"))["metrics"]
            if not isinstance(expected, dict):
                raise ValueError("Invalid metrics object")
            differences = [k for k, v in metrics.items() if k not in expected or expected[k] != v]
            if differences:
                parser.exit(1, "Mismatch: " + ", ".join(differences) + "\n")
    except (OSError, KeyError, TypeError, ValueError, csv.Error) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
