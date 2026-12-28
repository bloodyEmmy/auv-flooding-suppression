import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from analysis.calculate_metrics import calculate_metrics, read_events
from anpa.demo import experiment, write_trace
from anpa.logging_utils import write_log


class TraceMetricsTests(unittest.TestCase):
    def test_demo_exports(self):
        cases = [dict(name="chain"), dict(name="fork"), dict(name="cycle"),
                 dict(name="cycle", seed=2598), dict(until_tick=0),
                 dict(until_tick=30_000_000), dict(until_tick=33_080_001),
                 dict(name="grid", count=20), dict(name="rgg", count=50, loss=0.01)]
        with TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "trace.csv"
            log_path = Path(tmp) / "trace.jsonl"
            for case in cases:
                with self.subTest(case=case):
                    result, rows = experiment(**case)
                    write_trace(csv_path, rows)
                    self.assertEqual(calculate_metrics(read_events(csv_path)), result["metrics"])
                    for level in ("info", "debug"):
                        write_log(log_path, rows, level=level, fmt="jsonl")
                        self.assertEqual(calculate_metrics(read_events(log_path)), result["metrics"])

    def test_first_delivery_and_repeated_transmission(self):
        data = dict(packet_id="0:1", packet_type="DATA", event_type="GENERATE", time_tick=0)
        tx = dict(packet_id="1:0", packet_type="OFS", event_type="TX_START",
                  tx_id=1, time_tick=2, size_bytes=36)
        rows = [data, dict(data, packet_id="0:2"), tx, tx, dict(tx, tx_id=2, time_tick=3),
                dict(data, event_type="DELIVER", time_tick=1_000_000),
                dict(data, event_type="DELIVER", time_tick=2_000_000)]
        self.assertEqual(calculate_metrics(rows), dict(generated_data=2, delivered_data=1,
                         pdr_pct=50, mean_delay_s=1, overhead_packets=2, overhead_bytes=72))

    def test_empty(self):
        self.assertEqual(calculate_metrics([]), dict(generated_data=0, delivered_data=0,
                         pdr_pct=None, mean_delay_s=None, overhead_packets=0, overhead_bytes=0))

    def test_incomplete_trace(self):
        with self.assertRaisesRegex(ValueError, "GENERATE"):
            calculate_metrics([dict(packet_type="DATA", packet_id="1:0",
                                    event_type="DELIVER", time_tick=5)])

    def test_conflicting_tx(self):
        tx = dict(packet_id="1:0", packet_type="OFS", event_type="TX_START",
                  tx_id=1, time_tick=2, size_bytes=36)
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            calculate_metrics([tx, dict(tx, size_bytes=48)])
