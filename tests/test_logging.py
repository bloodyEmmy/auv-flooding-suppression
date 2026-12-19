from contextlib import redirect_stdout
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from anpa.demo import experiment, main
from anpa.logging_utils import format_event_jsonl, format_event_text, format_trace, write_log


class LoggingUtilsTests(unittest.TestCase):
    def test_info_hides_rx_and_duplicates_while_debug_keeps_all(self):
        _, rows = experiment("cycle", seed=2598)
        info_lines = format_trace(rows, level="info", fmt="text")
        debug_lines = format_trace(rows, level="debug", fmt="text")

        self.assertEqual(len(debug_lines), len(rows))
        self.assertLess(len(info_lines), len(debug_lines))
        self.assertFalse(any("RX_SUCCESS" in line for line in info_lines))
        self.assertFalse(any("reason=duplicate" in line for line in info_lines))
        self.assertTrue(any("RX_SUCCESS" in line for line in debug_lines))
        self.assertTrue(any("reason=duplicate" in line for line in debug_lines))
        self.assertTrue(any("TX_START" in line for line in info_lines))
        self.assertTrue(any("DELIVER" in line for line in info_lines))

    def test_info_keeps_collision_and_no_route_drops(self):
        _, rows = experiment("cycle", seed=2597)
        info_lines = format_trace(rows, level="info", fmt="text")

        self.assertTrue(any("reason=collision" in line for line in info_lines))
        self.assertTrue(any("reason=no_route" in line for line in info_lines))

    def test_text_format_contains_time_node_and_reason(self):
        row = {
            "time_s": 12.45,
            "node_id": 7,
            "event_type": "SUPPRESS",
            "packet_type": "OFS",
            "packet_id": (7, 2),
            "reason": "cr_flag!=0",
        }
        line = format_event_text(row)
        self.assertEqual(line, "[t=12.450] Node-07 SUPPRESS OFS(7:2) reason=cr_flag!=0")

    def test_jsonl_format_is_valid_and_deterministic(self):
        _, rows = experiment("chain")
        first = format_trace(rows, level="debug", fmt="jsonl")
        second = format_trace(rows, level="debug", fmt="jsonl")
        self.assertEqual(first, second)

        parsed = [json.loads(line) for line in first]
        self.assertEqual(len(parsed), len(rows))
        self.assertEqual(parsed[0]["packet_id"], "3:0")
        self.assertEqual(parsed[-1]["event_type"], "DELIVER")

    def test_invalid_level_and_format_raise(self):
        with self.assertRaises(ValueError):
            format_trace([], level="warn", fmt="text")
        with self.assertRaises(ValueError):
            format_trace([], level="info", fmt="xml")

    def test_write_log_saves_file(self):
        _, rows = experiment("chain")
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "run.jsonl"
            write_log(path, rows, level="debug", fmt="jsonl")
            content = path.read_text(encoding="utf-8").splitlines()
        self.assertEqual(content, [format_event_jsonl(r) for r in rows])

    def test_cli_modes(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            main(["--topology", "chain"])
        summary = json.loads(buf.getvalue())
        self.assertEqual(summary["metrics"]["delivered_data"], 1)

        buf = io.StringIO()
        with redirect_stdout(buf):
            main(["--topology", "chain", "--log-level", "info", "--log-format", "text"])
        lines = buf.getvalue().splitlines()
        self.assertTrue(lines[0].startswith("[t=0.000]"))
        self.assertTrue(any("DELIVER DATA(0:0)" in line for line in lines))

        buf = io.StringIO()
        with redirect_stdout(buf):
            main(["--topology", "chain", "--log-level", "debug", "--log-format", "jsonl"])
        jsonl_lines = buf.getvalue().splitlines()
        self.assertTrue(len(jsonl_lines) > 0)
        self.assertEqual(json.loads(jsonl_lines[-1])["event_type"], "DELIVER")

        with TemporaryDirectory() as tmp:
            log_path = Path(tmp) / "chain.jsonl"
            buf = io.StringIO()
            with redirect_stdout(buf):
                main(["--topology", "chain", "--log-format", "jsonl", "--log-file", str(log_path)])
            summary = json.loads(buf.getvalue())
            self.assertEqual(summary["metrics"]["delivered_data"], 1)
            saved = log_path.read_text(encoding="utf-8").splitlines()
            self.assertTrue(len(saved) > 0)
            self.assertEqual(json.loads(saved[-1])["event_type"], "DELIVER")


if __name__ == "__main__":
    unittest.main()