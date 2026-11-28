import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

from event_relay import (
    Delivery,
    Destination,
    Field,
    WindowInputError,
    correlate_windows,
)

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent


def coverage_destination(root, name="coverage"):
    return Destination(name, root / f"{name}.jsonl", [
        Field(("window_start",), "window_start", True),
        Field(("window_end",), "window_end", True),
        Field(("status",), "status", True),
        Field(("start_gap",), "start_gap", True),
        Field(("finish_gap",), "finish_gap", True),
    ])


def alert_destination(root, name="alerts"):
    return Destination(name, root / f"{name}.jsonl", [
        Field(("window_start",), "window_start", True),
        Field(("window_end",), "window_end", True),
        Field(("key",), "key", True),
        Field(("start_t",), "start_t", True),
        Field(("start_seq",), "start_seq", True),
        Field(("deadline",), "deadline", True),
    ])


def read_rows(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_bytes().splitlines()]


class Recorder:
    """Feed wrapper that records pulls and can run hooks before each pull."""

    def __init__(self, items):
        self.items = list(items)
        self.pulled = 0
        self.hooks = {}

    def __iter__(self):
        return self

    def __next__(self):
        hook = self.hooks.get(self.pulled)
        if hook is not None:
            hook()
        if self.pulled >= len(self.items):
            raise StopIteration
        item = self.items[self.pulled]
        self.pulled += 1
        return item


class CorrelateWindowsBase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.coverage = coverage_destination(self.root)
        self.alerts = alert_destination(self.root)

    def run_windows(self, items, windows=((0, 100), (100, 200), (200, 300)),
                    timeout=10, feed=None, scratch=None):
        return correlate_windows(
            list(windows), feed if feed is not None else iter(items),
            self.alerts, self.coverage, timeout=timeout,
            scratch_dir=scratch if scratch is not None else self.root)

    def coverage_rows(self):
        return read_rows(self.coverage.path)

    def alert_rows(self):
        return read_rows(self.alerts.path)


class AcceptanceOneTest(CorrelateWindowsBase):
    """Reverse order plus retries, seal timing, gap flip, EOF semantics."""

    def base_items(self, gap=False):
        items = [
            {"type": "start", "key": "X", "t": 14},
            {"type": "finish", "key": "X", "t": 20},
            {"type": "start", "key": "X", "t": 10},
            {"type": "finish", "key": "X", "t": 24},
            {"type": "start", "key": "Y", "t": 30},
            {"type": "start", "key": "Y", "t": 30},
            {"type": "finish", "key": "Y", "t": 40},
        ]
        if gap:
            items.append({"type": "gap", "source": "finish", "lo": 39, "hi": 40})
        return items

    def test_full_input_reports_return_and_real_files(self):
        items = self.base_items() + [
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "start", "key": "Z", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},
            {"type": "watermark", "source": "start", "t": 200},
            {"type": "watermark", "source": "finish", "t": 200},
            {"type": "start", "key": "W", "t": 200},
        ]
        results = self.run_windows(items)

        self.assertEqual([r["window_start"] for r in results], [0, 100, 200])
        # Window one: X paired (both starts, two finishes), only the later of
        # the two identical Y starts times out.
        self.assertEqual(results[0]["alerts"], {"written": 1})
        self.assertEqual(results[0]["coverage"], Delivery("coverage", "written"))
        # Window two: a start exactly at the boundary, no finish.
        self.assertEqual(results[1]["alerts"], {"written": 1})
        # Window three never sealed: coverage only, no alerts.
        self.assertEqual(results[2]["alerts"], {})
        self.assertEqual(results[2]["coverage"], Delivery("coverage", "written"))

        self.assertEqual(self.coverage_rows(), [
            {"window_start": 0, "window_end": 100, "status": "complete",
             "start_gap": False, "finish_gap": False},
            {"window_start": 100, "window_end": 200, "status": "complete",
             "start_gap": False, "finish_gap": False},
            {"window_start": 200, "window_end": 300, "status": "unsealed",
             "start_gap": False, "finish_gap": False},
        ])
        self.assertEqual(self.alert_rows(), [
            {"window_start": 0, "window_end": 100, "key": "Y",
             "start_t": 30, "start_seq": 5, "deadline": 40},
            {"window_start": 100, "window_end": 200, "key": "Z",
             "start_t": 100, "start_seq": 8, "deadline": 110},
        ])

    def test_gap_flips_coverage_and_suppresses_alerts_but_not_window_two(self):
        items = self.base_items(gap=True) + [
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "start", "key": "Z", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},
            {"type": "watermark", "source": "start", "t": 200},
            {"type": "watermark", "source": "finish", "t": 200},
            {"type": "start", "key": "W", "t": 200},
        ]
        results = self.run_windows(items)
        self.assertEqual(results[0]["alerts"], {})
        self.assertEqual(results[1]["alerts"], {"written": 1})  # window two intact
        self.assertEqual(results[2]["alerts"], {})
        self.assertEqual(self.coverage_rows()[0], {
            "window_start": 0, "window_end": 100, "status": "gap",
            "start_gap": False, "finish_gap": True})
        # Only the untouched window-two timeout reaches the alert file.
        self.assertEqual([r["key"] for r in self.alert_rows()], ["Z"])

    def test_seal_delivers_before_next_pull_and_is_not_early(self):
        items = [
            {"type": "start", "key": "X", "t": 14},
            {"type": "finish", "key": "X", "t": 20},
            {"type": "start", "key": "X", "t": 10},
            {"type": "finish", "key": "X", "t": 24},
            {"type": "start", "key": "Y", "t": 30},
            {"type": "start", "key": "Y", "t": 30},
            {"type": "finish", "key": "Y", "t": 40},
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "start", "key": "Z", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},  # seals window one
            {"type": "watermark", "source": "start", "t": 200},
        ]
        expected_coverage = [{"window_start": 0, "window_end": 100,
                              "status": "complete", "start_gap": False,
                              "finish_gap": False}]
        expected_alerts = [{"window_start": 0, "window_end": 100, "key": "Y",
                            "start_t": 30, "start_seq": 5, "deadline": 40}]

        feed = Recorder(items)

        def after_start_watermark():
            # Only one source has reached 100: nothing may be published yet.
            self.assertEqual(read_rows(self.coverage.path), [])
            self.assertEqual(read_rows(self.alerts.path), [])

        def before_next_item():
            # Runs before pulling item 10, i.e. right after the second source
            # watermark sealed window one and before any further input.
            self.assertEqual(read_rows(self.coverage.path), expected_coverage)
            self.assertEqual(read_rows(self.alerts.path), expected_alerts)

        feed.hooks[8] = after_start_watermark   # before pulling item index 8
        feed.hooks[10] = before_next_item       # before pulling item index 10
        results = self.run_windows([], feed=feed)
        self.assertEqual(results[0]["alerts"], {"written": 1})

    def test_timing_with_trailing_start_inside_window_two(self):
        items = [
            {"type": "start", "key": "X", "t": 14},
            {"type": "finish", "key": "X", "t": 20},
            {"type": "start", "key": "X", "t": 10},
            {"type": "finish", "key": "X", "t": 24},
            {"type": "start", "key": "Y", "t": 30},
            {"type": "start", "key": "Y", "t": 30},
            {"type": "finish", "key": "Y", "t": 40},
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},
            {"type": "start", "key": "Z", "t": 100},
            {"type": "watermark", "source": "start", "t": 200},
            {"type": "watermark", "source": "finish", "t": 200},
            {"type": "start", "key": "W", "t": 200},
        ]
        results = self.run_windows(items)
        self.assertEqual(results[0]["alerts"], {"written": 1})
        self.assertEqual(results[1]["alerts"], {"written": 1})
        self.assertEqual([r["key"] for r in self.alert_rows()], ["Y", "Z"])

    def test_gap_touching_only_at_boundary_does_not_mark_window(self):
        items = [
            {"type": "gap", "source": "start", "lo": 100, "hi": 105},
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},
        ]
        results = self.run_windows(items)
        self.assertEqual(self.coverage_rows()[0]["status"], "complete")
        self.assertFalse(self.coverage_rows()[0]["start_gap"])
        self.assertEqual(results[0]["alerts"], {})

    def test_gap_crossing_windows_marks_each_intersected_window(self):
        items = [
            {"type": "gap", "source": "start", "lo": 50, "hi": 250},
            {"type": "watermark", "source": "start", "t": 300},
            {"type": "watermark", "source": "finish", "t": 300},
        ]
        results = self.run_windows(items)
        self.assertEqual([r["coverage"].status for r in results],
                         ["written", "written", "written"])
        self.assertEqual([row["status"] for row in self.coverage_rows()],
                         ["gap", "gap", "gap"])


class AcceptanceTwoTest(CorrelateWindowsBase):
    """Independent outputs, sink failures, and watermark promise rejection."""

    def test_coverage_sink_failure_does_not_fabricate_or_block(self):
        # Break the coverage sink: its path is a directory.
        self.coverage.path.mkdir()
        gap_items = [
            {"type": "start", "key": "X", "t": 14},
            {"type": "finish", "key": "X", "t": 20},
            {"type": "start", "key": "X", "t": 10},
            {"type": "finish", "key": "X", "t": 24},
            {"type": "start", "key": "Y", "t": 30},
            {"type": "start", "key": "Y", "t": 30},
            {"type": "finish", "key": "Y", "t": 40},
            {"type": "gap", "source": "finish", "lo": 39, "hi": 40},
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "start", "key": "Z", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},
            {"type": "watermark", "source": "start", "t": 200},
            {"type": "watermark", "source": "finish", "t": 200},
        ]
        results = self.run_windows(gap_items)
        # Coverage failed to write, but the gap still suppresses window one.
        self.assertEqual(results[0]["coverage"], Delivery("coverage", "sink_error"))
        self.assertEqual(results[0]["alerts"], {})
        # Window two's alert is delivered regardless of the coverage failure.
        self.assertEqual(results[1]["alerts"], {"written": 1})
        self.assertEqual([r["key"] for r in self.alert_rows()], ["Z"])

    def test_complete_coverage_cannot_override_gap_alert_suppression(self):
        # Write-able coverage plus a real gap: coverage says gap, no alerts.
        gap_items = [
            {"type": "start", "key": "Y", "t": 30},
            {"type": "gap", "source": "start", "lo": 30, "hi": 31},
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},
        ]
        results = self.run_windows(gap_items)
        self.assertEqual(self.coverage_rows()[0]["status"], "gap")
        self.assertEqual(results[0]["alerts"], {})
        self.assertEqual(self.alert_rows(), [])

    def test_complete_window_alerts_even_when_coverage_sink_fails(self):
        self.coverage.path.mkdir()  # break only the coverage sink
        items = [
            {"type": "start", "key": "K", "t": 10},
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},
        ]
        results = self.run_windows(items)
        self.assertEqual(results[0]["coverage"], Delivery("coverage", "sink_error"))
        self.assertEqual(results[0]["alerts"], {"written": 1})
        self.assertEqual([r["key"] for r in self.alert_rows()], ["K"])

    def test_alert_sink_failure_is_counted_and_coverage_still_written(self):
        self.alerts.path.mkdir()  # break only the alert sink
        items = [
            {"type": "start", "key": "K1", "t": 10},
            {"type": "start", "key": "K2", "t": 20},
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},
        ]
        results = self.run_windows(items)
        self.assertEqual(results[0]["coverage"], Delivery("coverage", "written"))
        self.assertEqual(results[0]["alerts"], {"sink_error": 2})
        self.assertEqual(self.coverage_rows()[0]["status"], "complete")
        self.assertFalse(self.alerts.path.is_file())

    def test_behind_watermark_stops_iteration_without_touching_prior_output(self):
        items = [
            {"type": "start", "key": "X", "t": 14},
            {"type": "finish", "key": "X", "t": 20},
            {"type": "start", "key": "X", "t": 10},
            {"type": "finish", "key": "X", "t": 24},
            {"type": "start", "key": "Y", "t": 30},
            {"type": "start", "key": "Y", "t": 30},
            {"type": "finish", "key": "Y", "t": 40},
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},
            # Window one now published.  This late start is legal JSON but
            # violates the start watermark promise.
            {"type": "start", "key": "OLD", "t": 50},
        ]
        feed = Recorder(items)
        with self.assertRaises(WindowInputError) as ctx:
            self.run_windows([], feed=feed)
        self.assertEqual(ctx.exception.reason, "behind_watermark")
        # Iteration stopped at the offending record.
        self.assertEqual(feed.pulled, 10)
        coverage_bytes = (self.coverage.path.read_bytes()
                          if self.coverage.path.exists() else b"")
        alert_bytes = (self.alerts.path.read_bytes()
                       if self.alerts.path.exists() else b"")
        self.assertEqual(read_rows(self.coverage.path), [
            {"window_start": 0, "window_end": 100, "status": "complete",
             "start_gap": False, "finish_gap": False}])
        self.assertEqual([r["key"] for r in read_rows(self.alerts.path)], ["Y"])
        # Files are byte-for-byte unchanged by the rejected record.
        self.assertEqual(self.coverage.path.read_bytes(), coverage_bytes)
        self.assertEqual(self.alerts.path.read_bytes(), alert_bytes)

    def test_watermark_regression_and_invalid_input_reasons(self):
        cases = [
            ([{"type": "watermark", "source": "finish", "t": 50},
              {"type": "watermark", "source": "finish", "t": 40}],
             "watermark_regression"),
            ([{"type": "watermark", "source": "bogus", "t": 1}], "invalid_input"),
            ([{"type": "start", "key": "has space", "t": 1}], "invalid_input"),
            ([{"type": "gap", "source": "start", "lo": 5, "hi": 5}], "invalid_input"),
            ([{"type": "finish", "key": "K", "t": 300}], "invalid_input"),
            ([{"type": "watermark", "source": "start", "t": 1},
              {"type": "gap", "source": "start", "lo": 0, "hi": 5}],
             "behind_watermark"),
            ([{"type": "start", "key": "K", "t": 95}], "invalid_input"),
        ]
        for items, reason in cases:
            with self.subTest(reason=reason, items=items):
                with self.assertRaises(WindowInputError) as ctx:
                    self.run_windows(items)
                self.assertEqual(ctx.exception.reason, reason)

    def test_scratch_is_cleaned_on_success_and_error(self):
        scratch = self.root / "scratch"
        scratch.mkdir()
        self.run_windows([{"type": "watermark", "source": "start", "t": 300},
                          {"type": "watermark", "source": "finish", "t": 300}],
                         scratch=scratch)
        self.assertEqual(list(scratch.iterdir()), [])
        with self.assertRaises(WindowInputError):
            self.run_windows([{"type": "bogus"}], scratch=scratch)
        self.assertEqual(list(scratch.iterdir()), [])

    def test_plain_relay_projection_and_failure_still_pass(self):
        from event_relay import Relay
        ops = Destination("ops", self.root / "ops.jsonl", [
            Field(("kind",), "kind", True),
            Field(("routing", "cluster"), "cluster", True)])
        usage = Destination("usage", self.root / "usage.jsonl", [
            Field(("kind",), "kind", True)])
        relay = Relay([ops, usage])
        self.assertEqual(relay.emit({"kind": "k", "routing": {"cluster": "blue"}}),
                         (Delivery("ops", "written"), Delivery("usage", "written")))
        self.assertEqual(relay.emit({"kind": "k2"}),
                         (Delivery("ops", "missing_field", "cluster"),
                          Delivery("usage", "written")))
        self.assertEqual(json.loads(ops.path.read_bytes()), {"kind": "k", "cluster": "blue"})

    def test_invalid_configuration_is_rejected(self):
        bad = [
            dict(windows=[]),
            dict(windows=[(0, 100), (50, 150)]),
            dict(windows=[(0, 0)]),
            dict(windows=[(-1, 100)]),
            dict(windows=[(0, 2**31)]),
            dict(windows=[(0, 10)], timeout=10),  # width must exceed timeout
            dict(timeout=0),
            dict(timeout=-5),
        ]
        for kwargs in bad:
            with self.subTest(kwargs=kwargs):
                windows = kwargs.pop("windows", ((0, 100),))
                timeout = kwargs.pop("timeout", 10)
                with self.assertRaises(WindowInputError) as ctx:
                    correlate_windows(windows, iter([]), self.alerts, self.coverage,
                                      timeout=timeout, scratch_dir=self.root)
                self.assertEqual(ctx.exception.reason, "invalid_input")


class AcceptanceThreeTest(CorrelateWindowsBase):
    """Single pass and bounded memory under a 128 MiB address-space limit."""

    def test_single_pass_under_address_space_limit(self):
        script = textwrap.dedent(r'''
            import json, resource, sys
            from pathlib import Path
            resource.setrlimit(resource.RLIMIT_AS, (128 * 1024 * 1024,) * 2)
            from event_relay import Destination, Field, correlate_windows

            root = Path(sys.argv[1])
            alerts = Destination("alerts", root / "alerts.jsonl", [
                Field(("window_start",), "window_start", True),
                Field(("window_end",), "window_end", True),
                Field(("key",), "key", True),
                Field(("start_t",), "start_t", True),
                Field(("start_seq",), "start_seq", True),
                Field(("deadline",), "deadline", True)])
            coverage = Destination("coverage", root / "coverage.jsonl", [
                Field(("window_start",), "window_start", True),
                Field(("window_end",), "window_end", True),
                Field(("status",), "status", True),
                Field(("start_gap",), "start_gap", True),
                Field(("finish_gap",), "finish_gap", True)])

            N = 420000
            skipped = 210000

            def key(i):
                return ("k%06d" % i) + "x" * 121

            def feed():
                for i in range(N):
                    yield {"type": "start", "key": key(i), "t": i}
                for i in range(N - 1, -1, -1):
                    if i == skipped:
                        continue
                    yield {"type": "finish", "key": key(i), "t": i}
                yield {"type": "watermark", "source": "start", "t": 1000000}
                yield {"type": "watermark", "source": "finish", "t": 1000000}
                # Reached only when the consumer asks for the item *after* the
                # sealing watermark, i.e. before the iterator ends.  The one
                # alert and the complete coverage row must already be on disk.
                alert_lines = (root / "alerts.jsonl").read_bytes().splitlines()
                coverage_lines = (root / "coverage.jsonl").read_bytes().splitlines()
                assert len(alert_lines) == 1, alert_lines
                assert len(coverage_lines) == 1, coverage_lines

            results = correlate_windows([(0, 1000000)], feed(), alerts, coverage,
                                        timeout=10, scratch_dir=root)
            alert_rows = [json.loads(l) for l in (root / "alerts.jsonl").read_bytes().splitlines()]
            coverage_rows = [json.loads(l) for l in (root / "coverage.jsonl").read_bytes().splitlines()]
            print(json.dumps({
                "alerts": alert_rows,
                "coverage": coverage_rows,
                "results": [[r["window_start"], r["coverage"].status, r["alerts"]]
                            for r in results],
                "skipped_key": key(skipped),
            }))
        ''')
        env = dict(os.environ)
        env["PYTHONPATH"] = str(ROOT)
        proc = subprocess.run(
            [sys.executable, "-c", script, str(self.root)],
            capture_output=True, text=True, env=env, timeout=600)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        payload = json.loads(proc.stdout)
        # Exactly one alert: the intentionally unmatched key at its start time,
        # delivered before EOF (the coverage row is also present).
        self.assertEqual(payload["alerts"], [{
            "window_start": 0, "window_end": 1000000,
            "key": payload["skipped_key"], "start_t": 210000,
            "start_seq": 210000, "deadline": 210010}])
        self.assertEqual(payload["coverage"], [{
            "window_start": 0, "window_end": 1000000, "status": "complete",
            "start_gap": False, "finish_gap": False}])
        self.assertEqual(payload["results"],
                         [[0, "written", {"written": 1}]])


class CrossCuttingTest(CorrelateWindowsBase):
    def test_duplicate_keys_do_not_merge_and_same_time_starts_are_independent(self):
        items = [
            {"type": "start", "key": "K", "t": 10},
            {"type": "start", "key": "K", "t": 10},
            {"type": "start", "key": "K", "t": 10},
            {"type": "finish", "key": "K", "t": 15},
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},
        ]
        self.run_windows(items)
        rows = self.alert_rows()
        self.assertEqual([r["start_seq"] for r in rows], [1, 2])
        self.assertEqual([r["key"] for r in rows], ["K", "K"])

    def test_finish_earlier_in_arrival_but_later_in_event_time(self):
        items = [
            {"type": "finish", "key": "K", "t": 50},   # arrives first, late time
            {"type": "start", "key": "K", "t": 40},
            {"type": "finish", "key": "K", "t": 45},   # arrives later, earlier time
            {"type": "start", "key": "K", "t": 30},
            {"type": "finish", "key": "K", "t": 42},
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},
        ]
        # Event-time order for the pairing: starts 30, 40; finishes 42, 45, 50.
        # 30 expires before 42 (deadline 40) and is unmatched; 40 pairs with 42
        # (the earliest remaining finish), leaving 45 and 50 unconsumed.
        self.run_windows(items)
        self.assertEqual([(r["key"], r["start_t"], r["start_seq"])
                          for r in self.alert_rows()], [("K", 30, 3)])

    def test_deadline_boundary_finish_is_valid(self):
        items = [
            {"type": "start", "key": "K", "t": 10},
            {"type": "finish", "key": "K", "t": 20},  # exactly deadline
            {"type": "start", "key": "J", "t": 10},
            {"type": "finish", "key": "J", "t": 21},  # one past deadline
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},
        ]
        self.run_windows(items)
        self.assertEqual([r["key"] for r in self.alert_rows()], ["J"])

    def test_finish_without_start_is_silent(self):
        items = [
            {"type": "finish", "key": "K", "t": 10},
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},
        ]
        results = self.run_windows(items)
        self.assertEqual(self.alert_rows(), [])
        self.assertEqual(results[0]["alerts"], {})

    def test_sealing_multiple_windows_in_order_on_one_watermark(self):
        items = [
            {"type": "start", "key": "A", "t": 1},
            {"type": "start", "key": "B", "t": 101},
            {"type": "watermark", "source": "start", "t": 300},
            {"type": "watermark", "source": "finish", "t": 300},
        ]
        results = self.run_windows(items)
        self.assertEqual([r["window_start"] for r in results], [0, 100, 200])
        self.assertEqual([row["status"] for row in self.coverage_rows()],
                         ["complete", "complete", "complete"])
        self.assertEqual([r["key"] for r in self.alert_rows()], ["A", "B"])

    def test_eof_unsealed_never_upgrades_even_with_gap(self):
        items = [
            {"type": "gap", "source": "start", "lo": 0, "hi": 10},
            {"type": "start", "key": "A", "t": 1},
        ]
        results = self.run_windows(items)
        self.assertEqual(results[0]["coverage"].status, "written")
        self.assertEqual(self.coverage_rows()[0]["status"], "unsealed")
        self.assertTrue(self.coverage_rows()[0]["start_gap"])
        self.assertEqual(self.alert_rows(), [])

    def test_extra_fields_are_ignored_and_append_preserves_preexisting(self):
        self.coverage.path.write_bytes(b'{"preexisting":true}\n')
        self.alerts.path.write_bytes(b'{"preexisting":true}\n')
        items = [
            {"type": "start", "key": "K", "t": 10, "trace": "ignored",
             "meta": {"nested": [1, 2, 3]}},
            {"type": "watermark", "source": "start", "t": 100},
            {"type": "watermark", "source": "finish", "t": 100},
        ]
        self.run_windows(items)
        alert_lines = self.alerts.path.read_bytes().splitlines()
        coverage_lines = self.coverage.path.read_bytes().splitlines()
        # The pre-existing line is untouched; new lines only carry the fields
        # the caller selected (trace/meta never leak).
        self.assertEqual(json.loads(alert_lines[0]), {"preexisting": True})
        self.assertEqual(json.loads(alert_lines[1]), {
            "window_start": 0, "window_end": 100, "key": "K",
            "start_t": 10, "start_seq": 0, "deadline": 20})
        self.assertNotIn(b"trace", alert_lines[1])
        self.assertNotIn(b"meta", alert_lines[1])
        self.assertEqual(json.loads(coverage_lines[0]), {"preexisting": True})
        self.assertEqual(json.loads(coverage_lines[1])["status"], "complete")

    def test_empty_feed_marks_all_unsealed(self):
        results = self.run_windows([])
        self.assertEqual([row["status"] for row in self.coverage_rows()],
                         ["unsealed", "unsealed", "unsealed"])
        self.assertEqual(self.alert_rows(), [])
        for result in results:
            self.assertEqual(result["alerts"], {})


class RegressionWithCorrelationTest(unittest.TestCase):
    def test_existing_suite_modules_import(self):
        # Guard against accidental circular imports in the new code.
        import event_relay

        self.assertTrue(hasattr(event_relay, "Relay"))
        self.assertTrue(hasattr(event_relay, "DurableRelay"))


if __name__ == "__main__":
    unittest.main()
