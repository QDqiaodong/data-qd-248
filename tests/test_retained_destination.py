import json
import os
import subprocess
import sys
import textwrap
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from event_relay import (
    Delivery,
    Destination,
    DurableRelay,
    Field,
    HistoryGap,
    PreviewLimit,
    Relay,
    RetainedDestination,
)

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent

FIELDS = [Field(("kind",), "k", True)]


def line_bytes(value):
    return len((json.dumps({"k": value}, allow_nan=False,
                           separators=(",", ":")) + "\n").encode("ascii"))


def make_destination(root, **kwargs):
    options = dict(readers=("fast", "slow"), max_bytes=4096, preview_bytes=4096)
    options.update(kwargs)
    destination = RetainedDestination("archive", root / "retained", FIELDS,
                                      **options)
    return destination


class RetainedAcceptanceOneTest(unittest.TestCase):
    """Different archive progress changes write results; frozen previews."""

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.values = ["Aé", "Bé", "Cé", "Dé"]  # equal projected line lengths
        self.length = line_bytes(self.values[0])
        self.assertTrue(all(line_bytes(v) == self.length for v in self.values))
        self.retained = make_destination(
            self.root, max_bytes=3 * self.length, preview_bytes=2 * self.length)
        self.addCleanup(self.retained.close)
        self.plain = Destination("plain", self.root / "plain.jsonl", FIELDS)
        self.relay = Relay([self.retained, self.plain])

    def emit(self, value):
        return self.relay.emit({"kind": value, "ignored": {"secret": "x"}})

    def test_full_chain_returns_sequences_projections_and_plain_file(self):
        # Fill the three-record byte budget.
        for value in self.values[:3]:
            self.assertEqual(self.emit(value),
                             (Delivery("archive", "written"),
                              Delivery("plain", "written")))
        self.assertEqual(self.retained.read_archive("fast", 64),
                         [(1, {"k": "Aé"}), (2, {"k": "Bé"}), (3, {"k": "Cé"})])

        # Open a page covering A and B, but do not iterate it yet.
        page = self.retained.open_preview(0, max_bytes=2 * self.length)
        self.assertEqual([s for s, _ in page._entries], [1, 2])

        # Fast archiver confirms all three.
        self.retained.ack("fast", 3)
        # Slow archiver cannot confirm what it never pulled.
        with self.assertRaises(ValueError):
            self.retained.ack("slow", 1)
        self.assertEqual(self.retained._reader_ack["slow"], 0)

        # D still does not fit: slow reader holds every record, so nothing
        # could be evicted; the plain destination receives D regardless.
        d_result = self.emit("Dé")
        self.assertEqual(d_result, (Delivery("archive", "retention_full"),
                                    Delivery("plain", "written")))
        self.assertEqual(self.retained._next_seq, 4)  # rejection used no sequence

        # Slow archiver actually pulls, then confirms only A.
        pulled = self.retained.read_archive("slow", 64)
        self.assertEqual(pulled, [(1, {"k": "Aé"}), (2, {"k": "Bé"}),
                                  (3, {"k": "Cé"})])
        self.retained.ack("slow", 1)
        self.assertEqual(self.retained.first_available, 2)

        # The same D now fits and gets sequence 4.
        self.assertEqual(self.emit("Dé"),
                         (Delivery("archive", "written"),
                          Delivery("plain", "written")))
        self.assertEqual(self.retained._next_seq, 5)

        # Slow archiver now reads B, C, D in order.
        self.assertEqual(self.retained.read_archive("slow", 64),
                         [(2, {"k": "Bé"}), (3, {"k": "Cé"}), (4, {"k": "Dé"})])

        # The original preview still reads A and B, byte-for-byte the original
        # projections even though A has left the archivable log.
        self.assertEqual(list(page), [(1, {"k": "Aé"}), (2, {"k": "Bé"})])

        # A new preview starting before the gap reports where history resumes.
        with self.assertRaises(HistoryGap) as gap:
            self.retained.open_preview(0, max_bytes=self.length)
        self.assertEqual(gap.exception.first_available, 2)

        # The old preview still holds the whole preview budget.
        with self.assertRaises(PreviewLimit):
            self.retained.open_preview(1, max_bytes=1)
        # Close it; a page that previously could not be reserved now succeeds.
        page.close()
        page.close()  # idempotent
        new_page = self.retained.open_preview(1, max_bytes=2 * self.length)
        self.assertEqual([s for s, _ in new_page], [2, 3])
        new_page.close()

        # The plain file holds every fanout, including the retention_full D.
        plain_rows = [json.loads(line)
                      for line in self.plain.path.read_bytes().splitlines()]
        self.assertEqual(plain_rows, [{"k": v} for v in
                                      ["Aé", "Bé", "Cé", "Dé", "Dé"]])
        # Unselected fields never reach either sink; on-disk text is ASCII.
        self.assertNotIn(b"secret", self.plain.path.read_bytes())
        for root, _dirs, files in os.walk(self.retained.path):
            for name in files:
                data = (Path(root) / name).read_bytes()
                self.assertNotIn(b"secret", data)
                data.decode("ascii")

        # The on-disk directory stays inside the documented envelope.
        self.assertLessEqual(
            self.retained.disk_bytes(),
            self.retained.max_bytes + self.retained._preview_reserved
            + 8 * 1024 * 1024)


class RetainedAcceptanceTwoTest(unittest.TestCase):
    """A full page larger than the 96 MiB address-space limit, streamed."""

    def test_large_preview_and_second_batch_under_96_mib(self):
        script = textwrap.dedent(r'''
            import json, os, resource, sys
            sys.path.insert(0, sys.argv[2])
            resource.setrlimit(resource.RLIMIT_AS, (96 * 1024 * 1024,) * 2)
            from pathlib import Path
            from event_relay import Destination, Field, Relay, RetainedDestination

            root = Path(sys.argv[1])
            target_len = 32 * 1024
            n_per_batch = 4608

            # Fix the JSON overhead for a 5-digit n so every projected line is
            # at most target_len regardless of the actual sequence number.
            overhead = len((json.dumps({"n": 10000, "p": ""},
                                       separators=(",", ":")) + "\n")
                           .encode("ascii"))
            pad_len = target_len - overhead

            def event(i):
                return {"n": i, "p": "x" * pad_len}

            def projected_len(i):
                return len((json.dumps({"n": i, "p": "x" * pad_len},
                                       separators=(",", ":")) + "\n")
                           .encode("ascii"))

            assert projected_len(0) <= target_len
            assert projected_len(n_per_batch - 1) <= target_len
            assert projected_len(2 * n_per_batch - 1) <= target_len

            retained = RetainedDestination(
                "archive", root / "retained",
                [Field(("n",), "n", True), Field(("p",), "p")],
                readers=("archiver",),
                max_bytes=n_per_batch * target_len,
                preview_bytes=n_per_batch * target_len)
            plain = Destination("plain", root / "plain.jsonl",
                                [Field(("n",), "n", True)])
            relay = Relay([retained, plain])

            def batch(lo):
                for i in range(lo, lo + n_per_batch):
                    yield i, event(i)

            envelope = retained.max_bytes + 8 * 1024 * 1024

            # First batch fills the write budget (each line is about 32 KiB;
            # the budget is sized for the worst-case projected length).
            batch_bytes = 0
            for i, item in batch(0):
                result = relay.emit(item)
                assert result[0].status == "written", (i, result)
                batch_bytes += projected_len(i)
            assert retained._next_seq == n_per_batch + 1
            assert retained._retained_bytes == batch_bytes
            assert batch_bytes <= n_per_batch * target_len
            one_more = relay.emit(event(n_per_batch))
            assert one_more[0].status == "retention_full", one_more
            assert retained._next_seq == n_per_batch + 1
            assert retained.disk_bytes() <= envelope

            # A preview page covering the whole batch, kept unread for now.
            page = retained.open_preview(0, max_bytes=n_per_batch * target_len)
            assert retained._preview_reserved == n_per_batch * target_len
            assert retained.disk_bytes() <= (
                retained.max_bytes + retained._preview_reserved
                + 8 * 1024 * 1024)

            # Archiver pulls page by page and confirms everything.
            while True:
                rows = retained.read_archive("archiver", 64)
                if not rows:
                    break
                retained.ack("archiver", rows[-1][0])
            assert retained.first_available == n_per_batch + 1
            assert retained._retained_bytes == 0

            # Second batch must not be blocked by the still-open old preview.
            for i, item in batch(n_per_batch):
                result = relay.emit(item)
                assert result[0].status == "written", (i, result)
            assert retained._next_seq == 2 * n_per_batch + 1
            assert retained.disk_bytes() <= (
                retained.max_bytes + retained._preview_reserved
                + 8 * 1024 * 1024)

            # Read the old preview from start to finish without collecting it:
            # every row comes from the original batch and in order.
            count = 0
            for seq, payload in page:
                expected = count
                assert seq == expected + 1, (seq, expected)
                assert payload["n"] == expected, (seq, payload["n"])
                assert payload["p"][:1] == "x"
                count += 1
            assert count == n_per_batch, count

            # Closing the last preview immediately shrinks the envelope.
            page.close()
            assert retained._preview_reserved == 0
            assert retained.disk_bytes() <= envelope

            # Second batch is still readable after the preview is gone.
            rows = retained.read_archive("archiver", 5)
            assert [s for s, _ in rows] == [n_per_batch + 1, n_per_batch + 2,
                                            n_per_batch + 3, n_per_batch + 4,
                                            n_per_batch + 5]
            assert [p["n"] for _, p in rows] == list(
                range(n_per_batch, n_per_batch + 5))
            print(json.dumps({"ok": True, "rows": count,
                              "disk_bytes": retained.disk_bytes()}))
        ''')
        # -I keeps the child isolated from the current directory / environment;
        # the project root is passed explicitly instead of via PYTHONPATH.
        proc = subprocess.run(
            [sys.executable, "-I", "-c", script, self.tmpdir, str(ROOT)],
            capture_output=True, text=True, timeout=600)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        payload = json.loads(proc.stdout)
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["rows"], 4608)
        # After the preview closes only the second log batch remains on disk.
        self.assertLessEqual(
            payload["disk_bytes"], 4608 * 32 * 1024 + 8 * 1024 * 1024)

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmpdir = tmp.name


class RetainedUnitTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def make(self, **kwargs):
        destination = make_destination(self.root, **kwargs)
        self.addCleanup(destination.close)
        return destination

    # ---------------------------------------------------------- construction
    def test_constructor_validates_arguments_and_requires_empty_directory(self):
        with self.assertRaises(ValueError):
            make_destination(self.root, readers=())
        with self.assertRaises(ValueError):
            make_destination(self.root, readers=tuple(f"r{i}" for i in range(9)))
        with self.assertRaises(ValueError):
            make_destination(self.root, readers=("dup", "dup"))
        with self.assertRaises(ValueError):
            make_destination(self.root, readers=(1,))
        with self.assertRaises(ValueError):
            make_destination(self.root, readers=("has space",))
        with self.assertRaises(ValueError):
            make_destination(self.root, readers=("x" * 129,))
        for bad_bytes in (0, 256 * 1024 * 1024 + 1, True, 1.5):
            with self.assertRaises(ValueError):
                make_destination(self.root, max_bytes=bad_bytes)
        for bad_preview in (-1, 256 * 1024 * 1024 + 1, 1.5):
            with self.assertRaises(ValueError):
                make_destination(self.root, preview_bytes=bad_preview)
        # A missing directory is created; a non-empty one is rejected.
        fresh = RetainedDestination(
            "fresh", self.root / "nested" / "dir", FIELDS,
            readers=("r",), max_bytes=1024, preview_bytes=1024)
        self.addCleanup(fresh.close)
        self.assertTrue((fresh.path / "log").is_dir())
        self.assertTrue((fresh.path / "staging").is_dir())
        (fresh.path / "log" / "foreign").write_text("x")
        with self.assertRaises(ValueError):
            RetainedDestination("again", fresh.path, FIELDS,
                                readers=("r",), max_bytes=1024,
                                preview_bytes=1024)
        blocker = self.root / "a-file"
        blocker.write_text("x")
        with self.assertRaises(ValueError):
            RetainedDestination("blocked", blocker, FIELDS,
                                readers=("r",), max_bytes=1024,
                                preview_bytes=1024)

    def test_durable_relay_rejects_retained_destination_before_state_exists(self):
        retained = self.make()
        state = self.root / "state.json"
        with self.assertRaises(ValueError):
            DurableRelay(state, [retained])
        self.assertFalse(state.exists())
        self.assertFalse((self.root / "state.json.lock").exists())

    # ------------------------------------------------------------- projection
    def test_projection_failures_consume_no_sequence_or_budget(self):
        retained = self.make(max_bytes=line_bytes("ok"))
        relay = Relay([retained])
        self.assertEqual(relay.emit({}),
                         (Delivery("archive", "missing_field", "k"),))
        self.assertEqual(relay.emit({"kind": {"nested": 1}}),
                         (Delivery("archive", "invalid_value", "k"),))
        optional = RetainedDestination(
            "opt", self.root / "opt", [Field(("absent",), "x")],
            readers=("r",), max_bytes=4096, preview_bytes=4096)
        self.addCleanup(optional.close)
        self.assertEqual(Relay([optional]).emit({}),
                         (Delivery("opt", "empty_projection"),))
        # First accepted record still gets sequence 1.
        self.assertEqual(relay.emit({"kind": "ok"}),
                         (Delivery("archive", "written"),))
        self.assertEqual(retained.read_archive("fast", 8), [(1, {"k": "ok"})])

    def test_record_too_large_does_not_consume_sequence(self):
        retained = self.make(max_bytes=256 * 1024 * 1024)
        big = "y" * (64 * 1024)
        self.assertEqual(Relay([retained]).emit({"kind": big}),
                         (Delivery("archive", "record_too_large"),))
        self.assertEqual(retained._next_seq, 1)
        self.assertEqual(retained.disk_bytes(), 0)
        self.assertEqual(Relay([retained]).emit({"kind": "small"}),
                         (Delivery("archive", "written"),))
        self.assertEqual(retained._next_seq, 2)

    # ------------------------------------------------------- write capacity
    def test_retention_full_on_bytes_frees_space_after_ack(self):
        length = line_bytes("z")
        retained = self.make(max_bytes=2 * length)
        relay = Relay([retained])
        self.assertEqual(relay.emit({"kind": "a"})[0].status, "written")
        self.assertEqual(relay.emit({"kind": "b"})[0].status, "written")
        blocked = relay.emit({"kind": "c"})
        self.assertEqual(blocked, (Delivery("archive", "retention_full"),))
        self.assertEqual(retained._next_seq, 3)
        for reader in ("fast", "slow"):
            retained.read_archive(reader, 8)
            retained.ack(reader, 1)
        self.assertEqual(relay.emit({"kind": "c"})[0].status, "written")
        self.assertEqual(retained._next_seq, 4)
        self.assertEqual([s for s, _ in retained.read_archive("fast", 8)],
                         [2, 3])

    def test_record_count_caps_at_8192_independently_of_bytes(self):
        retained = self.make(max_bytes=256 * 1024 * 1024)
        relay = Relay([retained])
        for i in range(8192):
            self.assertEqual(relay.emit({"kind": str(i)})[0].status, "written")
        self.assertEqual(relay.emit({"kind": "overflow"})[0].status,
                         "retention_full")
        for reader in ("fast", "slow"):
            retained.read_archive(reader, 64)
            retained.ack(reader, 1)
        self.assertEqual(relay.emit({"kind": "overflow"})[0].status, "written")
        self.assertEqual(retained._next_seq, 8194)

    def test_sink_error_exposes_nothing_and_uses_no_sequence(self):
        retained = self.make()
        retained._log_dir.chmod(0o555)
        try:
            self.assertEqual(Relay([retained]).emit({"kind": "x"}),
                             (Delivery("archive", "sink_error"),))
        finally:
            retained._log_dir.chmod(0o755)
        self.assertEqual(retained._next_seq, 1)
        self.assertEqual(retained.read_archive("fast", 8), [])
        self.assertEqual(Relay([retained]).emit({"kind": "x"}),
                         (Delivery("archive", "written"),))
        self.assertEqual(retained.read_archive("fast", 8), [(1, {"k": "x"})])

    # -------------------------------------------------------------- archivers
    def test_ack_validation_and_pull_windows(self):
        retained = self.make()
        relay = Relay([retained])
        for i in range(5):
            relay.emit({"kind": f"e{i}"})
        with self.assertRaises(ValueError):
            retained.read_archive("nobody", 4)
        with self.assertRaises(ValueError):
            retained.read_archive("fast", 0)
        with self.assertRaises(ValueError):
            retained.read_archive("fast", 65)
        with self.assertRaises(ValueError):
            retained.ack("nobody", 1)
        with self.assertRaises(ValueError):
            retained.ack("fast", 1)       # never pulled
        rows = retained.read_archive("fast", 2)
        self.assertEqual([s for s, _ in rows], [1, 2])
        with self.assertRaises(ValueError):
            retained.ack("fast", 3)       # 3 not pulled yet
        retained.ack("fast", 1)
        with self.assertRaises(ValueError):
            retained.ack("fast", 0)       # backwards
        retained.ack("fast", 1)           # idempotent no-op
        # The next pull resumes right after the acknowledged prefix.
        self.assertEqual([s for s, _ in retained.read_archive("fast", 2)],
                         [2, 3])
        with self.assertRaises(ValueError):
            retained.ack("fast", True)
        with self.assertRaises(ValueError):
            retained.ack("fast", 6)       # sequence 6 was never received

    def test_all_readers_must_acknowledge_before_eviction(self):
        retained = self.make()
        relay = Relay([retained])
        relay.emit({"kind": "a"})
        relay.emit({"kind": "b"})
        for reader in ("fast", "slow"):
            retained.read_archive(reader, 8)
        retained.ack("fast", 2)
        self.assertEqual(retained.first_available, 1)  # slow still holds both
        retained.ack("slow", 1)
        self.assertEqual(retained.first_available, 2)
        with self.assertRaises(HistoryGap) as gap:
            retained.open_preview(0, max_bytes=1024)
        self.assertEqual(gap.exception.first_available, 2)

    def test_returned_payloads_are_independent_copies(self):
        retained = self.make()
        relay = Relay([retained])
        relay.emit({"kind": "mutable"})
        rows = retained.read_archive("fast", 8)
        rows[0][1]["k"] = "changed"
        again = retained.read_archive("slow", 8)
        self.assertEqual(again, [(1, {"k": "mutable"})])
        page = retained.open_preview(0, max_bytes=4096)
        for _, payload in page:
            payload["k"] = "also-changed"
        page.close()
        self.assertEqual(retained.read_archive("slow", 8),
                         [(1, {"k": "mutable"})])

    # --------------------------------------------------------------- previews
    def test_preview_freezes_prefix_and_survives_eviction_and_writes(self):
        length = line_bytes("q")
        retained = self.make(max_bytes=8 * length, preview_bytes=8 * length)
        relay = Relay([retained])
        for value in ("a", "b", "c"):
            relay.emit({"kind": value})
        page = retained.open_preview(0, max_bytes=2 * length)
        self.assertEqual([s for s, _ in page._entries], [1, 2])
        for reader in ("fast", "slow"):
            retained.read_archive(reader, 8)
            retained.ack(reader, 3)
        for value in ("d", "e"):
            relay.emit({"kind": value})
        # Eviction and later writes cannot alter the already opened page.
        self.assertEqual(list(page), [(1, {"k": "a"}), (2, {"k": "b"})])
        # While still open the frozen page can be iterated again.
        self.assertEqual(list(page), [(1, {"k": "a"}), (2, {"k": "b"})])
        page.close()
        # After close iteration ends immediately; closing twice is harmless.
        self.assertEqual(list(page), [])
        page.close()

    def test_preview_limit_and_quota_rules(self):
        retained = self.make(preview_bytes=1024)
        relay = Relay([retained])
        relay.emit({"kind": "x"})
        with self.assertRaises(ValueError):
            retained.open_preview(-1, max_bytes=512)
        with self.assertRaises(ValueError):
            retained.open_preview(2, max_bytes=512)  # beyond last sequence (1)
        with self.assertRaises(ValueError):
            retained.open_preview(0, max_bytes=0)
        zero = RetainedDestination(
            "zero", self.root / "zero", FIELDS,
            readers=("r",), max_bytes=4096, preview_bytes=0)
        self.addCleanup(zero.close)
        Relay([zero]).emit({"kind": "x"})
        with self.assertRaises(PreviewLimit):
            zero.open_preview(0, max_bytes=1)
        self.assertEqual(zero._preview_reserved, 0)  # failures reserve nothing
        first = retained.open_preview(0, max_bytes=600)
        second = retained.open_preview(0, max_bytes=400)
        with self.assertRaises(PreviewLimit):
            retained.open_preview(0, max_bytes=1)       # three at once
        with self.assertRaises(PreviewLimit):
            retained.open_preview(0, max_bytes=64)      # budget exhausted
        first.close()
        third = retained.open_preview(0, max_bytes=64)  # slot + budget freed
        second.close()
        third.close()
        self.assertEqual(retained._preview_reserved, 0)
        self.assertEqual(list((retained.path / "staging").iterdir()), [])

    def test_first_record_too_large_for_page_is_preview_limit(self):
        length = line_bytes("q")
        retained = self.make(preview_bytes=4096)
        Relay([retained]).emit({"kind": "q"})
        with self.assertRaises(PreviewLimit):
            retained.open_preview(0, max_bytes=length - 1)
        self.assertEqual(retained._preview_reserved, 0)
        self.assertEqual(list((retained.path / "staging").iterdir()), [])

    def test_empty_log_and_tail_position_previews(self):
        retained = self.make()
        empty = retained.open_preview(0, max_bytes=1024)  # log empty: after=0
        self.assertEqual(list(empty), [])
        empty.close()
        Relay([retained]).emit({"kind": "only"})
        tail = retained.open_preview(1, max_bytes=1024)  # starts past the end
        self.assertEqual(list(tail), [])
        tail.close()

    def test_preview_context_manager_closes_once(self):
        retained = self.make(preview_bytes=4096)
        Relay([retained]).emit({"kind": "x"})
        with retained.open_preview(0, max_bytes=4096) as page:
            self.assertEqual(len(list(page)), 1)
        self.assertEqual(retained._preview_reserved, 0)

    # ------------------------------------------------------ disk housekeeping
    def test_segments_rotate_and_eviction_removes_them(self):
        retained = self.make(max_bytes=16 * 1024 * 1024,
                             preview_bytes=16 * 1024 * 1024)
        relay = Relay([retained])
        # ~8 KiB per record: 600 records cross the 4 MiB rotation target.
        for i in range(600):
            relay.emit({"kind": f"e{i:04d}" + "x" * 8000})
        segments = list((retained.path / "log").iterdir())
        self.assertGreater(len(segments), 1)
        for reader in retained.readers:
            while retained._reader_pulled[reader] < 500:
                rows = retained.read_archive(reader, 64)
                if not rows or rows[-1][0] >= 500:
                    break
                retained.ack(reader, rows[-1][0])
            retained.ack(reader, 500)
        # The first segment straddles the watermark: it is compacted to its
        # live suffix, and records 1..500 are gone from the log.
        with self.assertRaises(HistoryGap) as gap:
            retained.open_preview(0, max_bytes=1024)
        self.assertEqual(gap.exception.first_available, 501)
        first_segment = retained.path / "log" / "seg-0000000001.log"
        self.assertLess(first_segment.stat().st_size, 4 * 1024 * 1024)
        for reader in retained.readers:
            while True:
                rows = retained.read_archive(reader, 64)
                if not rows:
                    break
                retained.ack(reader, rows[-1][0])
        for reader in retained.readers:
            while True:
                rows = retained.read_archive(reader, 64)
                if not rows:
                    break
                retained.ack(reader, rows[-1][0])
        self.assertEqual(list((retained.path / "log").iterdir()), [])
        self.assertEqual(retained._retained_bytes, 0)
        self.assertEqual(retained.disk_bytes(), 0)

    def test_writes_resume_after_prefix_compaction(self):
        retained = self.make(max_bytes=16 * 1024 * 1024,
                             preview_bytes=16 * 1024 * 1024)
        relay = Relay([retained])
        for i in range(600):
            relay.emit({"kind": f"e{i:04d}" + "x" * 8000})
        for reader in retained.readers:
            while retained._reader_pulled[reader] < 500:
                rows = retained.read_archive(reader, 64)
                if not rows or rows[-1][0] >= 500:
                    break
                retained.ack(reader, rows[-1][0])
            retained.ack(reader, 500)
        self.assertIsNone(retained._segments[0].handle)  # compaction closed it
        # Appending to the compacted segment reopens the handle and keeps the
        # index offsets consistent for every later read.
        self.assertEqual(relay.emit({"kind": "after-compaction"})[0].status,
                         "written")
        new_seq = retained._next_seq - 1
        for reader in retained.readers:
            seen = {}
            while True:
                rows = retained.read_archive(reader, 64)
                if not rows:
                    break
                seen.update(rows)
                retained.ack(reader, rows[-1][0])
            self.assertIn(new_seq, seen)
            self.assertEqual(seen[new_seq], {"k": "after-compaction"})

    def test_disk_envelope_holds_across_writes_previews_and_eviction(self):
        length = line_bytes("q")
        retained = self.make(max_bytes=4 * length, preview_bytes=8 * length)
        relay = Relay([retained])

        def within_envelope():
            self.assertLessEqual(
                retained.disk_bytes(),
                retained.max_bytes + retained._preview_reserved
                + 8 * 1024 * 1024)

        for i in range(4):
            relay.emit({"kind": f"e{i}"})
        within_envelope()
        # A rejected write changes nothing.
        self.assertEqual(relay.emit({"kind": "full"})[0].status,
                         "retention_full")
        within_envelope()
        page = retained.open_preview(0, max_bytes=3 * length)
        within_envelope()
        for reader in retained.readers:
            retained.read_archive(reader, 64)
            retained.ack(reader, 2)
        within_envelope()
        relay.emit({"kind": "new"})
        within_envelope()
        page.close()
        within_envelope()


if __name__ == "__main__":
    unittest.main()
