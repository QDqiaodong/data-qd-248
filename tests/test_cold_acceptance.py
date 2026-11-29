"""End-to-end acceptance scenarios for the cold archive.

These tests exercise a real ``Relay`` feeding a ``RetainedDestination`` with
a plain mirror destination alongside it, so the retention and recovery
behavior is observed through the public entry points rather than doubles.
"""
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from event_relay import (
    ColdArchive,
    ColdArchiveError,
    Delivery,
    Destination,
    Field,
    Relay,
    RetainedDestination,
)

FIELDS = [Field(("n",), "n", True), Field(("p",), "p")]
VOLUME_NAMES = ("v0", "v1", "v2")


def canonical(payload):
    return (json.dumps(payload, allow_nan=False, separators=(",", ":"),
                       sort_keys=True, ensure_ascii=True) + "\n").encode("ascii")


class FailingAckRetained(RetainedDestination):
    """RetainedDestination whose next N acknowledgements raise OSError once."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.ack_failures_left = 0

    def ack(self, reader, seq):
        if self.ack_failures_left > 0:
            self.ack_failures_left -= 1
            raise OSError("simulated acknowledgement outage")
        super().ack(reader, seq)


class ColdArchiveAcceptanceOneTest(unittest.TestCase):
    """Readable data can still be unacknowledgeable; repair and retry follow."""

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.retained = FailingAckRetained(
            "retained", self.root / "retained", FIELDS,
            readers=("cold",), max_bytes=128 * 1024,
            preview_bytes=4096)
        self.addCleanup(self.retained.close)
        self.mirror = Destination(
            "mirror", self.root / "mirror.jsonl", FIELDS)
        self.relay = Relay([self.retained, self.mirror])
        self.volumes = {name: self.root / name for name in VOLUME_NAMES}
        for path in self.volumes.values():
            path.mkdir()
        self.catalog = self.root / "catalog"
        self.pad = "k" * 32
        self.emit_attempts = 0

    def _emit(self, index):
        # The unselected ``secret`` field must never reach either sink.
        self.emit_attempts += 1
        result = self.relay.emit(
            {"n": index, "p": self.pad, "secret": {"token": "hidden"}})
        self.assertEqual(result, (Delivery("retained", "written"),
                                  Delivery("mirror", "written")))

    def test_full_lifecycle_with_real_relay_and_reopen(self):
        count = 130
        expected = []
        for index in range(1, count + 1):
            self._emit(index)
            expected.append(canonical({"n": index, "p": self.pad}))
        self.assertEqual(self.retained._next_seq, count + 1)

        archive = ColdArchive(self.catalog, self.volumes, stream_id="stream-1")
        # The first acknowledgement fails after the first batch is published.
        self.retained.ack_failures_left = 1
        with self.assertRaises(ColdArchiveError) as caught:
            archive.archive(self.retained, "cold", 32)
        self.assertEqual(caught.exception.reason, "source_ack_failed")
        self.assertEqual(self.retained._reader_ack["cold"], 0)
        self.assertEqual(archive.sealed_sequences, 32)

        # Reopen the cold archive, as a new on-call process would.
        del archive
        archive = ColdArchive(self.catalog, self.volumes, stream_id="stream-1")

        # One volume hidden at a time: the batch stays byte-exact.
        for name in VOLUME_NAMES:
            moved = self.root / f"{name}-hidden"
            self.volumes[name].rename(moved)
            try:
                target = self.root / f"export-without-{name}.jsonl"
                self.assertEqual(archive.restore(1, 32, target), 32)
                self.assertEqual(target.read_bytes(),
                                 b"".join(expected[:32]))
            finally:
                moved.rename(self.volumes[name])

        # Keep one volume offline: re-pulling the same page is readable, but
        # the redundancy gate must refuse to confirm, and source space stays
        # held, so a real emit still reports retention_full after filling.
        self.volumes["v2"].rename(self.root / "v2-hidden")
        try:
            with self.assertRaises(ColdArchiveError) as caught:
                archive.archive(self.retained, "cold", 32)
            self.assertEqual(caught.exception.reason, "degraded")
            self.assertEqual(self.retained._reader_ack["cold"], 0)

            # Fill the source's capacity (byte budget and record limit); the
            # first rejected emit marks the point where space is exhausted.
            line_len = len(expected[0])
            byte_room = ((self.retained.max_bytes
                          - self.retained._retained_bytes) // line_len)
            record_room = 8192 - len(self.retained._index)
            room = min(byte_room, record_room)
            next_index = count + 1
            for index in range(next_index, next_index + room + 2):
                self.emit_attempts += 1
                result = self.relay.emit(
                    {"n": index, "p": self.pad})
                if result[0].status == "retention_full":
                    blocked = result
                    blocked_index = index
                    break
            else:
                self.fail("the retained source never reported retention_full")
            self.assertEqual(blocked[1].status, "written")
        finally:
            (self.root / "v2-hidden").rename(self.volumes["v2"])

        # Repair is a safe no-op once the volume is back, then the same page
        # confirms with a different page size and the source reclaims space.
        archive.repair("v2")
        last = archive.archive(self.retained, "cold", 17)
        self.assertEqual(last, 17)
        self.assertEqual(self.retained._reader_ack["cold"], 17)
        self.assertEqual(self.retained.first_available, 18)

        # The previously blocked emit now succeeds once space is released.
        self.emit_attempts += 1
        unblocked = self.relay.emit(
            {"n": blocked_index, "p": self.pad})
        self.assertEqual(unblocked[0].status, "written")

        # Re-pull a page ending exactly at the sealed frontier: every row is
        # reused, so it confirms with no new batch or volume writes.
        snapshot = {
            name: {p.name: p.read_bytes() for p in path.iterdir()}
            for name, path in self.volumes.items()}
        repeated = archive.archive(self.retained, "cold", 15)
        self.assertEqual(repeated, 32)
        for name, path in self.volumes.items():
            self.assertEqual(
                {p.name: p.read_bytes() for p in path.iterdir()},
                snapshot[name])
        while True:
            value = archive.archive(self.retained, "cold", 41)
            if value is None:
                break
        self.assertEqual(self.retained._reader_ack["cold"], blocked_index)
        self.assertEqual(self.retained._retained_bytes, 0)

        # Lose another volume; the full range still exports byte-exact.
        self.volumes["v0"].rename(self.root / "v0-hidden")
        try:
            target = self.root / "final-export.jsonl"
            rows = archive.restore(1, count, target)
            self.assertEqual(rows, count)
            self.assertEqual(target.read_bytes(), b"".join(expected))
        finally:
            (self.root / "v0-hidden").rename(self.volumes["v0"])

        # The mirror received every emit attempt (including blocked ones),
        # and neither sink ever saw the unselected secret field.
        mirror_text = self.mirror.path.read_bytes()
        self.assertEqual(mirror_text.count(b"\n"), self.emit_attempts)
        self.assertNotIn(b"secret", mirror_text)
        for path in self.volumes.values():
            for child in path.iterdir():
                self.assertNotIn(b"hidden", child.read_bytes())


class ColdArchiveAcceptanceTwoTest(unittest.TestCase):
    """Error differentiation and target-file preservation."""

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.retained = RetainedDestination(
            "retained", self.root / "retained", FIELDS,
            readers=("cold",), max_bytes=256 * 1024 * 1024,
            preview_bytes=4096)
        self.addCleanup(self.retained.close)
        self.relay = Relay([self.retained])
        self.volumes = {name: self.root / name for name in VOLUME_NAMES}
        for path in self.volumes.values():
            path.mkdir()
        self.archive = ColdArchive(
            self.root / "catalog", self.volumes, stream_id="stream-2")
        self.pad = "w" * 60

    def _populate(self, count):
        expected = []
        for index in range(1, count + 1):
            result = self.relay.emit({"n": index, "p": self.pad})
            self.assertEqual(result[0].status, "written")
            expected.append(canonical({"n": index, "p": self.pad}))
        while True:
            if self.archive.archive(self.retained, "cold", 23) is None:
                break
        return expected

    def test_corruption_export_repair_and_target_preservation(self):
        count = 60
        expected = self._populate(count)

        # Replace batch bytes on one volume with same-length bad bytes.
        damaged_file = next(self.volumes["v1"].iterdir())
        raw = bytearray(damaged_file.read_bytes())
        for offset in range(50, 90):
            raw[offset] = (raw[offset] + 1) & 0xFF
        damaged_file.write_bytes(bytes(raw))

        others_before = {
            name: {p.name: p.read_bytes()
                   for p in self.volumes[name].iterdir()}
            for name in ("v0", "v2")}
        target = self.root / "export.jsonl"
        self.assertEqual(self.archive.restore(1, count, target), count)
        self.assertEqual(target.read_bytes(), b"".join(expected))

        self.archive.repair("v1")
        for name in ("v0", "v2"):
            others_after = {p.name: p.read_bytes()
                            for p in self.volumes[name].iterdir()}
            self.assertEqual(others_after, others_before[name])
        self.assertEqual(
            self.archive.restore(1, count,
                                  self.root / "export-repaired.jsonl"), count)

        # Move all of one volume's data away: with both other volumes present
        # the data is still readable, but restoring from an existing target
        # that cannot be replaced is a sink error and leaves the target alone.
        stash = self.root / "v1-stash"
        self.volumes["v1"].rename(stash)
        try:
            existing = self.root / "occupied.jsonl"
            existing.write_bytes(b"DO-NOT-TOUCH\n")
            # A directory target cannot be atomically replaced by a file.
            directory = self.root / "occupied-dir"
            directory.mkdir()
            with self.assertRaises(ColdArchiveError) as caught:
                self.archive.restore(1, count, directory)
            self.assertEqual(caught.exception.reason, "sink_error")
            self.assertEqual(list(directory.iterdir()), [])
            self.assertEqual(existing.read_bytes(), b"DO-NOT-TOUCH\n")
        finally:
            stash.rename(self.volumes["v1"])

        # A completely unrecoverable request preserves an existing target and
        # never creates a half-finished new one.
        self.volumes["v0"].rename(self.root / "v0-away")
        self.volumes["v2"].rename(self.root / "v2-away")
        try:
            precious = self.root / "precious.jsonl"
            precious.write_bytes(b"PRECIOUS\n")
            with self.assertRaises(ColdArchiveError) as caught:
                self.archive.restore(1, count, precious)
            self.assertEqual(caught.exception.reason, "unrecoverable")
            self.assertEqual(precious.read_bytes(), b"PRECIOUS\n")
            absent = self.root / "absent.jsonl"
            with self.assertRaises(ColdArchiveError) as caught:
                self.archive.restore(1, count, absent)
            self.assertEqual(caught.exception.reason, "unrecoverable")
            self.assertFalse(absent.exists())
        finally:
            (self.root / "v0-away").rename(self.volumes["v0"])
            (self.root / "v2-away").rename(self.volumes["v2"])

    def test_offline_volume_blocks_new_sequences_until_repaired(self):
        expected = self._populate(25)
        # Publish more source events, then take a volume away.
        for index in range(26, 40):
            self.relay.emit({"n": index, "p": self.pad})
        self.volumes["v1"].rename(self.root / "v1-away")
        try:
            with self.assertRaises(ColdArchiveError) as caught:
                self.archive.archive(self.retained, "cold", 64)
            self.assertEqual(caught.exception.reason, "degraded")
            # The new sequences are not exportable, and nothing was confirmed.
            self.assertEqual(self.archive.sealed_sequences, 25)
            with self.assertRaises(ValueError):
                self.archive.restore(26, 26, self.root / "x.jsonl")
        finally:
            (self.root / "v1-away").rename(self.volumes["v1"])
        # The same page retries successfully once the volume is healthy again.
        last = self.archive.archive(self.retained, "cold", 64)
        self.assertEqual(last, 39)
        target = self.root / "after-outage.jsonl"
        self.assertEqual(self.archive.restore(1, 39, target), 39)
        self.assertEqual(target.read_bytes(), b"".join(
            expected + [canonical({"n": i, "p": self.pad})
                        for i in range(26, 40)]))

    def test_overlapping_foreign_stream_is_a_source_conflict(self):
        self._populate(20)

        class ForeignSource:
            def read_archive(self, reader, limit):
                # Same sequence numbers, genuinely different projections.
                return [(seq, {"n": seq, "p": "FOREIGN-CONTENT"})
                        for seq in range(1, min(limit, 20) + 1)]

            def ack(self, reader, seq):
                raise AssertionError("a conflict must never be acknowledged")

        with self.assertRaises(ColdArchiveError) as caught:
            self.archive.archive(ForeignSource(), "cold", 10)
        self.assertEqual(caught.exception.reason, "source_conflict")
        # Sealed content is untouched.
        target = self.root / "still-original.jsonl"
        self.assertEqual(self.archive.restore(1, 20, target), 20)
        for index, line in enumerate(target.read_bytes().splitlines(), start=1):
            self.assertEqual(json.loads(line), {"n": index, "p": self.pad})


if __name__ == "__main__":
    unittest.main()
