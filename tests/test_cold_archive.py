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


class ColdArchiveHarness:
    """Build the four directories every ColdArchive needs."""

    def __init__(self, root):
        self.root = Path(root)
        self.catalog = self.root / "catalog"
        self.volumes = {name: self.root / name for name in VOLUME_NAMES}
        for path in self.volumes.values():
            path.mkdir()

    def open(self, stream_id="stream-A"):
        return ColdArchive(self.catalog, self.volumes, stream_id=stream_id)


class FakeSource:
    """Minimal retained-stream double used for conflict/gap cases."""

    def __init__(self, rows):
        self._rows = list(rows)
        self.acks = []
        self.fail_acks = 0
        self.raise_ack_error = 0

    def _position(self):
        return self.acks[-1] if self.acks else 0

    def read_archive(self, reader, limit):
        if reader != "cold":
            raise ValueError("unknown archive reader")
        position = self._position()
        start = next((index for index, (seq, _) in enumerate(self._rows)
                      if seq > position), len(self._rows))
        return self._rows[start:start + limit]

    def ack(self, reader, seq):
        if self.raise_ack_error and self.raise_ack_error > 0:
            self.raise_ack_error -= 1
            raise OSError("simulated source ack failure")
        if self.fail_acks and self.fail_acks > 0:
            self.fail_acks -= 1
            raise OSError("simulated source ack failure")
        self.acks.append(seq)

    def reset_ack(self):
        """Simulate a source rebuild: the same rows restart at sequence 1."""
        self.acks = []


class ColdArchiveUnitTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.harness = ColdArchiveHarness(tmp.name)
        self.root = self.harness.root

    def _source(self, count, pad="x" * 32):
        rows = []
        for seq in range(1, count + 1):
            rows.append((seq, {"n": seq, "p": pad}))
        return FakeSource(rows), [canonical({"n": s, "p": pad}) for s, _ in rows]

    def _drain(self, archive, source, limit=64):
        last = None
        while True:
            value = archive.archive(source, "cold", limit)
            if value is None:
                return last
            last = value

    # ---------------------------------------------------------- construction
    def test_constructor_validates_configuration_and_reopen_identity(self):
        with self.assertRaises(ValueError):
            ColdArchive(self.harness.catalog,
                        {f"v{i}": self.harness.volumes[f"v{i}"] for i in range(2)},
                        stream_id="s")
        with self.assertRaises(ValueError):
            ColdArchive(self.harness.catalog, self.harness.volumes, stream_id="")
        with self.assertRaises(ValueError):
            ColdArchive(self.harness.catalog, self.harness.volumes,
                        stream_id="has space")
        bad_volumes = dict(self.harness.volumes)
        bad_volumes["v0"] = "relative/path"
        with self.assertRaises(ValueError):
            ColdArchive(self.harness.catalog, bad_volumes, stream_id="s")
        nested = {**self.harness.volumes,
                  "v0": self.harness.catalog}
        with self.assertRaises(ValueError):
            ColdArchive(self.harness.catalog, nested, stream_id="s")
        # First use with a missing volume directory is rejected.
        missing_volumes = {name: self.root / f"w{i}"
                           for i, name in enumerate(VOLUME_NAMES)}
        missing_volumes["v2"].mkdir()
        missing_volumes["v0"].mkdir()
        # v1 intentionally absent.
        with self.assertRaises(ValueError):
            ColdArchive(self.root / "fresh-catalog", missing_volumes,
                        stream_id="s")

        archive = self.harness.open()
        source, _lines = self._source(5)
        self.assertEqual(self._drain(archive, source), 5)

        # Reopening with the same identity works even with an offline volume.
        self.harness.volumes["v1"].rename(self.root / "v1-away")
        reopened = self.harness.open()
        self.assertEqual(reopened.sealed_sequences, 5)
        (self.root / "v1-away").rename(self.harness.volumes["v1"])

        # Identity mismatches raise without touching the existing archive.
        with self.assertRaises(ValueError):
            self.harness.open(stream_id="stream-B")
        swapped = {f"v{i}": self.harness.volumes[f"v{(i + 1) % 3}"]
                   for i in range(3)}
        with self.assertRaises(ValueError):
            ColdArchive(self.harness.catalog, swapped, stream_id="stream-A")
        journal_before = (self.harness.catalog / "journal.jsonl").read_bytes()
        self.harness.open()
        self.assertEqual((self.harness.catalog / "journal.jsonl").read_bytes(),
                         journal_before)

    def test_first_use_rejects_nonempty_volumes(self):
        (self.harness.volumes["v0"] / "foreign").write_text("x")
        with self.assertRaises(ValueError):
            self.harness.open()
        self.assertFalse((self.harness.catalog / "identity.json").exists())

    def test_limit_validation(self):
        archive = self.harness.open()
        source, _ = self._source(3)
        for bad in (0, 65, True, 1.5):
            with self.assertRaises(ValueError):
                archive.archive(source, "cold", bad)

    # ------------------------------------------------------------- publishing
    def test_archive_publishes_overlap_and_restores_byte_exact_ranges(self):
        archive = self.harness.open()
        source, lines = self._source(100)
        # Mixed page sizes overlap already sealed sequences on every retry.
        for limit in (7, 13, 64, 2):
            archive.archive(source, "cold", limit)
        self._drain(archive, source, 31)
        self.assertEqual(source.acks[-1], 100)
        target = self.root / "all.jsonl"
        self.assertEqual(archive.restore(1, 100, target), 100)
        self.assertEqual(target.read_bytes(), b"".join(lines))
        partial = self.root / "part.jsonl"
        self.assertEqual(archive.restore(37, 58, partial), 22)
        self.assertEqual(partial.read_bytes(), b"".join(lines[36:58]))

    def test_reopen_after_publish_keeps_data_and_never_rewrites_healthy_files(self):
        archive = self.harness.open()
        source, lines = self._source(40)
        # Seal one batch but simulate a process exit before the source learns
        # of any acknowledgement.
        self.assertEqual(archive.archive(source, "cold", 11), 11)
        journal_lines_before = (self.harness.catalog / "journal.jsonl") \
            .read_text().splitlines()
        snapshots = {
            name: {p.name: (p.stat().st_size, p.read_bytes())
                   for p in path.iterdir()}
            for name, path in self.harness.volumes.items()}
        source.reset_ack()
        reopened = self.harness.open()
        # Re-pull a page ending inside the already sealed range: every
        # sequence is reused, with no new batch and no rewritten files.
        self.assertEqual(reopened.archive(source, "cold", 11), 11)
        self.assertEqual((self.harness.catalog / "journal.jsonl")
                         .read_text().splitlines(), journal_lines_before)
        for name, path in self.harness.volumes.items():
            current = {p.name: (p.stat().st_size, p.read_bytes())
                       for p in path.iterdir()}
            self.assertEqual(current, snapshots[name])
        target = self.root / "reopened.jsonl"
        self.assertEqual(reopened.restore(1, 11, target), 11)
        self.assertEqual(target.read_bytes(), b"".join(lines[:11]))

    def test_published_batch_survives_a_source_ack_failure(self):
        archive = self.harness.open()
        source, _lines = self._source(20)
        source.fail_acks = 1
        with self.assertRaises(ColdArchiveError) as caught:
            archive.archive(source, "cold", 8)
        self.assertEqual(caught.exception.reason, "source_ack_failed")
        self.assertEqual(source.acks, [])
        self.assertEqual(archive.sealed_sequences, 8)
        # Retrying the same page reuses the published batch and then confirms.
        self.assertEqual(archive.archive(source, "cold", 8), 8)
        self.assertEqual(source.acks, [8])
        self._drain(archive, source)
        target = self.root / "after-failure.jsonl"
        self.assertEqual(archive.restore(1, 20, target), 20)

    def test_capacity_full_blocks_new_sequences_and_acknowledgement(self):
        archive = self.harness.open()
        # 8193 rows: the archive may hold at most 8192 records.
        source, _lines = self._source(8193, pad="t")
        reasons = []
        while True:
            try:
                value = archive.archive(source, "cold", 64)
            except ColdArchiveError as exc:
                reasons.append(exc.reason)
                break
            if value is None:
                break
        self.assertEqual(reasons, ["capacity_full"])
        self.assertEqual(archive.sealed_sequences, 8192)
        # The final page was never acknowledged.
        self.assertEqual(source.acks[-1], 8192)
        # Sequence 8193 never entered the exportable range.
        with self.assertRaises(ValueError):
            archive.restore(8193, 8193, self.root / "none.jsonl")
        with self.assertRaises(ValueError):
            archive.restore(1, 8193, self.root / "over.jsonl")

    def test_source_conflict_and_source_gap_are_distinguished(self):
        archive = self.harness.open()
        good, _ = self._source(10)
        self._drain(archive, good, 5)
        # A different stream reuses overlapping sequence numbers.
        conflicting = FakeSource(
            [(seq, {"n": seq, "p": "DIFFERENT-CONTENT"}) for seq in range(1, 6)])
        with self.assertRaises(ColdArchiveError) as caught:
            archive.archive(conflicting, "cold", 5)
        self.assertEqual(caught.exception.reason, "source_conflict")
        self.assertEqual(conflicting.acks, [])
        # A page that jumps past sealed history is a gap.
        jumping = FakeSource([(12, {"n": 12, "p": "q"})])
        with self.assertRaises(ColdArchiveError) as caught:
            archive.archive(jumping, "cold", 1)
        self.assertEqual(caught.exception.reason, "source_gap")
        self.assertEqual(jumping.acks, [])

    def test_degraded_volume_blocks_new_publish_and_source_confirmation(self):
        archive = self.harness.open()
        source, _ = self._source(30)
        self.assertEqual(archive.archive(source, "cold", 10), 10)
        self.harness.volumes["v2"].rename(self.root / "v2-offline")
        try:
            with self.assertRaises(ColdArchiveError) as caught:
                archive.archive(source, "cold", 10)
            self.assertEqual(caught.exception.reason, "degraded")
            # No new sequence became exportable and the source did not advance.
            self.assertEqual(archive.sealed_sequences, 10)
            self.assertEqual(source.acks, [10])
        finally:
            (self.root / "v2-offline").rename(self.harness.volumes["v2"])
        self.assertEqual(archive.archive(source, "cold", 10), 20)

    def test_unwritable_volume_is_sink_error_without_partial_publication(self):
        archive = self.harness.open()
        source, _ = self._source(10)
        self.harness.volumes["v0"].chmod(0o555)
        try:
            with self.assertRaises(ColdArchiveError) as caught:
                archive.archive(source, "cold", 5)
            self.assertEqual(caught.exception.reason, "sink_error")
        finally:
            self.harness.volumes["v0"].chmod(0o755)
        self.assertEqual(archive.sealed_sequences, 0)
        self.assertEqual(source.acks, [])
        # The failed attempt left only swept-clean, empty volume directories.
        for path in self.harness.volumes.values():
            self.assertEqual(sorted(p.name for p in path.iterdir()
                                    if not p.name.endswith(".tmp")), [])
        self.assertEqual(archive.archive(source, "cold", 5), 5)

    # -------------------------------------------------------------- redundancy
    def test_any_single_volume_loss_still_restores_every_byte(self):
        archive = self.harness.open()
        source, lines = self._source(70)
        self._drain(archive, source, 9)
        for index, name in enumerate(VOLUME_NAMES):
            moved = self.root / f"away-{name}"
            self.harness.volumes[name].rename(moved)
            try:
                target = self.root / f"without-{name}.jsonl"
                self.assertEqual(archive.restore(1, 70, target), 70)
                self.assertEqual(target.read_bytes(), b"".join(lines))
            finally:
                moved.rename(self.harness.volumes[name])

    def test_corrupted_shard_is_detected_by_hash_not_size_or_json(self):
        archive = self.harness.open()
        source, lines = self._source(30)
        self._drain(archive, source, 7)
        target_file = next(self.harness.volumes["v1"].iterdir())
        raw = bytearray(target_file.read_bytes())
        raw[-5] ^= 0xA5  # same-length damage inside shard bytes
        target_file.write_bytes(bytes(raw))
        # The healthy copies still reconstruct every byte exactly.
        target = self.root / "despite-corruption.jsonl"
        self.assertEqual(archive.restore(1, 30, target), 30)
        self.assertEqual(target.read_bytes(), b"".join(lines))
        untouched = {
            name: {p.name: p.read_bytes()
                   for p in self.harness.volumes[name].iterdir()}
            for name in ("v0", "v2")}
        archive.repair("v1")
        for name in ("v0", "v2"):
            now = {p.name: p.read_bytes()
                   for p in self.harness.volumes[name].iterdir()}
            self.assertEqual(now, untouched[name])
        self.assertEqual(archive.restore(1, 30,
                                         self.root / "after-repair.jsonl"), 30)

    def test_truncation_and_double_loss_are_unrecoverable_with_target_preserved(self):
        archive = self.harness.open()
        source, _lines = self._source(20)
        self._drain(archive, source, 6)
        # Damage both copies of the same shard of the first batch: its only
        # carriers are volumes v0 and v2.  Each volume holds two shards in
        # one file, so clip enough of the tail to cut into the first shard of
        # each file without touching any third volume.
        first_batch = archive._ordered[0]
        for volume_index in (0, 2):
            path = archive._batch_file(volume_index, first_batch)
            raw = path.read_bytes()
            smallest_shard = min(shard["size"]
                                 for shard in first_batch["shards"])
            clip = smallest_shard + 1
            path.write_bytes(raw[:-clip])
        existing = self.root / "keep.jsonl"
        existing.write_bytes(b"PRECIOUS\n")
        with self.assertRaises(ColdArchiveError) as caught:
            archive.restore(1, 20, existing)
        self.assertEqual(caught.exception.reason, "unrecoverable")
        self.assertEqual(existing.read_bytes(), b"PRECIOUS\n")
        missing = self.root / "absent.jsonl"
        with self.assertRaises(ColdArchiveError) as caught:
            archive.restore(1, 20, missing)
        self.assertEqual(caught.exception.reason, "unrecoverable")
        self.assertFalse(missing.exists())

        # Two fully offline volumes remove every carrier of one shard too.
        self.harness.volumes["v0"].rename(self.root / "v0-gone")
        self.harness.volumes["v2"].rename(self.root / "v2-gone")
        try:
            with self.assertRaises(ColdArchiveError) as caught:
                archive.restore(1, 20, self.root / "also-gone.jsonl")
            self.assertEqual(caught.exception.reason, "unrecoverable")
            self.assertFalse((self.root / "also-gone.jsonl").exists())
        finally:
            (self.root / "v0-gone").rename(self.harness.volumes["v0"])
            (self.root / "v2-gone").rename(self.harness.volumes["v2"])

    def test_repair_rebuilds_empty_or_damaged_volume_from_cold_data(self):
        archive = self.harness.open()
        source, lines = self._source(45)
        self._drain(archive, source, 8)
        # Replace the damaged volume with an empty directory, as operations may.
        damaged = self.harness.volumes["v1"]
        for child in damaged.iterdir():
            child.unlink()
        archive.repair("v1")
        self.assertEqual(archive.restore(1, 45,
                                         self.root / "rebuilt.jsonl"), 45)
        # After repair, losing a *different* volume still exports everything.
        self.harness.volumes["v0"].rename(self.root / "v0-away")
        try:
            target = self.root / "second-failure.jsonl"
            self.assertEqual(archive.restore(1, 45, target), 45)
            self.assertEqual(target.read_bytes(), b"".join(lines))
        finally:
            (self.root / "v0-away").rename(self.harness.volumes["v0"])

    def test_repair_without_enough_survivors_is_unrecoverable(self):
        archive = self.harness.open()
        source, _ = self._source(15)
        self._drain(archive, source, 5)
        # v1 holds shards 1 and 2; with v0 and v2 offline it has no healthy
        # carrier for either shard, so nothing can be rebuilt.
        for child in self.harness.volumes["v1"].iterdir():
            child.unlink()
        self.harness.volumes["v0"].rename(self.root / "v0-gone")
        self.harness.volumes["v2"].rename(self.root / "v2-gone")
        try:
            with self.assertRaises(ColdArchiveError) as caught:
                archive.repair("v1")
            self.assertEqual(caught.exception.reason, "unrecoverable")
        finally:
            (self.root / "v0-gone").rename(self.harness.volumes["v0"])
            (self.root / "v2-gone").rename(self.harness.volumes["v2"])
        # The same repair succeeds once the donor volumes are back, using only
        # cold data (the source has not been asked for anything).
        archive.repair("v1")
        self.assertEqual(archive.restore(1, 15,
                                         self.root / "fully-repaired.jsonl"), 15)

    # --------------------------------------------------------------- restore
    def test_restore_validates_range_and_target_location(self):
        archive = self.harness.open()
        source, _ = self._source(10)
        self._drain(archive, source)
        with self.assertRaises(ValueError):
            archive.restore(0, 5, self.root / "x.jsonl")
        with self.assertRaises(ValueError):
            archive.restore(5, 4, self.root / "x.jsonl")
        with self.assertRaises(ValueError):
            archive.restore(1, 11, self.root / "x.jsonl")
        with self.assertRaises(ValueError):
            archive.restore(1, 1, self.harness.catalog / "inside.jsonl")
        with self.assertRaises(ValueError):
            archive.restore(1, 1, self.harness.volumes["v0"] / "inside.jsonl")

    def test_restore_to_an_existing_directory_fails_sink_error_and_keeps_it(self):
        archive = self.harness.open()
        source, _ = self._source(8)
        self._drain(archive, source)
        directory = self.root / "target-dir"
        directory.mkdir()
        (directory / "marker").write_text("unchanged")
        with self.assertRaises(ColdArchiveError) as caught:
            archive.restore(1, 8, directory)
        self.assertEqual(caught.exception.reason, "sink_error")
        self.assertEqual(sorted(p.name for p in directory.iterdir()), ["marker"])
        self.assertEqual((directory / "marker").read_text(), "unchanged")

    # ----------------------------------------------------- crash reconciliation
    def test_orphan_batch_files_and_temp_files_are_swept_on_reopen(self):
        archive = self.harness.open()
        source, lines = self._source(20)
        self._drain(archive, source, 7)
        # Simulate an exit between writing volume files and the catalog commit:
        # copy an existing batch file under a new sequence name on every volume,
        # plus leftover temp files, none of which the journal knows about.
        record = archive._ordered[0]
        for volume_index, name in enumerate(VOLUME_NAMES):
            original = archive._batch_file(volume_index, record)
            ghost_record = dict(record, first_seq=901, last_seq=910)
            ghost = archive._batch_file(volume_index, ghost_record)
            ghost.write_bytes(original.read_bytes())
            (self.harness.volumes[name] / "batch-0000000901.leftover.tmp") \
                .write_bytes(b"temp")
        reopened = self.harness.open()
        # Reopening never touches offline volumes; the first operation sweeps
        # files the catalog cannot account for.
        self.assertEqual(reopened.restore(1, 20,
                                          self.root / "before-sweep.jsonl"), 20)
        for path in self.harness.volumes.values():
            names = sorted(p.name for p in path.iterdir())
            self.assertTrue(
                all("901" not in name for name in names), names)
            self.assertTrue(
                all(not name.endswith(".tmp") for name in names), names)
        # The real batches are untouched and still export byte-exact.
        self.assertEqual(reopened.restore(1, 20,
                                          self.root / "swept.jsonl"), 20)
        self.assertEqual((self.root / "swept.jsonl").read_bytes(),
                         b"".join(lines))

    def test_a_torn_final_journal_line_is_ignored_and_history_stays_continuous(self):
        archive = self.harness.open()
        source, _lines = self._source(20)
        self._drain(archive, source, 6)
        sealed = archive.sealed_sequences
        self.assertEqual(sealed, 20)
        journal = self.harness.catalog / "journal.jsonl"
        good = journal.read_bytes()
        # A torn extra line (e.g. an interrupted duplicate append) is dropped.
        journal.write_bytes(good + b'{"first_seq": 7, "torn')
        reopened = self.harness.open()
        self.assertEqual(reopened.sealed_sequences, sealed)
        self.assertEqual(journal.read_bytes(), good)  # torn bytes removed
        self.assertEqual(reopened.restore(1, 20,
                                          self.root / "healed.jsonl"), 20)

    def test_volume_files_stay_inside_the_documented_quota(self):
        archive = self.harness.open()
        source, _ = self._source(120, pad="q" * 100)
        self._drain(archive, source, 11)
        records = [json.loads(line) for line in
                   (self.harness.catalog / "journal.jsonl")
                   .read_text().splitlines()]
        allowance = sum((2 * rec["data_size"] + 2) // 3 + 2 * 1024
                        for rec in records)
        for name, path in self.harness.volumes.items():
            used = sum(p.stat().st_size for p in path.iterdir()
                       if p.is_file())
            self.assertLessEqual(used, allowance, name)
        catalog_bytes = sum(p.stat().st_size
                            for p in self.harness.catalog.iterdir())
        self.assertLessEqual(catalog_bytes, 16 * 1024 * 1024)


if __name__ == "__main__":
    unittest.main()
