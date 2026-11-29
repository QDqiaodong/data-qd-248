import json
import subprocess
import sys
import textwrap
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parent.parent

STREAM_SCRIPT = textwrap.dedent(r'''
    import json
    import os
    import resource
    import sys
    from pathlib import Path

    resource.setrlimit(resource.RLIMIT_AS, (96 * 1024 * 1024,) * 2)
    sys.path.insert(0, sys.argv[2])
    from event_relay import (ColdArchive, ColdArchiveError, Field, Relay,
                             RetainedDestination)

    root = Path(sys.argv[1])
    line_target = 46 * 1024
    # Pin the JSON overhead so every projected line has the same byte length.
    overhead = len((json.dumps({"n": 10000, "p": ""},
                               separators=(",", ":")) + "\n").encode("ascii"))
    pad_len = line_target - overhead
    count = 2304  # ~105.8 MiB of raw projection lines, above the 96 MiB cap.

    retained = RetainedDestination(
        "retained", root / "retained",
        [Field(("n",), "n", True), Field(("p",), "p")],
        readers=("cold",), max_bytes=128 * 1024 * 1024, preview_bytes=4096)
    relay = Relay([retained])
    volumes = {f"v{i}": root / f"vol{i}" for i in range(3)}
    for path in volumes.values():
        path.mkdir()
    archive = ColdArchive(root / "catalog", volumes, stream_id="stream-big")

    def projected(index):
        return {"n": index, "p": "x" * pad_len}

    def canonical(payload):
        return (json.dumps(payload, allow_nan=False, separators=(",", ":"),
                           sort_keys=True, ensure_ascii=True) + "\n").encode("ascii")

    # Generate and archive in at-most-64-row pages; nothing is accumulated.
    total_bytes = 0
    for index in range(1, count + 1):
        result = relay.emit(projected(index))
        assert result[0].status == "written", (index, result)
        total_bytes += len(canonical(projected(index)))
    assert total_bytes > 96 * 1024 * 1024, total_bytes

    while True:
        last = archive.archive(retained, "cold", 64)
        if last is None:
            break
    assert retained._reader_ack["cold"] == count
    assert retained._retained_bytes == 0
    records = [json.loads(line) for line in
               (root / "catalog" / "journal.jsonl").read_text().splitlines()]
    assert len(records) >= count / 64  # at least one batch per full page

    # Quota: every volume stays inside the sum of per-batch allowances.
    allowances = {}
    for name, path in volumes.items():
        used = sum(p.stat().st_size for p in path.iterdir() if p.is_file())
        allowance = sum((2 * rec["data_size"] + 2) // 3 + 2 * 1024
                        for rec in records)
        allowances[name] = [used, allowance]
        assert used <= allowance, (name, used, allowance)
    catalog_bytes = sum(p.stat().st_size
                        for p in (root / "catalog").iterdir())
    assert catalog_bytes <= 16 * 1024 * 1024, catalog_bytes

    # Take one volume offline and export a range spanning many batches,
    # verifying every line against a freshly regenerated projection.
    volumes["v1"].rename(root / "v1-hidden")
    target = root / "export.jsonl"
    first, last_seq = 100, count - 100
    rows = archive.restore(first, last_seq, target)
    expected_rows = last_seq - first + 1
    assert rows == expected_rows, (rows, expected_rows)

    with target.open("rb") as handle:
        order = first
        for raw_line in handle:
            payload = json.loads(raw_line.decode("ascii"))
            assert payload == projected(order), (order, payload)
            assert raw_line == canonical(projected(order))
            order += 1
    assert order == last_seq + 1

    # The export never required the whole archive in memory: a second,
    # narrower range works under the same address-space limit.
    narrow = archive.restore(count - 5, count, root / "narrow.jsonl")
    assert narrow == 6
    (root / "v1-hidden").rename(volumes["v1"])

    # Repair the returned volume and then lose a different one; compare the
    # two exports line-by-line instead of holding either file in memory.
    archive.repair("v1")
    volumes["v2"].rename(root / "v2-hidden")
    again = archive.restore(first, last_seq, root / "export-again.jsonl")
    assert again == expected_rows
    with target.open("rb") as left, \
            (root / "export-again.jsonl").open("rb") as right:
        for line in left:
            assert line == right.readline()
        assert right.readline() == b""
    (root / "v2-hidden").rename(volumes["v2"])

    print(json.dumps({"ok": True, "count": count, "total_bytes": total_bytes,
                      "batches": len(records),
                      "volume_used": {name: values[0]
                                      for name, values in allowances.items()},
                      "volume_allowance": {name: values[1]
                                           for name, values in allowances.items()},
                      "catalog_bytes": catalog_bytes,
                      "export_rows": rows}))
''')


class ColdArchiveStreamingTest(unittest.TestCase):
    def test_over_96mib_archive_and_streaming_restore_under_96mib_address_space(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        proc = subprocess.run(
            [sys.executable, "-I", "-c", STREAM_SCRIPT, tmp.name, str(ROOT)],
            capture_output=True, text=True, timeout=600)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        payload = json.loads(proc.stdout)
        self.assertTrue(payload["ok"])
        self.assertGreater(payload["total_bytes"], 96 * 1024 * 1024)
        self.assertEqual(payload["export_rows"],
                         payload["count"] - 100 - 100 + 1)
        for name in ("v0", "v1", "v2"):
            self.assertLessEqual(payload["volume_used"][name],
                                 payload["volume_allowance"][name])
        self.assertLessEqual(payload["catalog_bytes"], 16 * 1024 * 1024)


if __name__ == "__main__":
    unittest.main()
