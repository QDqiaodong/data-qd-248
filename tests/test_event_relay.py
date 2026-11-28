import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from event_relay import Delivery, Destination, Field, Relay


class EventRelayTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.ops = Destination("ops", self.root / "ops.jsonl", [
            Field(("kind",), "kind", True), Field(("routing", "cluster"), "cluster", True)])
        self.usage = Destination("usage", self.root / "usage.jsonl", [
            Field(("kind",), "kind", True), Field(("usage", "count"), "count")])
        self.relay = Relay([self.ops, self.usage])

    def test_different_allowlists_write_distinct_files(self):
        event = {"kind": "completed", "routing": {"cluster": "blue", "token": "example-secret"},
                 "usage": {"count": 0}, "token": "outside-policy"}
        self.assertEqual(self.relay.emit(event), (Delivery("ops", "written"), Delivery("usage", "written")))
        self.assertEqual(json.loads(self.ops.path.read_bytes()), {"kind": "completed", "cluster": "blue"})
        self.assertEqual(json.loads(self.usage.path.read_bytes()), {"kind": "completed", "count": 0})
        self.assertEqual(event["routing"]["token"], "example-secret")

    def test_missing_required_field_rejects_only_its_destination(self):
        self.assertEqual(self.relay.emit({"kind": "retry"}), (
            Delivery("ops", "missing_field", "cluster"), Delivery("usage", "written")))
        self.assertFalse(self.ops.path.exists())
        self.assertEqual(json.loads(self.usage.path.read_bytes()), {"kind": "retry"})

    def test_container_at_allowed_path_cannot_copy_unexamined_subtree(self):
        self.relay.emit({"kind": "one", "routing": {"cluster": "blue"}})
        before = self.ops.path.read_bytes()
        result = self.relay.emit({"kind": "two", "routing": {"cluster": {"token": "must not leak"}}})
        self.assertEqual(result[0], Delivery("ops", "invalid_value", "cluster"))
        self.assertEqual(self.ops.path.read_bytes(), before)
        self.assertEqual(len(self.usage.path.read_bytes().splitlines()), 2)

    def test_sink_failure_does_not_stop_other_sink(self):
        self.ops.path.mkdir()
        self.assertEqual(self.relay.emit({"kind": "retry", "routing": {"cluster": "blue"}}), (
            Delivery("ops", "sink_error"), Delivery("usage", "written")))

    def test_empty_projection_and_duplicate_destination_file(self):
        opted = Destination("optional", self.root / "optional.jsonl", [Field(("absent",), "x")])
        self.assertEqual(Relay([opted]).emit({}), (Delivery("optional", "empty_projection"),))
        self.assertFalse(opted.path.exists())
        with self.assertRaises(ValueError):
            Relay([self.ops, Destination("alias", self.ops.path, self.ops.fields)])

    def test_unsupported_number_does_not_abort_fanout(self):
        result = self.relay.emit({"kind": "done", "routing": {"cluster": "blue"},
                                  "usage": {"count": 10**5000}})
        self.assertEqual(result, (Delivery("ops", "written"), Delivery("usage", "invalid_value", "count")))
        self.assertFalse(self.usage.path.exists())
