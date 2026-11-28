import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from event_relay import (
    BackpressureError,
    Delivery,
    Destination,
    DurableRelay,
    EventConflict,
    Field,
    Relay,
    StateStoreError,
)


def make_destinations(root):
    ops = Destination("ops", root / "ops.jsonl", [
        Field(("kind",), "kind", True),
        Field(("routing", "cluster"), "cluster", True)])
    usage = Destination("usage", root / "usage.jsonl", [
        Field(("kind",), "kind", True),
        Field(("usage", "count"), "count")])
    return ops, usage


def read_records(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_bytes().splitlines()]


class DurableRelayAcceptanceTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.state = self.root / "relay-state.json"
        self.ops, self.usage = make_destinations(self.root)
        self.e1 = {"kind": "e1", "routing": {"cluster": "blue", "token": "secret"},
                   "usage": {"count": 1}}
        self.e2 = {"kind": "e2", "routing": {"cluster": "green"},
                   "usage": {"count": 2}}

    def open_relay(self, destinations=None, max_pending=256):
        relay = DurableRelay(self.state,
                             destinations if destinations is not None
                             else [self.ops, self.usage],
                             max_pending=max_pending)
        self.addCleanup(relay.close)
        return relay

    # ------------------------------------------------ acceptance scenario 1
    def test_fanout_failure_recovery_idempotency_conflict_and_capacity(self):
        relay = self.open_relay(max_pending=4)
        self.assertEqual(relay.submit("e1", self.e1),
                         (Delivery("ops", "pending"), Delivery("usage", "pending")))
        self.assertEqual(relay.submit("e2", self.e2),
                         (Delivery("ops", "pending"), Delivery("usage", "pending")))
        # submit registers obligations only; no destination file yet.
        self.assertFalse(self.ops.path.exists())
        self.assertFalse(self.usage.path.exists())
        self.assertEqual(relay.pending(), {"ops": 2, "usage": 2})

        # Break the ops sink (path becomes a directory); usage stays healthy.
        self.ops.path.mkdir()
        ops_result = relay.drain("ops")
        self.assertEqual(ops_result, (Delivery("ops", "sink_error"),))
        self.assertEqual(relay.pending(), {"ops": 2, "usage": 2})
        usage_result = relay.drain("usage")
        self.assertEqual(usage_result,
                         (Delivery("usage", "written"), Delivery("usage", "written")))
        usage_rows = read_records(self.usage.path)
        self.assertEqual([row["event_id"] for row in usage_rows], ["e1", "e2"])
        self.assertEqual(usage_rows[0]["payload"], {"kind": "e1", "count": 1})
        # Unselected fields never reach the payload.
        self.assertEqual(set(usage_rows[0]), {"event_id", "payload"})
        self.assertNotIn("token", json.dumps(usage_rows[0]))
        self.assertEqual(usage_rows[1]["payload"], {"kind": "e2", "count": 2})

        # Idempotent retry adds neither obligations nor lines.
        retry = relay.submit("e1", json.loads(json.dumps(self.e1)))
        self.assertEqual(retry,
                         (Delivery("ops", "already_registered"),
                          Delivery("usage", "already_registered")))
        self.assertEqual(relay.pending(), {"ops": 2, "usage": 0})
        self.assertEqual(len(read_records(self.usage.path)), 2)

        # Same id, different event: conflict, no file writes, no progress reset.
        with self.assertRaises(EventConflict):
            relay.submit("e1", {"kind": "different", "routing": {"cluster": "x"}})
        self.assertEqual(relay.pending(), {"ops": 2, "usage": 0})
        self.assertEqual(len(read_records(self.usage.path)), 2)

        # Restore ops and drain only that destination, in submit order.
        self.ops.path.rmdir()
        recovered = relay.drain("ops")
        self.assertEqual(recovered,
                         (Delivery("ops", "written"), Delivery("ops", "written")))
        ops_rows = read_records(self.ops.path)
        self.assertEqual([row["event_id"] for row in ops_rows], ["e1", "e2"])
        self.assertEqual(ops_rows[0]["payload"], {"kind": "e1", "cluster": "blue"})
        self.assertEqual(ops_rows[1]["payload"], {"kind": "e2", "cluster": "green"})
        self.assertEqual(relay.pending(), {"ops": 0, "usage": 0})
        usage_bytes_after = self.usage.path.read_bytes()

        # Capacity freed: a new event can use the budget again; completed ids
        # still block reuse by a different event.
        e3 = relay.submit("e3", {"kind": "e3", "routing": {"cluster": "red"},
                                 "usage": {"count": 3}})
        self.assertEqual(e3, (Delivery("ops", "pending"), Delivery("usage", "pending")))
        with self.assertRaises(EventConflict):
            relay.submit("e1", {"kind": "changed", "routing": {"cluster": "z"}})
        relay.drain("ops")
        # Draining ops never touches the usage file.
        self.assertEqual(self.usage.path.read_bytes(), usage_bytes_after)
        relay.drain("usage")
        self.assertEqual([r["event_id"] for r in read_records(self.usage.path)],
                         ["e1", "e2", "e3"])

    def test_backpressure_rejects_new_ids_without_partial_state(self):
        relay = self.open_relay(max_pending=2)  # one event == two obligations
        relay.submit("e1", self.e1)
        with self.assertRaises(BackpressureError):
            relay.submit("e2", self.e2)
        self.assertEqual(relay.pending(), {"ops": 1, "usage": 1})
        self.assertFalse(self.ops.path.exists())
        # The rejected id was not registered: once capacity frees up it is new.
        relay.drain("ops")
        relay.drain("usage")
        self.assertEqual(relay.submit("e2", self.e2),
                         (Delivery("ops", "pending"), Delivery("usage", "pending")))
        with self.assertRaises(EventConflict):
            relay.submit("e1", {"kind": "nope", "routing": {"cluster": "c"}})

    # ------------------------------------------------ acceptance scenario 2
    def test_restart_rule_tightening_blocks_queue_head_then_recovers(self):
        relay = self.open_relay()
        relay.submit("e1", self.e1)
        relay.submit("e2", self.e2)
        # ops receives only e1; usage receives nothing, then the process exits.
        self.assertEqual(relay.drain("ops", limit=1), (Delivery("ops", "written"),))
        ops_before = self.ops.path.read_bytes()
        relay.close()
        self.assertFalse(self.usage.path.exists())

        # Reopen with the same state store; usage gains a new required field
        # that neither stored event carries.
        strict_usage = Destination("usage", self.usage.path, [
            Field(("kind",), "kind", True),
            Field(("usage", "count"), "count"),
            Field(("billing", "id"), "bid", True)])
        reopened = self.open_relay(destinations=[self.ops, strict_usage])
        blocked = reopened.drain("usage")
        self.assertEqual(blocked, (Delivery("usage", "missing_field", "bid"),))
        self.assertFalse(self.usage.path.exists())  # nothing appended, no skipping
        # e2 cannot bypass the blocked head e1.
        self.assertEqual(reopened.pending("usage"), 2)
        # ops state/output is untouched by the usage rule change.
        self.assertEqual(self.ops.path.read_bytes(), ops_before)
        reopened.close()

        # Caller rebuilds the rules so the stored events become deliverable
        # (the new field is optional; projections are taken from current rules).
        relaxed_usage = Destination("usage", self.usage.path, [
            Field(("kind",), "kind", True),
            Field(("usage", "count"), "count"),
            Field(("billing", "id"), "bid", False)])
        healed = self.open_relay(destinations=[self.ops, relaxed_usage])
        results = healed.drain("usage")
        self.assertEqual(results,
                         (Delivery("usage", "written"), Delivery("usage", "written")))
        rows = read_records(self.usage.path)
        self.assertEqual([row["event_id"] for row in rows], ["e1", "e2"])
        self.assertEqual(rows[0]["payload"], {"kind": "e1", "count": 1})
        # ops e1 is not rewritten; draining ops only appends the pending e2.
        self.assertEqual(healed.drain("ops"), (Delivery("ops", "written"),))
        ops_rows = read_records(self.ops.path)
        self.assertEqual([row["event_id"] for row in ops_rows], ["e1", "e2"])
        self.assertEqual(self.ops.path.read_bytes()[:len(ops_before)], ops_before)
        self.assertEqual(healed.pending(), {"ops": 0, "usage": 0})

    def test_plain_relay_emit_behaviors_remain_intact(self):
        relay = Relay([self.ops, self.usage])
        event = {"kind": "completed", "routing": {"cluster": "blue", "token": "s"},
                 "usage": {"count": 0}, "token": "outside"}
        self.assertEqual(relay.emit(event),
                         (Delivery("ops", "written"), Delivery("usage", "written")))
        self.assertEqual(json.loads(self.ops.path.read_bytes()),
                         {"kind": "completed", "cluster": "blue"})
        self.assertEqual(json.loads(self.usage.path.read_bytes()),
                         {"kind": "completed", "count": 0})
        self.ops.path.unlink()
        self.ops.path.mkdir()
        self.assertEqual(relay.emit({"kind": "retry", "routing": {"cluster": "blue"}}),
                         (Delivery("ops", "sink_error"), Delivery("usage", "written")))

    # ------------------------------------------------ acceptance scenario 3
    def _single_destination_relay(self):
        destination = Destination("ops", self.root / "solo.jsonl", [
            Field(("kind",), "kind", True)])
        relay = self.open_relay(destinations=[destination])
        return relay, destination

    def test_crash_before_any_write_replays_once(self):
        relay, destination = self._single_destination_relay()
        relay.submit("e1", {"kind": "e1"})
        relay.drain(destination.name)  # original durable line
        relay.submit("e2", {"kind": "e2"})
        original = destination.path.read_bytes()
        relay.close()
        # Process exits before e2 is written: file only holds the e1 line.
        reopened, _ = self._single_destination_relay()
        self.assertEqual(reopened.pending(destination.name), 1)
        self.assertEqual(reopened.drain(destination.name),
                         (Delivery(destination.name, "written"),))
        data = destination.path.read_bytes()
        self.assertTrue(data.startswith(original))  # original bytes preserved
        rows = read_records(destination.path)
        self.assertEqual([r["event_id"] for r in rows], ["e1", "e2"])
        self.assertEqual(reopened.drain(destination.name), ())

    def test_crash_after_torn_line_truncates_and_replays_once(self):
        relay, destination = self._single_destination_relay()
        relay.submit("e1", {"kind": "e1"})
        relay.drain(destination.name)
        relay.submit("e2", {"kind": "e2"})
        original = destination.path.read_bytes()
        relay.close()
        # Simulate death mid-append: only a byte prefix of the e2 record,
        # without a trailing newline.
        with open(destination.path, "ab") as handle:
            handle.write(b'{"event_id":"e2","paylo')
        reopened, _ = self._single_destination_relay()
        # Reconciliation removed the torn tail; the original line is intact.
        self.assertEqual(destination.path.read_bytes(), original)
        self.assertEqual(reopened.drain(destination.name),
                         (Delivery(destination.name, "written"),))
        rows = read_records(destination.path)
        self.assertEqual([r["event_id"] for r in rows], ["e1", "e2"])
        self.assertEqual(len([r for r in rows if r["event_id"] == "e2"]), 1)

    def test_crash_after_full_line_before_confirmation_does_not_duplicate(self):
        relay, destination = self._single_destination_relay()
        relay.submit("e1", {"kind": "e1"})
        relay.drain(destination.name)
        relay.submit("e2", {"kind": "e2"})
        original = destination.path.read_bytes()
        relay.close()
        # Full record + newline reached disk, but state still says pending.
        with open(destination.path, "ab") as handle:
            handle.write(json.dumps(
                {"event_id": "e2", "payload": {"kind": "e2"}},
                separators=(",", ":")).encode("ascii") + b"\n")
        full_before = destination.path.read_bytes()
        reopened, _ = self._single_destination_relay()
        self.assertEqual(reopened.pending(destination.name), 0)
        self.assertEqual(reopened.drain(destination.name), ())
        self.assertEqual(destination.path.read_bytes(), full_before)
        self.assertTrue(destination.path.read_bytes().startswith(original))
        rows = read_records(destination.path)
        self.assertEqual([r["event_id"] for r in rows], ["e1", "e2"])

    def test_foreign_corruption_fails_without_truncation(self):
        relay, destination = self._single_destination_relay()
        relay.submit("e1", {"kind": "e1"})
        relay.drain(destination.name)
        relay.close()

        # Complete but unrecognized line.
        destination.path.write_bytes(destination.path.read_bytes()
                                     + b'{"foreign": "record"}\n')
        foreign_bytes = destination.path.read_bytes()
        with self.assertRaises(StateStoreError):
            self._single_destination_relay()
        self.assertEqual(destination.path.read_bytes(), foreign_bytes)

        # Torn tail that is not attributable to this relay.
        destination.path.write_bytes(foreign_bytes + b"\x00binary garbage, no newline")
        foreign_bytes = destination.path.read_bytes()
        with self.assertRaises(StateStoreError):
            self._single_destination_relay()
        self.assertEqual(destination.path.read_bytes(), foreign_bytes)

        # Relay-shaped header for an id the state store does not know.
        destination.path.write_bytes(foreign_bytes + b'{"event_id":"stranger","payl')
        foreign_bytes = destination.path.read_bytes()
        with self.assertRaises(StateStoreError):
            self._single_destination_relay()
        self.assertEqual(destination.path.read_bytes(), foreign_bytes)

    # ------------------------------------------------ validation & integrity
    def test_invalid_inputs_are_rejected_before_any_persistent_change(self):
        relay = self.open_relay()
        bad_ids = ["", "x" * 129, "has space", "tab\t", 7, None]
        for bad_id in bad_ids:
            with self.assertRaises((ValueError, TypeError)):
                relay.submit(bad_id, {"kind": "ok"})
        with self.assertRaises(TypeError):
            relay.submit("e0", ["not", "an", "object"])
        with self.assertRaises(ValueError):
            relay.submit("e0", {"kind": float("nan")})
        with self.assertRaises(ValueError):
            relay.submit("e0", {"kind": float("inf")})
        with self.assertRaises(ValueError):
            relay.submit("e0", {"kind": {1, 2, 3}})  # set is not JSON
        with self.assertRaises(ValueError):
            relay.submit("e0", {"kind": "x" * (64 * 1024)})
        self.assertEqual(relay.pending(), {"ops": 0, "usage": 0})
        self.assertFalse(self.ops.path.exists())
        self.assertFalse(self.usage.path.exists())
        # Nothing was registered: the id can still be used with valid data.
        self.assertEqual(relay.submit("e0", {"kind": "ok"})[0].status, "pending")

    def test_constructor_arguments_are_validated(self):
        with self.assertRaises(ValueError):
            DurableRelay(self.state, [])
        with self.assertRaises(ValueError):
            DurableRelay(self.state, [self.ops, self.ops])
        dup_path = Destination("alias", self.ops.path, self.ops.fields)
        with self.assertRaises(ValueError):
            DurableRelay(self.state, [self.ops, dup_path])
        with self.assertRaises(ValueError):
            DurableRelay(self.state, [self.ops], max_pending=0)
        with self.assertRaises(ValueError):
            DurableRelay(self.state, [self.ops], max_pending=True)
        self.assertFalse(self.state.exists())

    def test_limit_and_ordering_semantics(self):
        relay = self.open_relay()
        relay.submit("e1", self.e1)
        relay.submit("e2", self.e2)
        self.assertEqual(relay.drain("usage", limit=0), ())
        first = relay.drain("usage", limit=1)
        self.assertEqual(first, (Delivery("usage", "written"),))
        self.assertEqual([r["event_id"] for r in read_records(self.usage.path)], ["e1"])
        rest = relay.drain("usage")
        self.assertEqual(rest, (Delivery("usage", "written"),))
        self.assertEqual([r["event_id"] for r in read_records(self.usage.path)],
                         ["e1", "e2"])
        with self.assertRaises(ValueError):
            relay.drain("usage", limit=-1)
        with self.assertRaises(ValueError):
            relay.drain("unknown")

    def test_projection_failure_keeps_todo_and_acts_as_barrier(self):
        relay = self.open_relay()
        relay.submit("e1", {"kind": "e1"})  # ops: missing required cluster
        relay.submit("e2", self.e2)
        result = relay.drain("ops")
        self.assertEqual(result, (Delivery("ops", "missing_field", "cluster"),))
        self.assertFalse(self.ops.path.exists())
        self.assertEqual(relay.pending("ops"), 2)
        # Loosen rules via reopen; both events then flow in order.
        relay.close()
        loose_ops = Destination("ops", self.ops.path, [Field(("kind",), "kind", True)])
        reopened = self.open_relay(destinations=[loose_ops, self.usage])
        self.assertEqual(
            [d.status for d in reopened.drain("ops")], ["written", "written"])
        self.assertEqual([r["event_id"] for r in read_records(self.ops.path)],
                         ["e1", "e2"])

    def test_corrupt_state_store_is_distinct_from_sink_errors(self):
        relay = self.open_relay()
        relay.submit("e1", self.e1)
        relay.close()
        self.state.write_text("{not valid json", encoding="ascii")
        with self.assertRaises(StateStoreError):
            self.open_relay()
        self.state.write_text(json.dumps({"version": 99}), encoding="ascii")
        with self.assertRaises(StateStoreError):
            self.open_relay()

    def test_destination_identity_mismatch_fails(self):
        relay = self.open_relay()
        relay.submit("e1", self.e1)
        relay.close()
        moved_usage = Destination("usage", self.root / "elsewhere.jsonl",
                                  self.usage.fields)
        with self.assertRaises(StateStoreError):
            self.open_relay(destinations=[self.ops, moved_usage])
        renamed = Destination("metrics", self.usage.path, self.usage.fields)
        with self.assertRaises(StateStoreError):
            self.open_relay(destinations=[self.ops, renamed])

    def test_state_store_allows_only_one_writer(self):
        relay = self.open_relay()
        with self.assertRaises(StateStoreError):
            DurableRelay(self.state, [self.ops, self.usage])
        relay.close()
        # Lock released on close: reopening the same store works.
        again = DurableRelay(self.state, [self.ops, self.usage])
        again.close()

    def test_completed_obligation_with_missing_record_is_state_inconsistency(self):
        relay = self.open_relay()
        relay.submit("e1", self.e1)
        relay.drain("ops")
        self.assertTrue(self.ops.path.exists())
        relay.close()
        self.ops.path.unlink()  # confirmed record vanished
        with self.assertRaises(StateStoreError):
            self.open_relay()

    def test_sink_retry_does_not_duplicate_records(self):
        relay = self.open_relay()
        relay.submit("e1", self.e1)
        self.ops.path.mkdir()
        self.assertEqual(relay.drain("ops"), (Delivery("ops", "sink_error"),))
        self.ops.path.rmdir()
        self.assertEqual(relay.drain("ops"), (Delivery("ops", "written"),))
        self.assertEqual(len(read_records(self.ops.path)), 1)
        relay.close()
        reopened = self.open_relay()
        self.assertEqual(reopened.pending(), {"ops": 0, "usage": 1})
        self.assertEqual(reopened.drain("ops"), ())

    def test_empty_projection_and_invalid_value_keep_todos_in_order(self):
        optional = Destination("opt", self.root / "opt.jsonl", [
            Field(("absent",), "x"), Field(("also",), "y")])
        strict = Destination("strict", self.root / "strict.jsonl", [
            Field(("kind",), "kind", True)])
        relay = self.open_relay(destinations=[optional, strict])
        relay.submit("e1", {"kind": "ok"})           # opt: empty projection
        relay.submit("e2", {"kind": {"nested": 1}})  # strict: invalid value
        self.assertEqual(relay.drain("opt"),
                         (Delivery("opt", "empty_projection"),))
        self.assertFalse(optional.path.exists())
        # e1 is legal for strict and writes first; e2 then blocks at the head.
        self.assertEqual(relay.drain("strict"),
                         (Delivery("strict", "written"),
                          Delivery("strict", "invalid_value", "kind")))
        self.assertEqual([r["event_id"] for r in read_records(strict.path)], ["e1"])
        self.assertEqual(relay.pending(), {"opt": 2, "strict": 1})
        # Both queues keep their head todo; repeated drain reproduces the
        # failure instead of skipping or duplicating anything.
        self.assertEqual(relay.drain("opt", limit=1)[0].status, "empty_projection")
        self.assertEqual(relay.drain("strict", limit=1),
                         (Delivery("strict", "invalid_value", "kind"),))
        self.assertFalse(optional.path.exists())
        self.assertEqual(len(read_records(strict.path)), 1)

    def test_state_store_io_failure_is_not_a_sink_error_and_leaves_no_partial_state(self):
        relay = self.open_relay()
        relay.submit("e1", self.e1)
        # Make the state directory unwritable; the next persist cannot publish.
        self.root.chmod(0o555)
        try:
            with self.assertRaises(StateStoreError):
                relay.submit("e2", self.e2)
        finally:
            self.root.chmod(0o755)
        # In-memory attempt was rolled back: id not registered, no obligation.
        self.assertEqual(relay.pending(), {"ops": 1, "usage": 1})
        self.assertFalse(self.ops.path.exists())
        self.assertFalse(self.usage.path.exists())
        with self.assertRaises(EventConflict):
            relay.submit("e1", {"kind": "other", "routing": {"cluster": "c"}})
        accepted = relay.submit("e2", self.e2)
        self.assertEqual([d.status for d in accepted], ["pending", "pending"])

    def test_resubmit_after_completion_is_idempotent_and_still_guards_identity(self):
        relay = self.open_relay()
        relay.submit("e1", self.e1)
        relay.drain("ops")
        relay.drain("usage")
        self.assertEqual(relay.pending(), {"ops": 0, "usage": 0})
        lines_before = (self.ops.path.read_bytes(), self.usage.path.read_bytes())
        again = relay.submit("e1", self.e1)
        self.assertEqual([d.status for d in again],
                         ["already_registered", "already_registered"])
        self.assertEqual((self.ops.path.read_bytes(), self.usage.path.read_bytes()),
                         lines_before)
        with self.assertRaises(EventConflict):
            relay.submit("e1", {"kind": "changed", "routing": {"cluster": "z"}})


if __name__ == "__main__":
    unittest.main()
