import json
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from event_relay import (
    Delivery,
    Destination,
    Field,
    NoPlacement,
    PartitionRelay,
    RebalanceInProgress,
)

CAPACITIES = {"a": 1, "b": 1, "c": 2, "d": 1}
ELIGIBLE = {
    "alpha": {"a", "b"},
    "beta": {"b", "c"},
    "gamma": {"a", "c"},
    "steady": {"d"},
}
# alpha loses its "a" option: beta must make room on b, gamma stays on c.
REROUTED = dict(ELIGIBLE, alpha={"b"})
# beta pinned to b as well: no complete assignment despite spare total capacity.
IMPOSSIBLE = dict(REROUTED, beta={"b"})
# After the first reroute (alpha->b, beta->c): the two need each other's slot.
SWAP = dict(ELIGIBLE, alpha={"c"}, beta={"b"})

INITIAL = {"alpha": "a", "beta": "b", "gamma": "c", "steady": "d"}
REROUTED_PLAN = {"alpha": "b", "beta": "c", "gamma": "c", "steady": "d"}
SWAP_PLAN = {"alpha": "c", "beta": "b", "gamma": "c", "steady": "d"}


class GatedDestination(Destination):
    """A Destination whose deliver can be held at a sync point before writing."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.entered = threading.Event()
        self.release = threading.Event()
        self.release.set()
        self.attempts = []

    def deliver(self, event):
        self.attempts.append(event.get("tag") if isinstance(event, dict) else None)
        self.entered.set()
        self.release.wait()
        return super().deliver(event)


def make_sink(cls, root, name):
    return cls(name, root / f"{name}.jsonl", [
        Field(("tag",), "tag", True),
        Field(("meta", name), f"{name}_mark"),
    ])


def read_jsonl(path):
    if not path.is_file():
        return []
    return [json.loads(line) for line in path.read_text(encoding="ascii").splitlines()]


def all_tags(sinks):
    return [row["tag"] for name in sorted(sinks) for row in read_jsonl(sinks[name].path)]


class PartitionRelayScenarioTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.sinks = {name: make_sink(GatedDestination, self.root, name)
                      for name in "abcd"}
        self.relay = PartitionRelay(
            [self.sinks[name] for name in "abcd"], CAPACITIES, ELIGIBLE)

    def emit(self, partition, tag, **meta):
        event = {"tag": tag}
        if meta:
            event["meta"] = meta
        return self.relay.emit(partition, event)

    def start_held_write(self, sink_name, partition, event):
        """Hold one emit for ``partition`` inside the sink's deliver."""
        sink = self.sinks[sink_name]
        sink.release.clear()
        outcome = {}

        def run():
            outcome["delivery"] = self.relay.emit(partition, event)

        writer = threading.Thread(target=run)
        writer.start()
        self.assertTrue(sink.entered.wait(5), "write never entered deliver")
        return writer, outcome

    @staticmethod
    def finish_held_write(sink, writer):
        sink.release.set()
        writer.join(5)
        assert not writer.is_alive(), "held write did not finish after release"

    # ---------------------------------------------------- required scenario 1
    def test_rehearsal_then_applied_reroute(self):
        relay = self.relay
        # Initial assignment follows the tie-break rule alone: a/b/c/d.
        self.assertEqual(relay.plan(ELIGIBLE), INITIAL)
        # The returned mapping is a copy: forging it cannot reroute the relay.
        forged = relay.plan(ELIGIBLE)
        forged["alpha"] = "d"
        self.assertEqual(relay.plan(ELIGIBLE), INITIAL)

        # One eligibility change: alpha loses "a".  The minimal-migration plan
        # is b/c/c/d -- beta makes room on b, and gamma does not migrate just
        # to reach the lexicographically earlier a.
        self.assertEqual(relay.plan(REROUTED), REROUTED_PLAN)
        # A rehearsal writes nothing, reserves nothing and changes no route.
        self.assertEqual(self.emit("alpha", "still-a", a="A1", b="B1"),
                         Delivery("a", "written"))
        self.assertEqual(read_jsonl(self.sinks["a"].path),
                         [{"tag": "still-a", "a_mark": "A1"}])
        self.assertFalse(self.sinks["b"].path.exists())

        # Pinning beta to b too: alpha and beta cannot share b's single slot,
        # so there is no complete assignment even though total capacity is 5.
        with self.assertRaises(NoPlacement):
            relay.plan(IMPOSSIBLE)
        with self.assertRaises(NoPlacement):
            relay.begin_rebalance(IMPOSSIBLE)
        self.assertIsInstance(NoPlacement("x"), ValueError)
        # The failed begin started no switch; the old routes still write.
        self.assertTrue(relay.advance_rebalance())
        self.assertEqual(self.emit("alpha", "still-a-2", a="A2"),
                         Delivery("a", "written"))

        # Apply the solvable plan; with no write in flight one advance finishes.
        self.assertEqual(relay.begin_rebalance(REROUTED), REROUTED_PLAN)
        self.assertTrue(relay.advance_rebalance())
        self.assertEqual(self.emit("alpha", "new-alpha", a="A9", b="B9"),
                         Delivery("b", "written"))
        self.assertEqual(self.emit("beta", "new-beta", c="C8"),
                         Delivery("c", "written"))
        self.assertEqual(self.emit("gamma", "new-gamma", a="A7", c="C7"),
                         Delivery("c", "written"))
        self.assertEqual(self.emit("steady", "new-steady", d="D6"),
                         Delivery("d", "written"))
        # Each file holds only its own destination's projection of the tags.
        self.assertEqual(read_jsonl(self.sinks["a"].path),
                         [{"tag": "still-a", "a_mark": "A1"},
                          {"tag": "still-a-2", "a_mark": "A2"}])
        self.assertEqual(read_jsonl(self.sinks["b"].path),
                         [{"tag": "new-alpha", "b_mark": "B9"}])
        self.assertEqual(read_jsonl(self.sinks["c"].path),
                         [{"tag": "new-beta", "c_mark": "C8"},
                          {"tag": "new-gamma", "c_mark": "C7"}])
        self.assertEqual(read_jsonl(self.sinks["d"].path),
                         [{"tag": "new-steady", "d_mark": "D6"}])

    # ---------------------------------------------------- required scenario 2
    def test_handoff_waits_for_inflight_write(self):
        relay = self.relay
        self.assertEqual(relay.plan(ELIGIBLE), INITIAL)
        # An alpha write is accepted by a and held inside its deliver.
        writer, outcome = self.start_held_write(
            "a", "alpha", {"tag": "alpha-old", "meta": {"a": "A0"}})

        self.assertEqual(relay.begin_rebalance(REROUTED), REROUTED_PLAN)
        # Migrating partitions reject new writes with the old destination's
        # Delivery; handoff_busy wins over the in-flight write on alpha.
        self.assertEqual(self.emit("alpha", "alpha-rejected", b="B1"),
                         Delivery("a", "handoff_busy"))
        # beta has not moved yet: rejected too, and nothing is written for it.
        self.assertEqual(self.emit("beta", "beta-early", c="C0"),
                         Delivery("b", "handoff_busy"))
        # steady keeps its destination and is really delivered.
        self.assertEqual(self.emit("steady", "steady-1", d="D1"),
                         Delivery("d", "written"))

        # One advance moves beta (c has a spare slot); alpha's open write
        # blocks its own handoff, so the switch is not complete.
        self.assertFalse(relay.advance_rebalance())
        self.assertEqual(self.emit("beta", "beta-1", c="C1"),
                         Delivery("c", "written"))
        self.assertEqual(self.emit("gamma", "gamma-1", c="C2"),
                         Delivery("c", "written"))
        self.assertEqual(self.emit("alpha", "alpha-rejected", b="B1"),
                         Delivery("a", "handoff_busy"))
        # plan and begin_rebalance are refused while the switch is unfinished.
        with self.assertRaises(RebalanceInProgress):
            relay.plan(REROUTED)
        with self.assertRaises(RebalanceInProgress):
            relay.begin_rebalance(REROUTED)

        # Release the old write: it lands in a exactly once, never replayed.
        self.finish_held_write(self.sinks["a"], writer)
        self.assertEqual(outcome["delivery"], Delivery("a", "written"))
        self.assertEqual(self.sinks["a"].attempts, ["alpha-old"])
        self.assertTrue(relay.advance_rebalance())
        self.assertEqual(self.emit("alpha", "alpha-new", b="B2"),
                         Delivery("b", "written"))

        self.assertEqual(read_jsonl(self.sinks["a"].path),
                         [{"tag": "alpha-old", "a_mark": "A0"}])
        self.assertEqual(read_jsonl(self.sinks["b"].path),
                         [{"tag": "alpha-new", "b_mark": "B2"}])
        self.assertEqual(read_jsonl(self.sinks["c"].path),
                         [{"tag": "beta-1", "c_mark": "C1"},
                          {"tag": "gamma-1", "c_mark": "C2"}])
        self.assertEqual(read_jsonl(self.sinks["d"].path),
                         [{"tag": "steady-1", "d_mark": "D1"}])
        # Rejected tags never secretly landed anywhere.
        self.assertNotIn("alpha-rejected", all_tags(self.sinks))
        self.assertNotIn("beta-early", all_tags(self.sinks))
        # The switch is over: planning is allowed again.
        self.assertEqual(relay.plan(REROUTED), REROUTED_PLAN)

    def test_finished_old_write_sink_error_is_not_replayed(self):
        relay = self.relay
        writer, outcome = self.start_held_write(
            "a", "alpha", {"tag": "alpha-old", "meta": {"a": "A0"}})

        self.assertEqual(relay.begin_rebalance(REROUTED), REROUTED_PLAN)
        self.assertFalse(relay.advance_rebalance())
        self.assertEqual(self.emit("alpha", "alpha-rejected"),
                         Delivery("a", "handoff_busy"))
        self.assertEqual(self.emit("steady", "steady-1", d="D1"),
                         Delivery("d", "written"))
        # The held write now fails at the real sink: a's path is a directory.
        self.sinks["a"].path.mkdir()
        self.finish_held_write(self.sinks["a"], writer)
        self.assertEqual(outcome["delivery"], Delivery("a", "sink_error"))
        # sink_error also ends the old write; it was attempted at most once.
        self.assertEqual(self.sinks["a"].attempts, ["alpha-old"])

        self.assertTrue(relay.advance_rebalance())
        self.assertEqual(self.emit("alpha", "alpha-new", b="B2"),
                         Delivery("b", "written"))
        self.assertEqual(self.emit("beta", "beta-1", c="C1"),
                         Delivery("c", "written"))
        self.assertEqual(self.emit("gamma", "gamma-1", c="C2"),
                         Delivery("c", "written"))
        # The failed old write was not replayed to the new destination or
        # anywhere else; only the post-switch tag reached b.
        self.assertEqual(read_jsonl(self.sinks["b"].path),
                         [{"tag": "alpha-new", "b_mark": "B2"}])
        self.assertEqual(read_jsonl(self.sinks["c"].path),
                         [{"tag": "beta-1", "c_mark": "C1"},
                          {"tag": "gamma-1", "c_mark": "C2"}])
        self.assertNotIn("alpha-old", all_tags(self.sinks))
        self.assertNotIn("alpha-rejected", all_tags(self.sinks))

    def test_full_capacity_swap_completes_in_one_advance(self):
        relay = self.relay
        # Reach alpha->b, beta->c, gamma->c, steady->d first.
        self.assertEqual(relay.begin_rebalance(REROUTED), REROUTED_PLAN)
        self.assertTrue(relay.advance_rebalance())
        self.assertEqual(self.emit("alpha", "alpha-1", b="B1"),
                         Delivery("b", "written"))
        # Hold a beta write inside c's deliver; c is full (beta + gamma).
        writer, outcome = self.start_held_write(
            "c", "beta", {"tag": "beta-old", "meta": {"c": "C0"}})

        # alpha may only go to c and beta only to b: each needs the other's
        # slot, and c has no spare capacity while beta's write is open.
        self.assertEqual(relay.begin_rebalance(SWAP), SWAP_PLAN)
        self.assertFalse(relay.advance_rebalance())
        self.assertEqual(self.emit("alpha", "alpha-early", c="C9"),
                         Delivery("b", "handoff_busy"))
        self.assertEqual(self.emit("beta", "beta-early", b="B9"),
                         Delivery("c", "handoff_busy"))
        # alpha must not reach c early: c still holds only the open write.
        self.assertEqual(read_jsonl(self.sinks["c"].path), [])

        # Release the old write; it finishes against c, its accepted target.
        self.finish_held_write(self.sinks["c"], writer)
        self.assertEqual(outcome["delivery"], Delivery("c", "written"))
        self.assertEqual(self.sinks["c"].attempts, ["beta-old"])
        # The next advance completes the full-capacity swap atomically.
        self.assertTrue(relay.advance_rebalance())
        self.assertEqual(self.emit("alpha", "alpha-2", c="C3"),
                         Delivery("c", "written"))
        self.assertEqual(self.emit("beta", "beta-2", b="B3"),
                         Delivery("b", "written"))
        # Each partition wrote only to its new destination afterwards.
        self.assertEqual(read_jsonl(self.sinks["b"].path),
                         [{"tag": "alpha-1", "b_mark": "B1"},
                          {"tag": "beta-2", "b_mark": "B3"}])
        self.assertEqual(read_jsonl(self.sinks["c"].path),
                         [{"tag": "beta-old", "c_mark": "C0"},
                          {"tag": "alpha-2", "c_mark": "C3"}])
        # deliver was never invoked for rejected emits.
        self.assertEqual(self.sinks["b"].attempts, ["alpha-1", "beta-2"])
        self.assertEqual(self.sinks["c"].attempts, ["beta-old", "alpha-2"])
        self.assertNotIn("alpha-early", all_tags(self.sinks))
        self.assertNotIn("beta-early", all_tags(self.sinks))

    # ------------------------------------------------------- busy rejections
    def test_partition_and_sink_busy_do_not_wait(self):
        relay = self.relay
        relay.begin_rebalance(REROUTED)
        self.assertTrue(relay.advance_rebalance())
        # beta and gamma now share c; hold a beta write inside c's deliver.
        writer, outcome = self.start_held_write(
            "c", "beta", {"tag": "beta-1", "meta": {"c": "C1"}})
        # Same partition: partition_busy.  Same file, other partition:
        # sink_busy.  Both come back immediately, without waiting for c.
        self.assertEqual(self.emit("beta", "beta-2"), Delivery("c", "partition_busy"))
        self.assertEqual(self.emit("gamma", "gamma-1"), Delivery("c", "sink_busy"))
        # Other idle destinations and operations are not held back either.
        self.assertEqual(self.emit("alpha", "alpha-1", b="B1"),
                         Delivery("b", "written"))
        self.assertEqual(self.emit("steady", "steady-1", d="D1"),
                         Delivery("d", "written"))
        self.assertEqual(relay.plan(REROUTED), REROUTED_PLAN)

        self.finish_held_write(self.sinks["c"], writer)
        self.assertEqual(outcome["delivery"], Delivery("c", "written"))
        self.assertEqual(self.emit("gamma", "gamma-2", c="C2"),
                         Delivery("c", "written"))
        self.assertEqual(read_jsonl(self.sinks["c"].path),
                         [{"tag": "beta-1", "c_mark": "C1"},
                          {"tag": "gamma-2", "c_mark": "C2"}])


class PartitionRelayRulesTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def sink(self, name, directory="."):
        return Destination(name, self.root / directory / f"{name}.jsonl",
                           [Field(("tag",), "tag", True)])

    def test_tie_break_prefers_lexicographically_smallest_sequence(self):
        x, y, z = self.sink("x"), self.sink("y"), self.sink("z")
        relay = PartitionRelay([x, y, z], {"x": 1, "y": 1, "z": 1},
                               {"p1": {"x", "z"}, "p2": {"y", "z"}})
        # The initial assignment is the tie-break minimum: (x, y).
        self.assertEqual(relay.plan({"p1": {"x", "z"}, "p2": {"y", "z"}}),
                         {"p1": "x", "p2": "y"})
        # Every remaining complete assignment migrates both partitions; the
        # smallest destination-name sequence (y, x) beats (y, z) and (z, x).
        self.assertEqual(relay.plan({"p1": {"y", "z"}, "p2": {"x", "z"}}),
                         {"p1": "y", "p2": "x"})

    def test_constructor_snapshots_arguments(self):
        x, y = self.sink("x"), self.sink("y")
        capacities = {"x": 1, "y": 1}
        eligible = {"p1": {"x"}, "p2": {"y"}}
        relay = PartitionRelay([x, y], capacities, eligible)
        eligible["p1"] = {"y"}       # too late: already snapshotted
        capacities["x"] = 32
        self.assertEqual(relay.plan({"p1": {"x"}, "p2": {"y"}}),
                         {"p1": "x", "p2": "y"})

    def test_validation_and_placement_errors(self):
        x, y = self.sink("x"), self.sink("y")
        with self.assertRaises(ValueError):
            PartitionRelay([], {"x": 1}, {"p": {"x"}})
        with self.assertRaises(ValueError):
            PartitionRelay([x, object()], {"x": 1, "y": 1}, {"p": {"x"}})
        with self.assertRaises(ValueError):
            PartitionRelay([x, x], {"x": 1}, {"p": {"x"}})
        with self.assertRaises(ValueError):
            PartitionRelay([self.sink("has space")], {"has space": 1},
                           {"p": {"has space"}})
        nine = [Destination(f"d{i}", self.root / f"d{i}.jsonl",
                            [Field(("tag",), "tag", True)]) for i in range(9)]
        with self.assertRaises(ValueError):
            PartitionRelay(nine, {f"d{i}": 1 for i in range(9)}, {"p": {"d0"}})
        # capacities must cover exactly the destinations, integers 1-32
        with self.assertRaises(ValueError):
            PartitionRelay([x, y], {"x": 1}, {"p": {"x"}})
        with self.assertRaises(ValueError):
            PartitionRelay([x, y], {"x": 1, "y": True}, {"p": {"x"}})
        with self.assertRaises(ValueError):
            PartitionRelay([x, y], {"x": 0, "y": 1}, {"p": {"x"}})
        # eligible: known partitions, nonempty duplicate-free known options
        with self.assertRaises(ValueError):
            PartitionRelay([x], {"x": 1}, {"p": {"z"}})
        with self.assertRaises(ValueError):
            PartitionRelay([x], {"x": 1}, {"p": set()})
        with self.assertRaises(ValueError):
            PartitionRelay([x], {"x": 1}, {"p": ["x", "x"]})
        with self.assertRaises(ValueError):
            PartitionRelay([x], {"x": 1}, {"bad name": {"x"}})
        with self.assertRaises(ValueError):
            PartitionRelay([x], {"x": 1}, {})
        with self.assertRaises(ValueError):
            PartitionRelay([x], {"x": 32}, {f"p{i}": {"x"} for i in range(33)})
        # construction itself can find no complete assignment
        with self.assertRaises(NoPlacement):
            PartitionRelay([x], {"x": 1}, {"p1": {"x"}, "p2": {"x"}})

        relay = PartitionRelay([x, y], {"x": 1, "y": 1},
                               {"p1": {"x", "y"}, "p2": {"y"}})
        with self.assertRaises(ValueError):
            relay.emit("unknown", {})
        with self.assertRaises(ValueError):
            relay.emit("p1", "not-a-dict")
        with self.assertRaises(ValueError):
            relay.plan({"p1": {"x"}})                            # missing p2
        with self.assertRaises(ValueError):
            relay.plan({"p1": {"x"}, "p2": {"y"}, "p3": {"x"}})  # unknown p3
        with self.assertRaises(ValueError):
            relay.begin_rebalance({"p1": {"x"}, "p2": ["y", "y"]})
        self.assertTrue(issubclass(NoPlacement, ValueError))
        self.assertTrue(issubclass(RebalanceInProgress, RuntimeError))
