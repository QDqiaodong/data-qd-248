"""Project a structured event independently for each append-only destination."""

import bisect
import fcntl
import hashlib
import json
import math
import os
import re
import shutil
import sqlite3
import tempfile
import threading
from array import array
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

_MISSING = object()
_STATE_VERSION = 1
_MAX_EVENT_BYTES = 64 * 1024
_MAX_EVENT_DEPTH = 100
_EVENT_ID_RE = re.compile(r"^[\x21-\x7e]{1,128}\Z")
_RECORD_KEYS = ("event_id", "payload")


@dataclass(frozen=True)
class Field:
    source: tuple
    output: str
    required: bool = False


@dataclass(frozen=True)
class Delivery:
    destination: str
    status: str
    field: str = ""


class Destination:
    def __init__(self, name, path, fields):
        self.name = name
        self.path = Path(path).resolve()
        self.fields = tuple(fields)
        if not name or not self.fields or len({f.output for f in self.fields}) != len(self.fields):
            raise ValueError("destination requires distinct output names")
        if any(not f.output or not f.source or not all(isinstance(p, str) and p for p in f.source)
               for f in self.fields):
            raise ValueError("each field requires a name and a nonempty key path")

    def deliver(self, event):
        projected, failure = project_event(self, event)
        if failure is not None:
            return failure
        line = (json.dumps(projected, allow_nan=False, separators=(",", ":")) + "\n").encode("ascii")
        try:
            with self.path.open("ab") as sink:
                sink.write(line)
        except OSError:
            return Delivery(self.name, "sink_error")
        return Delivery(self.name, "written")


def project_event(destination, event):
    """Apply a destination's field rules to an event.

    Returns ``(projected, None)`` on success or ``(None, Delivery)`` with the
    same failure statuses ``Destination.deliver`` reports.  Only JSON scalars
    pass the allowlist; unselected fields never reach the projection.
    """
    projected = {}
    for field in destination.fields:
        value = event
        for part in field.source:
            value = value.get(part, _MISSING) if isinstance(value, dict) else _MISSING
        if value is _MISSING:
            if field.required:
                return None, Delivery(destination.name, "missing_field", field.output)
            continue
        if not (value is None or type(value) in (str, int, bool, float)) or (
            type(value) is float and not math.isfinite(value)
        ) or (type(value) is int and not -2**63 <= value < 2**63):
            return None, Delivery(destination.name, "invalid_value", field.output)
        projected[field.output] = value
    if not projected:
        return None, Delivery(destination.name, "empty_projection")
    return projected, None


class Relay:
    def __init__(self, destinations):
        self.destinations = tuple(destinations)
        if (len({d.name for d in self.destinations}) != len(self.destinations)
                or len({d.path for d in self.destinations}) != len(self.destinations)):
            raise ValueError("each destination needs an independent name and file")

    def emit(self, event):
        if not isinstance(event, dict):
            raise TypeError("event must be a dictionary")
        return tuple(destination.deliver(event) for destination in self.destinations)


# ---------------------------------------------------------------------------
# Partition relay: producers hand each event to the single destination
# currently responsible for its partition; operations can rehearse and run
# capacity-checked handoffs when local capture files take partitions over
# from one another.
# ---------------------------------------------------------------------------

_NAME_RE = re.compile(r"^[\x21-\x7e]{1,64}\Z")


class NoPlacement(ValueError):
    """No complete assignment of partitions to destinations exists."""


class RebalanceInProgress(RuntimeError):
    """A rebalance was accepted and still has partitions in handoff."""


def _normalize_capacities(capacities, names):
    if not isinstance(capacities, Mapping):
        raise ValueError("capacities must map each destination name to a limit")
    keys = list(capacities.keys())
    if any(not isinstance(key, str) for key in keys) or set(keys) != set(names):
        raise ValueError("capacities must cover exactly the destination names")
    normalized = {}
    for name in names:
        value = capacities[name]
        if not isinstance(value, int) or isinstance(value, bool) \
                or not 1 <= value <= 32:
            raise ValueError("each capacity must be an integer from 1 to 32")
        normalized[name] = value
    return normalized


def _normalize_eligible(eligible, partitions, destination_names):
    """Validate and snapshot an eligibility mapping.

    ``partitions`` is the expected partition set, or ``None`` while the
    constructor lets the mapping itself define the 1-32 partitions.
    """
    if not isinstance(eligible, Mapping):
        raise ValueError("eligible must map each partition to candidate destinations")
    keys = list(eligible.keys())
    if any(not isinstance(key, str) or not _NAME_RE.match(key) for key in keys):
        raise ValueError(
            "partition names must be 1-64 non-space visible ASCII characters")
    if partitions is None:
        if not 1 <= len(keys) <= 32:
            raise ValueError("there must be 1-32 partitions")
    elif set(keys) != partitions:
        raise ValueError("eligible must cover exactly the relay's partitions")
    normalized = {}
    for key in keys:
        options = eligible[key]
        if isinstance(options, (str, bytes)):
            raise ValueError("candidate destinations must be a collection of names")
        try:
            options = list(options)
        except TypeError:
            raise ValueError(
                "candidate destinations must be a collection of names") from None
        if not options:
            raise ValueError("each partition needs at least one candidate destination")
        if any(not isinstance(option, str) or option not in destination_names
               for option in options):
            raise ValueError("candidate destinations must be known destination names")
        if len(set(options)) != len(options):
            raise ValueError("candidate destinations must not contain duplicates")
        normalized[key] = frozenset(options)
    return normalized


def _assign_partitions(partitions, destinations, capacities, eligible, current):
    """Compute a complete assignment, or return ``None`` if there is none.

    ``partitions`` and ``destinations`` are sorted name lists and ``current``
    is the assignment to stay close to (``None`` for the initial assignment,
    which is chosen by the tie-break rule alone).  Among the complete
    assignments inside eligibility and capacity, the one migrating the fewest
    partitions versus ``current`` wins; ties pick the lexicographically
    smallest destination-name sequence with partitions in ascending name
    order.  Solved as min-cost flow: migration counts are the primary cost
    and the tie-break sequence is encoded as a base-``len(destinations)``
    number, so the optimal assignment is unique.
    """
    count = len(partitions)
    unit_base = len(destinations)
    migration_weight = unit_base ** count      # exceeds any tie-break sum
    rank = {name: index for index, name in enumerate(destinations)}
    source = 0
    sink = 1 + count + len(destinations)
    graph = [[] for _ in range(sink + 1)]

    def add_edge(node, target, cap, cost):
        graph[node].append([target, cap, cost, len(graph[target])])
        graph[target].append([node, 0, -cost, len(graph[node]) - 1])

    used = {}
    for index, partition in enumerate(partitions):
        add_edge(source, 1 + index, 1, 0)
        tie_break_unit = unit_base ** (count - 1 - index)
        for name in sorted(eligible[partition]):
            migration = 0 if current is not None and current[partition] == name else 1
            add_edge(1 + index, 1 + count + rank[name], 1,
                     migration * migration_weight + rank[name] * tie_break_unit)
            used[(partition, name)] = (1 + index, len(graph[1 + index]) - 1)
    for name in destinations:
        add_edge(1 + count + rank[name], sink, capacities[name], 0)

    flow = 0
    while flow < count:
        dist = [None] * len(graph)
        dist[source] = 0
        previous = [None] * len(graph)
        for _ in range(len(graph)):
            relaxed = False
            for node in range(len(graph)):
                if dist[node] is None:
                    continue
                for edge_index, edge in enumerate(graph[node]):
                    if edge[1] > 0 and (dist[edge[0]] is None
                                        or dist[edge[0]] > dist[node] + edge[2]):
                        dist[edge[0]] = dist[node] + edge[2]
                        previous[edge[0]] = (node, edge_index)
                        relaxed = True
            if not relaxed:
                break
        if dist[sink] is None:
            return None
        node = sink
        while node != source:
            parent, edge_index = previous[node]
            edge = graph[parent][edge_index]
            edge[1] -= 1
            graph[node][edge[3]][1] += 1
            node = parent
        flow += 1

    assignment = {}
    for partition in partitions:
        for name in sorted(eligible[partition]):
            node, edge_index = used[(partition, name)]
            if graph[node][edge_index][1] == 0:
                assignment[partition] = name
                break
    return assignment


def _find_cycle(edges):
    """Return the partitions of one directed destination cycle, or ``None``.

    ``edges`` are ``(partition, source, target)`` triples.  A cycle moves one
    partition out of and one into each of its destinations, so firing it
    never changes any destination's occupancy; this is what allows mutual
    swaps at full capacity.
    """
    adjacency = {}
    for partition, source, target in edges:
        adjacency.setdefault(source, []).append((target, partition))
    color = {}
    path = []

    def visit(node, entering):
        path.append((node, entering))
        color[node] = 1
        for target, partition in adjacency.get(node, ()):
            state = color.get(target, 0)
            if state == 0:
                found = visit(target, partition)
                if found is not None:
                    return found
            elif state == 1:
                cycle = [partition]
                for earlier, via in reversed(path):
                    if earlier == target:
                        break
                    cycle.append(via)
                return cycle
        path.pop()
        color[node] = 2
        return None

    for start in list(adjacency):
        if color.get(start, 0) == 0:
            found = visit(start, None)
            if found is not None:
                return found
    return None


class PartitionRelay:
    """Deliver each partition's events to the one destination responsible.

    ``destinations`` is 1-8 :class:`Destination` objects with independent
    names and files, exclusively written through this instance.
    ``capacities`` maps each destination name to the number of partitions it
    may be responsible for (1-32); ``eligible`` maps each of the 1-32
    partition names to a nonempty, duplicate-free set of candidate
    destination names.  Partition and destination names are 1-64 non-space
    visible ASCII characters.  The partition set, the destinations and the
    capacities are fixed for the instance's lifetime; operations may update
    each partition's candidates.  Constructor and update arguments are
    snapshotted at call time.

    The constructor computes the initial complete assignment (by the
    tie-break rule alone); it raises :class:`NoPlacement` when no complete
    assignment exists and ``ValueError`` for invalid arguments.  Multiple
    producer threads may call :meth:`emit` concurrently with one operations
    thread using the other methods; there is no cross-process recovery.
    """

    def __init__(self, destinations, capacities, eligible):
        if isinstance(destinations, (str, bytes)):
            raise ValueError("destinations must be a collection of Destination objects")
        try:
            destinations = tuple(destinations)
        except TypeError:
            raise ValueError(
                "destinations must be a collection of Destination objects") from None
        if not 1 <= len(destinations) <= 8:
            raise ValueError("there must be 1-8 destinations")
        if any(not isinstance(destination, Destination) for destination in destinations):
            raise ValueError("every destination must be a Destination")
        names = [destination.name for destination in destinations]
        if any(not isinstance(name, str) or not _NAME_RE.match(name) for name in names):
            raise ValueError(
                "destination names must be 1-64 non-space visible ASCII characters")
        if len(set(names)) != len(names) \
                or len({d.path for d in destinations}) != len(destinations):
            raise ValueError("each destination needs an independent name and file")
        capacities = _normalize_capacities(capacities, names)
        eligible = _normalize_eligible(eligible, None, set(names))
        assignment = _assign_partitions(
            sorted(eligible), sorted(names), capacities, eligible, None)
        if assignment is None:
            raise NoPlacement("no complete assignment of partitions to destinations")
        self._destinations = {d.name: d for d in destinations}
        self._capacities = capacities
        self._partitions = frozenset(eligible)
        self._current = assignment
        self._pending = {}               # partition -> target during handoff
        self._inflight = {partition: None for partition in assignment}
        self._busy_destinations = set()
        self._lock = threading.Lock()

    def emit(self, partition, event):
        """Deliver ``event`` once to the destination currently responsible.

        Returns that attempt's :class:`Delivery`; a write failure is reported
        as-is and never rerouted to another destination.  At most one write
        is in flight per partition and per destination file: while its write
        is in flight, further emits for the same partition return
        ``partition_busy`` and emits for another partition of the same
        destination return ``sink_busy``.  While the partition waits to hand
        off to a new destination, emits return ``handoff_busy`` naming the
        old destination, taking precedence over the busy statuses.  Rejected
        events are not stored; the producer decides whether to retry.
        Unknown partitions and non-dict events raise ``ValueError``.
        """
        if not isinstance(partition, str) or partition not in self._partitions:
            raise ValueError(f"unknown partition {partition!r}")
        if not isinstance(event, dict):
            raise ValueError("event must be a dictionary")
        with self._lock:
            if partition in self._pending:
                return Delivery(self._current[partition], "handoff_busy")
            if self._inflight[partition] is not None:
                return Delivery(self._current[partition], "partition_busy")
            name = self._current[partition]
            if name in self._busy_destinations:
                return Delivery(name, "sink_busy")
            self._inflight[partition] = name
            self._busy_destinations.add(name)
            destination = self._destinations[name]
        # The write itself runs outside the lock so one stuck deliver never
        # holds back operations or writes to other idle destinations.
        try:
            return destination.deliver(event)
        finally:
            with self._lock:
                self._inflight[partition] = None
                self._busy_destinations.discard(name)

    def plan(self, eligible):
        """Rehearse the complete assignment for updated eligibility.

        Returns a fresh mapping partition -> destination name: within
        eligibility and capacity, the complete assignment migrating the
        fewest partitions versus the current one; ties pick the
        lexicographically smallest destination-name sequence with partitions
        in ascending name order.  Pure rehearsal: nothing is written, no
        capacity is reserved and routing is unchanged, so mutating the
        returned mapping cannot affect the relay.  Raises
        :class:`NoPlacement` if no complete assignment exists, ``ValueError``
        for invalid arguments and :class:`RebalanceInProgress` while a
        rebalance is unfinished.
        """
        with self._lock:
            if self._pending:
                raise RebalanceInProgress("a rebalance is still in progress")
            return dict(self._complete_assignment(eligible))

    def begin_rebalance(self, eligible):
        """Accept the assignment ``plan`` would compute and start handoff.

        Returns the accepted mapping immediately.  Partitions whose
        destination changes reject new writes with ``handoff_busy`` until
        they arrive; writes already accepted keep the destination they
        grabbed, and whether they succeed or return ``sink_error`` they are
        finished — the switch never replays them.  A partition cannot be
        handed over while its old write is still open.  A failed call
        (invalid arguments or :class:`NoPlacement`) starts nothing.
        """
        with self._lock:
            if self._pending:
                raise RebalanceInProgress("a rebalance is still in progress")
            target = self._complete_assignment(eligible)
            self._pending = {partition: name for partition, name in target.items()
                             if name != self._current[partition]}
            return dict(target)

    def advance_rebalance(self):
        """Move partitions whose old writes finished; never waits for I/O.

        Returns ``True`` once every partition has arrived (or when no
        rebalance is in progress), ``False`` while handoffs are pending.
        Waiting partitions keep occupying a slot of their old destination
        and moves never push a destination over its configured capacity;
        partitions that only wait on each other move together, so
        full-capacity mutual swaps complete in a single advance once all
        pending old writes have ended.
        """
        with self._lock:
            while self._pending:
                if self._fire_one_cycle():
                    continue
                if self._fire_one_single():
                    continue
                break
            return not self._pending

    # -------------------------------------------------------------- internals
    def _complete_assignment(self, eligible):
        eligible = _normalize_eligible(eligible, self._partitions, self._destinations)
        target = _assign_partitions(sorted(self._partitions), sorted(self._destinations),
                                    self._capacities, eligible, self._current)
        if target is None:
            raise NoPlacement("no complete assignment of partitions to destinations")
        return target

    def _fire_one_cycle(self):
        cycle = _find_cycle([
            (partition, self._current[partition], target)
            for partition, target in self._pending.items()
            if self._inflight[partition] is None])
        if cycle is None:
            return False
        for partition in cycle:
            self._current[partition] = self._pending.pop(partition)
        return True

    def _fire_one_single(self):
        occupancy = {name: 0 for name in self._destinations}
        for name in self._current.values():
            occupancy[name] += 1
        for partition in sorted(self._pending):
            if self._inflight[partition] is not None:
                continue
            target = self._pending[partition]
            if occupancy[target] < self._capacities[target]:
                occupancy[target] += 1
                occupancy[self._current[partition]] -= 1
                self._current[partition] = target
                del self._pending[partition]
                return True
        return False


# ---------------------------------------------------------------------------
# Retained destination: a local archival buffer whose records are freed only
# after every configured archiver has acknowledged them, plus frozen
# point-in-time preview pages for interactive troubleshooting.
# ---------------------------------------------------------------------------

_MAX_RETENTION_BYTES = 256 * 1024 * 1024
_MAX_RETAINED_RECORDS = 8192
_MAX_OPEN_PREVIEWS = 2
# Log segments rotate at this size; the one segment straddling the eviction
# watermark is the only file that can hold dead prefix bytes, so on-disk waste
# stays inside the 8 MiB management allowance.
_SEGMENT_TARGET_BYTES = 4 * 1024 * 1024
_READER_NAME_RE = re.compile(r"^[\x21-\x7e]{1,128}\Z")


class HistoryGap(ValueError):
    """A preview asked for a start that has already left the retained log."""

    def __init__(self, first_available):
        super().__init__(f"retained history begins at sequence {first_available}")
        self.first_available = first_available


class PreviewLimit(ValueError):
    """A preview cannot open: too many open pages or not enough byte budget."""


class _Segment:
    __slots__ = ("path", "first_seq", "last_seq", "size", "handle")

    def __init__(self, path, first_seq):
        self.path = path
        self.first_seq = first_seq
        self.last_seq = first_seq - 1
        self.size = 0
        self.handle = None


class _RetainedPreview:
    """Iterable over a frozen preview page staged in its own private file."""

    def __init__(self, destination, staging_path, budget, entries):
        self._destination = destination
        self._path = staging_path
        self.budget = budget
        # ``(seq, line_length)`` pairs, copied at open() time so later writes,
        # evictions and acknowledgements can never alter the page.
        self._entries = entries
        self._index = 0
        self._closed = False
        self._handle = None

    def __iter__(self):
        # Re-iteration replays the same frozen page while it stays open.
        self._index = 0
        if self._handle is not None:
            try:
                self._handle.close()
            except OSError:
                pass
            self._handle = None
        return self

    def __next__(self):
        if self._closed or self._index >= len(self._entries):
            raise StopIteration
        if self._handle is None:
            self._handle = open(self._path, "rb", buffering=8192)
        seq, length = self._entries[self._index]
        line = self._handle.read(length)
        if len(line) != length:  # staging is instance-private: damage is fatal
            self.close()
            raise EOFError("retained preview staging is truncated")
        self._index += 1
        # Freshly parsed per read: callers may freely mutate the returned dict.
        return seq, json.loads(line.decode("ascii"))

    def close(self):
        """Release the preview byte budget; safe to call more than once."""
        if self._closed:
            return
        self._closed = True
        if self._handle is not None:
            try:
                self._handle.close()
            finally:
                self._handle = None
        self._destination._release_preview(self)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class RetainedDestination(Destination):
    """A local archival buffer destination with per-reader acknowledgement.

    Projected events are stored in the exclusive directory ``path`` as one
    compact ASCII JSON line plus LF each, in size-rotated ``log`` segments.
    A record leaves the archivable log only once every reader configured in
    ``readers`` has acknowledged it; eviction immediately returns its bytes to
    the write budget.  ``open_preview`` copies its frozen page into a private
    ``staging`` file, so open previews remain fully readable even after the
    underlying records have been evicted and their space reused.

    All state is in-memory and instance-local: sequence numbers, archive
    progress and previews are meaningful only for this instance.
    """

    def __init__(self, name, path, fields, *, readers, max_bytes, preview_bytes):
        super().__init__(name, path, fields)
        reader_names = tuple(readers) if not isinstance(readers, str) else None
        if reader_names is None or not 1 <= len(reader_names) <= 8 \
                or any(not isinstance(r, str) or not _READER_NAME_RE.match(r)
                       for r in reader_names) \
                or len(set(reader_names)) != len(reader_names):
            raise ValueError(
                "readers must be 1-8 distinct names of 1-128 non-space "
                "visible ASCII characters")
        if not isinstance(max_bytes, int) or isinstance(max_bytes, bool) \
                or not 1 <= max_bytes <= _MAX_RETENTION_BYTES:
            raise ValueError("max_bytes must be an integer from 1 byte to 256 MiB")
        if not isinstance(preview_bytes, int) or isinstance(preview_bytes, bool) \
                or not 0 <= preview_bytes <= _MAX_RETENTION_BYTES:
            raise ValueError("preview_bytes must be an integer from 0 to 256 MiB")
        self.readers = reader_names
        self.max_bytes = max_bytes
        self.preview_bytes = preview_bytes

        # Every instance starts from an exclusive empty directory.
        try:
            self.path.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise ValueError(
                f"cannot create retained destination directory: {exc}") from exc
        if not self.path.is_dir() or any(self.path.iterdir()):
            raise ValueError(
                "retained destination path must be an empty directory")
        self._log_dir = self.path / "log"
        self._staging_dir = self.path / "staging"
        self._log_dir.mkdir()
        self._staging_dir.mkdir()

        self._next_seq = 1              # next record sequence to allocate
        self._watermark = 0             # last sequence evicted from the log
        self._retained_bytes = 0
        self._index = {}                # seq -> (_Segment, offset, line_length)
        self._segments = []             # ordered _Segment objects
        self._reader_ack = {reader: 0 for reader in reader_names}
        self._reader_pulled = {reader: 0 for reader in reader_names}
        self._previews = []
        self._preview_reserved = 0
        self._staging_counter = 0

    # ------------------------------------------------------------- log writes
    def deliver(self, event):
        projected, failure = project_event(self, event)
        if failure is not None:
            return failure
        line = (json.dumps(projected, allow_nan=False, separators=(",", ":"))
                + "\n").encode("ascii")
        if len(line) > _MAX_EVENT_BYTES:
            return Delivery(self.name, "record_too_large")
        # Capacity is measured on the projected line including the LF.
        if len(line) > self.max_bytes - self._retained_bytes \
                or len(self._index) >= _MAX_RETAINED_RECORDS:
            return Delivery(self.name, "retention_full")
        seq = self._next_seq
        segment = self._segments[-1] if self._segments else None
        if segment is None or segment.size >= _SEGMENT_TARGET_BYTES:
            try:
                segment = self._open_segment()
            except OSError:
                return Delivery(self.name, "sink_error")
        offset = segment.size
        try:
            if segment.handle is None:
                segment.handle = open(segment.path, "ab", buffering=0)
            written = segment.handle.write(line)
            if written != len(line):
                raise OSError("short write to retained log segment")
            segment.handle.flush()
        except OSError:
            # The record never got a sequence number: trim any partial tail so
            # it can never become visible to a reader, then report sink_error.
            self._truncate_segment(segment, offset)
            if segment.handle is not None:
                try:
                    segment.handle.close()
                except OSError:
                    pass
                segment.handle = None
            return Delivery(self.name, "sink_error")
        segment.size += len(line)
        segment.last_seq = seq
        self._next_seq += 1
        self._index[seq] = (segment, offset, len(line))
        self._retained_bytes += len(line)
        return Delivery(self.name, "written")

    def _open_segment(self):
        segment = _Segment(
            self._log_dir / f"seg-{self._next_seq:010d}.log", self._next_seq)
        segment.handle = open(segment.path, "xb", buffering=0)
        self._segments.append(segment)
        return segment

    def _truncate_segment(self, segment, valid_size):
        try:
            if segment.handle is not None:
                segment.handle.flush()
            with open(segment.path, "r+b", buffering=0) as repair:
                repair.truncate(valid_size)
        except OSError:
            pass
        segment.size = valid_size

    # ------------------------------------------------------------ archivers
    def read_archive(self, reader, limit):
        """Return up to ``limit`` ``(seq, payload)`` rows after this reader's
        last acknowledged position, in sequence order."""
        if not isinstance(reader, str) or reader not in self._reader_ack:
            raise ValueError("unknown archive reader")
        if not isinstance(limit, int) or isinstance(limit, bool) \
                or not 1 <= limit <= 64:
            raise ValueError("limit must be an integer between 1 and 64")
        start = max(self._reader_ack[reader] + 1, self._watermark + 1)
        results = []
        for segment, group in self._ordered_entries(start, limit):
            with open(segment.path, "rb", buffering=8192) as source:
                source.seek(self._index[group[0]][1])
                for seq in group:
                    _, _, length = self._index[seq]
                    line = source.read(length)
                    if len(line) != length:
                        raise EOFError("retained log segment is truncated")
                    results.append((seq, json.loads(line.decode("ascii"))))
        # Only sequences actually handed back by a pull may be acknowledged.
        if results:
            self._reader_pulled[reader] = max(
                self._reader_pulled[reader], results[-1][0])
        return results

    def ack(self, reader, seq):
        """Acknowledge the continuous prefix through ``seq`` for ``reader``."""
        if not isinstance(reader, str) or reader not in self._reader_ack:
            raise ValueError("unknown archive reader")
        if not isinstance(seq, int) or isinstance(seq, bool):
            raise ValueError("ack sequence must be an integer")
        if seq > self._next_seq - 1:
            raise ValueError("ack sequence has never been received")
        current = self._reader_ack[reader]
        if seq == current:
            return  # re-acknowledging the current position is a no-op
        if seq < current:
            raise ValueError("ack sequence cannot move backwards")
        if seq > self._reader_pulled[reader]:
            raise ValueError(
                "can only acknowledge sequences this reader has pulled")
        self._reader_ack[reader] = seq
        self._evict_acked()

    def _evict_acked(self):
        common = min(self._reader_ack.values())
        if common <= self._watermark:
            return
        for seq in range(self._watermark + 1, common + 1):
            _, _, length = self._index.pop(seq)
            self._retained_bytes -= length
        self._watermark = common
        # Segments hold contiguous ranges.  Segments fully below the common
        # acknowledgement point are dead in their entirety and are removed at
        # once; the one straddling the watermark keeps only its live suffix.
        while self._segments and self._segments[0].last_seq <= common:
            self._drop_segment_file(self._segments.pop(0))
        if self._segments and self._segments[0].first_seq <= common:
            first_live = common + 1
            live_segment, offset, _ = self._index[first_live]
            if live_segment is self._segments[0] and offset > 0:
                self._compact_segment(self._segments[0], offset)

    def _drop_segment_file(self, segment):
        if segment.handle is not None:
            try:
                segment.handle.close()
            except OSError:
                pass
            segment.handle = None
        try:
            segment.path.unlink()
        except OSError:
            pass

    def _compact_segment(self, segment, live_offset):
        """Shift the live suffix of a segment to the file start so dead prefix
        bytes are returned immediately; index offsets are rewritten."""
        if segment.handle is not None:
            try:
                segment.handle.close()
            except OSError:
                pass
            segment.handle = None
        temporary = segment.path.with_name(segment.path.name + ".compact")
        try:
            with open(segment.path, "rb", buffering=0) as source, \
                    open(temporary, "xb", buffering=0) as target:
                source.seek(live_offset)
                moved = 0
                while True:
                    chunk = source.read(1024 * 1024)
                    if not chunk:
                        break
                    target.write(chunk)
                    moved += len(chunk)
                target.flush()
                os.replace(temporary, segment.path)
        except OSError:
            # Compaction is an optimization: a failure leaves the segment
            # readable, and the dead prefix stays within the management budget.
            try:
                temporary.unlink()
            except OSError:
                pass
            return
        delta = live_offset
        segment.size -= delta
        for seq in range(segment.first_seq, segment.last_seq + 1):
            entry = self._index.get(seq)
            if entry is not None and entry[0] is segment:
                self._index[seq] = (segment, entry[1] - delta, entry[2])
        segment.first_seq = self._watermark + 1

    # -------------------------------------------------------------- previews
    def open_preview(self, after, *, max_bytes):
        """Open an immutable page of the longest prefix after ``after`` whose
        encoded size fits ``max_bytes``."""
        if not isinstance(after, int) or isinstance(after, bool) or after < 0:
            raise ValueError("after must be a non-negative integer")
        if after > self._next_seq - 1:
            raise ValueError("after cannot exceed the last received sequence")
        if not isinstance(max_bytes, int) or isinstance(max_bytes, bool) \
                or max_bytes <= 0:
            raise ValueError("preview max_bytes must be a positive integer")
        start = after + 1
        if start <= self._watermark:
            raise HistoryGap(self._watermark + 1)
        if len(self._previews) >= _MAX_OPEN_PREVIEWS:
            raise PreviewLimit("at most two previews may be open at once")
        if self._preview_reserved + max_bytes > self.preview_bytes:
            raise PreviewLimit("not enough preview byte budget")
        # Reserve before touching the disk; every failure path gives it back.
        self._preview_reserved += max_bytes
        self._staging_counter += 1
        staging_path = self._staging_dir / \
            f"preview-{self._staging_counter:08d}.part"
        entries = []
        total = 0
        handle = None
        full = False
        try:
            for segment, group in self._ordered_entries(
                    start, _MAX_RETAINED_RECORDS):
                with open(segment.path, "rb", buffering=8192) as source:
                    source.seek(self._index[group[0]][1])
                    for seq in group:
                        _, _, length = self._index[seq]
                        if total == 0:
                            if length > max_bytes:
                                raise PreviewLimit(
                                    "the first visible record does not fit "
                                    "the preview page")
                        elif total + length > max_bytes:
                            full = True
                            break
                        line = source.read(length)
                        if len(line) != length:
                            raise EOFError("retained log segment is truncated")
                        if handle is None:
                            handle = open(staging_path, "xb", buffering=0)
                        handle.write(line)
                        entries.append((seq, length))
                        total += length
                if full:
                    break
            if handle is not None:
                handle.flush()
                handle.close()
                handle = None
        except BaseException:
            if handle is not None:
                try:
                    handle.close()
                except OSError:
                    pass
            try:
                staging_path.unlink()
            except OSError:
                pass
            self._preview_reserved -= max_bytes
            raise
        preview = _RetainedPreview(self, staging_path, max_bytes, entries)
        self._previews.append(preview)
        return preview

    def _release_preview(self, preview):
        try:
            self._previews.remove(preview)
        except ValueError:
            return
        self._preview_reserved -= preview.budget
        try:
            if preview._path.exists():
                preview._path.unlink()
        except OSError:
            pass

    # ---------------------------------------------------------------- helpers
    def _ordered_entries(self, start, limit):
        """Yield ``(segment, [seq, ...])`` contiguous groups for at most
        ``limit`` retained sequences beginning at ``start``."""
        group = []
        current = None
        count = 0
        for seq in range(start, self._next_seq):
            if count >= limit:
                break
            segment = self._index[seq][0]
            if current is not None and segment is not current:
                yield current, group
                group = []
            current = segment
            group.append(seq)
            count += 1
        if group:
            yield current, group

    @property
    def first_available(self):
        """Sequence at which a new preview may currently start."""
        return self._watermark + 1

    def disk_bytes(self):
        """Sum of regular file lengths inside the exclusive directory."""
        total = 0
        for root, _dirs, files in os.walk(self.path):
            for name in files:
                try:
                    total += (Path(root) / name).stat().st_size
                except OSError:
                    pass
        return total

    def close(self):
        """Close all open file handles; the instance is unusable afterwards."""
        for segment in self._segments:
            if segment.handle is not None:
                try:
                    segment.handle.close()
                except OSError:
                    pass
                segment.handle = None
        for preview in list(self._previews):
            preview.close()


class DurableRelayError(Exception):
    """Base class for failures that are not retryable sink I/O errors."""


class EventConflict(DurableRelayError):
    """An event id was already registered with a different canonical event."""


class BackpressureError(DurableRelayError):
    """The pending-obligation budget (``max_pending``) is exhausted."""


class StateStoreError(DurableRelayError):
    """The state store or a destination file cannot be interpreted safely."""


def _validate_event_id(event_id):
    if not isinstance(event_id, str) or not _EVENT_ID_RE.match(event_id):
        raise ValueError("event_id must be 1-128 printable ASCII characters")


def _check_finite_json(value, depth=0):
    """Reject non-finite floats, non-string keys and excessively deep values."""
    if depth > _MAX_EVENT_DEPTH:
        raise ValueError("event nesting exceeds the supported depth")
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("event must be a finite JSON value")
    elif isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError("event must be a JSON object with string keys")
            _check_finite_json(item, depth + 1)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _check_finite_json(item, depth + 1)


def _encode_event(event):
    """Canonicalize and size-check an event without mutating it."""
    try:
        _check_finite_json(event)
    except RecursionError as exc:
        raise ValueError("event is too deeply nested or circular") from exc
    try:
        encoded = json.dumps(event, allow_nan=False, separators=(",", ":"),
                             sort_keys=True, ensure_ascii=True).encode("ascii")
    except (TypeError, ValueError, OverflowError, RecursionError) as exc:
        raise ValueError("event must be a finite JSON value") from exc
    if len(encoded) > _MAX_EVENT_BYTES:
        raise ValueError("canonical event exceeds 64 KiB")
    return encoded.decode("ascii")


def _atomic_write_json(path, document):
    """Replace ``path`` atomically so a crash never leaves a torn state file."""
    directory = path.parent
    fd, tmp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=str(directory))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="ascii", newline="\n") as handle:
            json.dump(document, handle, allow_nan=False, separators=(",", ":"),
                      sort_keys=True, ensure_ascii=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        try:
            tmp_path.unlink()
        except OSError:
            pass
        raise
    # The rename is atomic and the file contents are already fsynced; a failed
    # directory fsync only weakens rename durability across power loss, so it
    # must not make callers believe the replace itself failed.
    try:
        descriptor = os.open(str(directory), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    except OSError:
        pass
    finally:
        os.close(descriptor)


class DurableRelay:
    """Per-destination, cross-process restartable delivery over local JSONL files.

    Each ``submit`` records one pending obligation per destination before any
    destination file is touched; ``drain`` advances one destination in submit
    order.  Obligations, event identities and delivery progress live in the
    JSON state store at ``state_path``; destination files keep append-only
    JSONL records of the form ``{"event_id": ..., "payload": {...}}``.

    A single state store and each destination file must be written by only one
    ``DurableRelay`` instance at a time (an exclusive lock next to the state
    store enforces this for cooperating processes).
    """

    def __init__(self, state_path, destinations, *, max_pending=256):
        destinations = tuple(destinations)
        if not destinations:
            raise ValueError("at least one destination is required")
        if any(isinstance(destination, RetainedDestination)
               for destination in destinations):
            raise ValueError(
                "DurableRelay writes destination files directly and cannot "
                "manage a RetainedDestination")
        if (len({d.name for d in destinations}) != len(destinations)
                or len({d.path for d in destinations}) != len(destinations)):
            raise ValueError("each destination needs an independent name and file")
        if not isinstance(max_pending, int) or isinstance(max_pending, bool) or max_pending <= 0:
            raise ValueError("max_pending must be a positive integer")
        self.state_path = Path(state_path)
        self.destinations = destinations
        self._by_name = {d.name: d for d in destinations}
        self.max_pending = max_pending
        self._lock_path = self.state_path.with_name(self.state_path.name + ".lock")
        self._lock_handle = None
        # Normalized state: events maps id -> canonical event text;
        # obligations maps destination -> list of [event_id, done] entries.
        self._events = {}
        self._obligations = {}
        self._state_dirs = {}
        self._lock()
        try:
            self._load_state()
            self._reconcile_destinations()
        except BaseException:
            self._unlock()
            raise

    # ------------------------------------------------------------------ setup
    def _lock(self):
        try:
            self.state_path.parent.mkdir(parents=True, exist_ok=True)
            handle = open(self._lock_path, "a+b")
        except OSError as exc:
            raise StateStoreError("cannot open the state store lock") from exc
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            handle.close()
            raise StateStoreError(
                "state store is already in use by another DurableRelay") from exc
        except OSError as exc:
            handle.close()
            raise StateStoreError("cannot lock the state store") from exc
        self._lock_handle = handle

    def _unlock(self):
        if self._lock_handle is None:
            return
        try:
            self._lock_handle.close()
        finally:
            self._lock_handle = None

    def close(self):
        """Release the state-store lock.  The instance is unusable afterwards."""
        self._unlock()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()

    def _load_state(self):
        if not self.state_path.exists():
            self._events = {}
            self._obligations = {d.name: [] for d in self.destinations}
            self._state_dirs = {d.name: str(d.path) for d in self.destinations}
            self._persist()
            return
        try:
            raw = self.state_path.read_text(encoding="ascii")
            document = json.loads(raw)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise StateStoreError("state store is unreadable or corrupt") from exc
        if not isinstance(document, dict) or document.get("version") != _STATE_VERSION:
            raise StateStoreError("state store is corrupt or has an unsupported version")
        events = document.get("events")
        obligations = document.get("obligations")
        state_dirs = document.get("destinations")
        if not isinstance(events, dict) or not isinstance(obligations, dict) \
                or not isinstance(state_dirs, dict):
            raise StateStoreError("state store is corrupt")
        names = {d.name for d in self.destinations}
        if set(obligations) != names or set(state_dirs) != names:
            raise StateStoreError("destination set does not match the state store")
        for destination in self.destinations:
            if state_dirs.get(destination.name) != str(destination.path):
                raise StateStoreError(
                    f"destination {destination.name!r} path does not match the state store")
        normalized_events = {}
        for event_id, canonical in events.items():
            if not isinstance(event_id, str) or not _EVENT_ID_RE.match(event_id) \
                    or not isinstance(canonical, str) or event_id in normalized_events:
                raise StateStoreError("state store is corrupt")
            normalized_events[event_id] = canonical
        normalized_obligations = {}
        for destination in self.destinations:
            entries = obligations.get(destination.name)
            if not isinstance(entries, list):
                raise StateStoreError("state store is corrupt")
            queue = []
            for entry in entries:
                if (not isinstance(entry, list) or len(entry) != 2
                        or not isinstance(entry[0], str) or entry[0] not in normalized_events
                        or not isinstance(entry[1], bool)):
                    raise StateStoreError("state store is corrupt")
                queue.append([entry[0], entry[1]])
            normalized_obligations[destination.name] = queue
        self._events = normalized_events
        self._obligations = normalized_obligations
        self._state_dirs = dict(state_dirs)

    def _persist(self):
        document = {
            "version": _STATE_VERSION,
            "destinations": dict(sorted(self._state_dirs.items())),
            "events": dict(sorted(self._events.items())),
            "obligations": {
                name: [[event_id, done] for event_id, done in queue]
                for name, queue in sorted(self._obligations.items())
            },
        }
        try:
            _atomic_write_json(self.state_path, document)
        except OSError as exc:
            raise StateStoreError("cannot persist the state store") from exc

    # ----------------------------------------------------------- reconciliation
    def _reconcile_destinations(self):
        for destination in self.destinations:
            self._reconcile_one(destination)

    def _reconcile_one(self, destination):
        """Resolve unwritten / torn / unconfirmed records before accepting work."""
        queue = self._obligations[destination.name]
        queue_ids = [event_id for event_id, _ in queue]
        path = destination.path
        if not path.exists():
            self._assert_done_records_present(destination, set())
            return
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise StateStoreError(f"cannot read destination {destination.name!r}") from exc
        if not data:
            self._assert_done_records_present(destination, set())
            return
        lines = data.split(b"\n")
        complete_lines = lines[:-1]
        tail = lines[-1]
        record_ids = []
        for line in complete_lines:
            parsed = self._parse_record(line)
            if parsed is None:
                raise StateStoreError(
                    f"destination {destination.name!r} contains an unrecognized record")
            record_ids.append(parsed[0])
        if tail:
            parsed_tail = self._parse_record(tail)
            if parsed_tail is not None and parsed_tail[0] in queue_ids:
                # A complete relay record whose newline was lost: finish the
                # line and treat the delivery as confirmed.
                self._append_bytes(path, b"\n")
                record_ids.append(parsed_tail[0])
            elif self._looks_like_own_tail(tail, queue_ids):
                # A torn append owned by this relay: remove the partial bytes.
                self._truncate_tail(path, len(data), len(tail))
            else:
                # Foreign or unattributable corruption: fail loudly, never
                # delete bytes that this relay cannot account for.
                raise StateStoreError(
                    f"destination {destination.name!r} ends with an incomplete "
                    "record this relay cannot account for")
        present = set()
        for event_id in record_ids:
            if event_id not in queue_ids:
                raise StateStoreError(
                    f"destination {destination.name!r} holds a record for an "
                    "event unknown to the state store")
            if event_id in present:
                raise StateStoreError(
                    f"destination {destination.name!r} holds a duplicate record "
                    f"for event {event_id!r}")
            present.add(event_id)
        self._assert_done_records_present(destination, present)
        for entry in queue:
            if entry[0] in present:
                entry[1] = True
        self._persist()

    def _assert_done_records_present(self, destination, present_ids):
        for event_id, done in self._obligations[destination.name]:
            if done and event_id not in present_ids:
                raise StateStoreError(
                    f"destination {destination.name!r} is missing the confirmed "
                    f"record for event {event_id!r}")

    @staticmethod
    def _parse_record(line):
        """Strictly parse one relay JSONL record; return (event_id, payload)."""
        try:
            record = json.loads(line.decode("ascii"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None
        if not isinstance(record, dict) or tuple(sorted(record)) != tuple(sorted(_RECORD_KEYS)):
            return None
        event_id, payload = record["event_id"], record["payload"]
        if not isinstance(event_id, str) or not _EVENT_ID_RE.match(event_id) \
                or not isinstance(payload, dict) or not payload:
            return None
        return event_id, payload

    @staticmethod
    def _looks_like_own_tail(tail, queue_ids):
        """Check whether a torn tail is a byte-prefix of one of our records.

        Relay records always begin with ``{"event_id":"<id>","payload":``; the
        compact header is deterministic regardless of the projection rules.
        """
        if not tail.startswith(b'{"event_id":"'):
            return False
        for event_id in queue_ids:
            header = (b'{"event_id":'
                      + json.dumps(event_id, ensure_ascii=True).encode("ascii")
                      + b',"payload":')
            shared = min(len(tail), len(header))
            if tail[:shared] == header[:shared]:
                return True
        return False

    @staticmethod
    def _truncate_tail(path, total_size, tail_size):
        try:
            with open(path, "r+b") as handle:
                handle.truncate(total_size - tail_size)
                handle.flush()
                os.fsync(handle.fileno())
        except OSError as exc:
            raise StateStoreError(f"cannot repair incomplete record in {path}") from exc

    @staticmethod
    def _append_bytes(path, data):
        try:
            with open(path, "ab") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
        except OSError as exc:
            raise StateStoreError(f"cannot repair destination file {path}") from exc

    # ------------------------------------------------------------------ submit
    def submit(self, event_id, event):
        if self._lock_handle is None:
            raise StateStoreError("relay has been closed")
        _validate_event_id(event_id)
        if not isinstance(event, dict):
            raise TypeError("event must be a dictionary")
        canonical = _encode_event(event)
        if event_id in self._events:
            if self._events[event_id] != canonical:
                # Never overwrite the original event, reset progress or write
                # any destination file on a conflicting identity.
                raise EventConflict(
                    f"event {event_id!r} was already submitted with different data")
            # Idempotent retry: no new obligations, no capacity use, no writes.
            return tuple(Delivery(name, "already_registered")
                         for name in self._obligations)
        pending = sum(1 for queue in self._obligations.values()
                      for _, done in queue if not done)
        needed = len(self.destinations)
        if self.max_pending - pending < needed:
            raise BackpressureError(
                f"need {needed} pending slots, "
                f"{max(self.max_pending - pending, 0)} available")
        # All validation passed: register identity plus one obligation per
        # destination and publish the state before touching any sink file.
        self._events[event_id] = canonical
        for name in self._obligations:
            self._obligations[name].append([event_id, False])
        try:
            self._persist()
        except BaseException:
            # Atomic replace leaves the previous on-disk state intact; undo the
            # in-memory attempt so no partial state is observable.
            self._events.pop(event_id, None)
            for queue in self._obligations.values():
                queue[:] = [entry for entry in queue if entry[0] != event_id]
            raise
        return tuple(Delivery(name, "pending") for name in self._obligations)

    # ------------------------------------------------------------------- drain
    def drain(self, destination_name, limit=None):
        if self._lock_handle is None:
            raise StateStoreError("relay has been closed")
        destination = self._by_name.get(destination_name)
        if destination is None:
            raise ValueError(f"unknown destination {destination_name!r}")
        if limit is not None and (not isinstance(limit, int) or isinstance(limit, bool)
                                  or limit < 0):
            raise ValueError("limit must be a non-negative integer or None")
        queue = self._obligations[destination.name]
        results = []
        processed = 0
        for index, (_, done) in enumerate(queue):
            if done:
                continue
            if limit is not None and processed >= limit:
                break
            processed += 1
            result = self._deliver_one(destination, index)
            results.append(result)
            if result.status != "written":
                # Ordering barrier: a stuck head entry blocks every later event.
                break
        return tuple(results)

    def _deliver_one(self, destination, index):
        event_id = self._obligations[destination.name][index][0]
        try:
            event = json.loads(self._events[event_id])
        except json.JSONDecodeError as exc:  # stored by this relay: state damage
            raise StateStoreError("state store holds an unreadable event") from exc
        # Projection always uses the Field rules currently in effect.
        projected, failure = project_event(destination, event)
        if failure is not None:
            # Policy blocks this event; nothing is appended, todo is retained.
            return failure
        line = (json.dumps({"event_id": event_id, "payload": projected},
                           allow_nan=False, separators=(",", ":"))
                + "\n").encode("ascii")
        try:
            with destination.path.open("ab") as sink:
                sink.write(line)
                sink.flush()
                os.fsync(sink.fileno())
        except OSError:
            # Retryable sink failure: the obligation stays pending.
            return Delivery(destination.name, "sink_error")
        # Record is durable.  Publish progress; a crash before this replace is
        # healed by reconciliation on the next open (no duplicate append).
        self._obligations[destination.name][index][1] = True
        try:
            self._persist()
        except StateStoreError:
            # The record itself is already durable; reopen reconciliation will
            # confirm the obligation from the destination file.
            pass
        return Delivery(destination.name, "written")

    # ----------------------------------------------------------------- helpers
    def pending(self, destination_name=None):
        """Return pending obligation counts (all destinations, or one by name)."""
        if destination_name is None:
            return {name: sum(1 for _, done in queue if not done)
                    for name, queue in self._obligations.items()}
        if destination_name not in self._obligations:
            raise ValueError(f"unknown destination {destination_name!r}")
        return sum(1 for _, done in self._obligations[destination_name] if not done)


# ---------------------------------------------------------------------------
# Window correlation: two-source watermark sealing, gap coverage and timeouts.
# ---------------------------------------------------------------------------

_INT32_MAX = 2**31 - 1
_SIDES = {"start": 0, "finish": 1}
_WINDOW_TYPES = ("start", "finish", "watermark", "gap")


class WindowInputError(ValueError):
    """An invalid window configuration or input record.

    ``reason`` is ``invalid_input``, ``behind_watermark`` or
    ``watermark_regression``.  No output is produced for the offending record
    and iteration stops; results already delivered are left untouched.
    """

    def __init__(self, reason, message):
        super().__init__(message)
        self.reason = reason


def _window_error(message, reason="invalid_input"):
    raise WindowInputError(reason, message)


def _normalize_windows(windows):
    try:
        declared = list(windows)
    except TypeError:
        _window_error("windows must be an iterable of (lo, hi) pairs")
    if not 1 <= len(declared) <= 64:
        _window_error("windows must contain 1-64 intervals")
    normalized = []
    previous_hi = None
    for item in declared:
        if not isinstance(item, (tuple, list)) or len(item) != 2:
            _window_error("each window must be a (lo, hi) pair")
        lo, hi = item
        if type(lo) is not int or type(hi) is not int:
            _window_error("window bounds must be integers")
        if not 0 <= lo < hi <= _INT32_MAX:
            _window_error("window bounds must be non-negative signed 32-bit integers")
        if previous_hi is not None and lo < previous_hi:
            _window_error("windows must be ordered and non-overlapping")
        normalized.append((lo, hi))
        previous_hi = hi
    return normalized


def _normalize_timeout(timeout):
    if type(timeout) is not int or timeout <= 0:
        _window_error("timeout must be a positive integer")
    return timeout


def _check_destinations(alert_destination, coverage_destination):
    for destination in (alert_destination, coverage_destination):
        if not isinstance(destination, Destination):
            _window_error("each output must be a Destination")
    if alert_destination.name == coverage_destination.name:
        _window_error("alert and coverage destinations need independent names")
    if alert_destination.path == coverage_destination.path:
        _window_error("alert and coverage destinations need independent files")


class _WindowCorrelation:
    """Disk-backed staging plus the correlation state for one call."""

    _BATCH = 500

    def __init__(self, windows, timeout, connection, alert_destination,
                 coverage_destination):
        self.windows = windows
        self.timeout = timeout
        self.conn = connection
        self.alert_destination = alert_destination
        self.coverage_destination = coverage_destination
        self._los = [lo for lo, _ in windows]
        self._watermarks = {"start": 0, "finish": 0}
        self._gap_flags = [[False, False] for _ in windows]  # start_gap, finish_gap
        self._sealed = [False] * len(windows)
        self._results = [None] * len(windows)
        self._facts = []

    # ---------------------------------------------------------------- input
    def handle(self, seq, item):
        if not isinstance(item, dict):
            _window_error("each input item must be a JSON object")
        try:
            _encode_event(item)
        except ValueError as exc:
            _window_error(f"input item is not a valid bounded JSON object: {exc}")
        kind = item.get("type")
        if kind not in _WINDOW_TYPES or not isinstance(kind, str):
            _window_error("unknown input item type")
        if kind in ("start", "finish"):
            self._fact(seq, kind, item)
        elif kind == "watermark":
            self._watermark(item)
        else:
            self._gap(item)

    def _fact(self, seq, kind, item):
        key = item.get("key")
        if not isinstance(key, str) or not _EVENT_ID_RE.match(key):
            _window_error("fact key must be 1-128 visible ASCII characters")
        t = item.get("t")
        if type(t) is not int or not 0 <= t <= _INT32_MAX:
            _window_error("fact time must be a non-negative signed 32-bit integer")
        if t < self._watermarks[kind]:
            _window_error(
                f"{kind} time {t} is behind the {kind} watermark "
                f"{self._watermarks[kind]}", "behind_watermark")
        index = self._window_of(t)
        if index is None:
            _window_error("fact time does not fall inside a declared window")
        _, hi = self.windows[index]
        if kind == "start" and t + self.timeout >= hi:
            _window_error("start deadline must remain inside the same window")
        self._facts.append((index, _SIDES[kind], key, t, seq))
        if len(self._facts) >= self._BATCH:
            self._flush_facts()

    def _watermark(self, item):
        source = item.get("source")
        if not isinstance(source, str) or source not in _SIDES:
            _window_error("watermark source must be 'start' or 'finish'")
        t = item.get("t")
        if type(t) is not int or not 0 <= t <= _INT32_MAX:
            _window_error("watermark time must be a non-negative signed 32-bit integer")
        if t < self._watermarks[source]:
            _window_error(
                f"{source} watermark regressed from {self._watermarks[source]} to {t}",
                "watermark_regression")
        self._watermarks[source] = t
        # A watermark may have made windows ready; staged facts must be visible
        # before the pairing that follows the seal.
        self._flush_facts()

    def _gap(self, item):
        source = item.get("source")
        if not isinstance(source, str) or source not in _SIDES:
            _window_error("gap source must be 'start' or 'finish'")
        lo = item.get("lo")
        hi = item.get("hi")
        if type(lo) is not int or type(hi) is not int:
            _window_error("gap bounds must be integers")
        if not 0 <= lo < hi <= _INT32_MAX:
            _window_error("gap bounds must form a nonempty 32-bit interval")
        if lo < self._watermarks[source]:
            _window_error(
                f"gap starting at {lo} is behind the {source} watermark "
                f"{self._watermarks[source]}", "behind_watermark")
        column = 0 if source == "start" else 1
        for index, (wlo, whi) in enumerate(self.windows):
            if lo < whi and wlo < hi:
                self._gap_flags[index][column] = True

    def _window_of(self, t):
        index = bisect.bisect_right(self._los, t) - 1
        if index < 0:
            return None
        lo, hi = self.windows[index]
        return index if lo <= t < hi else None

    # ---------------------------------------------------------------- seal
    def seal_ready(self):
        for index, (_, hi) in enumerate(self.windows):
            if self._sealed[index]:
                continue
            if (self._watermarks["start"] >= hi
                    and self._watermarks["finish"] >= hi):
                self._seal(index)
            else:
                break

    def _seal(self, index):
        self._sealed[index] = True
        self._flush_facts()
        lo, hi = self.windows[index]
        start_gap, finish_gap = self._gap_flags[index]
        complete = not (start_gap or finish_gap)
        if complete:
            self._pair(index, lo, hi)
        else:
            # A gap window can never raise timeouts, but its staged facts are
            # no longer needed.
            self._delete_window(index)
        coverage = self.coverage_destination.deliver({
            "window_start": lo,
            "window_end": hi,
            "status": "complete" if complete else "gap",
            "start_gap": start_gap,
            "finish_gap": finish_gap,
        })
        alerts = {}
        if complete:
            alerts = self._deliver_alerts(index, lo, hi)
        self._results[index] = {
            "window_start": lo,
            "coverage": coverage,
            "alerts": alerts,
        }

    def _pair(self, index, lo, hi):
        self._flush_facts()
        starts = self.conn.execute(
            "SELECT key, t, seq FROM facts WHERE win=? AND side=0 "
            "ORDER BY key, t, seq", (index,))
        finishes = self.conn.execute(
            "SELECT key, t, seq FROM facts WHERE win=? AND side=1 "
            "ORDER BY key, t, seq", (index,))
        pending = []
        start = starts.fetchone()
        finish = finishes.fetchone()
        timeout = self.timeout
        while start is not None:
            key = start[0]
            start_t = array("q")
            start_seq = array("q")
            while start is not None and start[0] == key:
                start_t.append(start[1])
                start_seq.append(start[2])
                start = starts.fetchone()
            while finish is not None and finish[0] < key:
                finish = finishes.fetchone()
            head = 0
            while finish is not None and finish[0] == key:
                finish_t = finish[1]
                oldest = finish_t - timeout
                # Starts older than this finish's window can never match this
                # or any later finish, so they are definitively unmatched.
                while head < len(start_t) and start_t[head] < oldest:
                    pending.append((index, start_t[head], start_seq[head], key))
                    head += 1
                    if len(pending) >= self._BATCH:
                        self._flush_pending(pending)
                if head < len(start_t) and start_t[head] <= finish_t:
                    head += 1  # consume the smallest eligible start
                finish = finishes.fetchone()
            while head < len(start_t):
                pending.append((index, start_t[head], start_seq[head], key))
                head += 1
                if len(pending) >= self._BATCH:
                    self._flush_pending(pending)
        self._flush_pending(pending)
        starts.close()
        finishes.close()
        self._delete_window(index)

    def _deliver_alerts(self, index, lo, hi):
        counts = {}
        cursor = self.conn.execute(
            "SELECT key, t, seq FROM pending WHERE win=? ORDER BY t, seq", (index,))
        for key, t, seq in cursor:
            result = self.alert_destination.deliver({
                "window_start": lo,
                "window_end": hi,
                "key": key,
                "start_t": t,
                "start_seq": seq,
                "deadline": t + self.timeout,
            })
            counts[result.status] = counts.get(result.status, 0) + 1
        cursor.close()
        self.conn.execute("DELETE FROM pending WHERE win=?", (index,))
        return counts

    def eof(self):
        """Normal end of input: every window still open reports ``unsealed``."""
        for index, (lo, hi) in enumerate(self.windows):
            if self._sealed[index]:
                continue
            self._sealed[index] = True
            start_gap, finish_gap = self._gap_flags[index]
            coverage = self.coverage_destination.deliver({
                "window_start": lo,
                "window_end": hi,
                "status": "unsealed",
                "start_gap": start_gap,
                "finish_gap": finish_gap,
            })
            self._results[index] = {
                "window_start": lo,
                "coverage": coverage,
                "alerts": {},
            }

    def results(self):
        return self._results

    # ------------------------------------------------------------ staging I/O
    def _flush_facts(self):
        if not self._facts:
            return
        batch = self._facts
        self._facts = []
        self.conn.execute("BEGIN")
        try:
            self.conn.executemany(
                "INSERT INTO facts (win, side, key, t, seq) VALUES (?,?,?,?,?)",
                batch)
            self.conn.execute("COMMIT")
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise

    def _flush_pending(self, pending):
        if not pending:
            return
        batch = list(pending)
        pending.clear()
        # A short transaction keeps each batch durable while the start/finish
        # read cursors stay open on the same connection.
        self.conn.execute("BEGIN")
        try:
            self.conn.executemany(
                "INSERT INTO pending (win, t, seq, key) VALUES (?,?,?,?)", batch)
            self.conn.execute("COMMIT")
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise

    def _delete_window(self, lo):
        self.conn.execute("DELETE FROM facts WHERE win=?", (lo,))


def correlate_windows(windows, feed, alert_destination, coverage_destination, *,
                      timeout, scratch_dir):
    """Correlate two independently delivered fact streams over declared windows.

    ``windows`` is 1-64 ordered, non-overlapping half-open ``(lo, hi)``
    intervals.  ``feed`` yields data items (``start`` / ``finish``) and control
    items (``watermark`` / ``gap``) as they arrive; it is consumed exactly once.

    A window seals once both source watermarks reach its end.  On seal the
    coverage destination receives one event with ``status`` ``complete`` or
    ``gap``; only a complete window attempts timeout alerts.  At normal EOF
    every still-open window receives one ``unsealed`` coverage event and no
    alerts.  Coverage truth comes from the declared gaps, never from whether
    the coverage file could be written.

    Returns a list ordered by window start of
    ``{"window_start", "coverage": Delivery, "alerts": {status: count}}``.
    Invalid configuration or records raise :class:`WindowInputError`; the
    offending record produces no output, iteration stops, earlier deliveries
    stay as written, and this call's scratch state is removed either way.
    """
    windows = _normalize_windows(windows)
    timeout = _normalize_timeout(timeout)
    for lo, hi in windows:
        if hi - lo <= timeout:
            _window_error("each window must be wider than timeout")
    _check_destinations(alert_destination, coverage_destination)
    try:
        scratch_root = os.fspath(scratch_dir)
    except TypeError:
        _window_error("scratch_dir must be a path")
    if not os.path.isdir(scratch_root):
        _window_error("scratch_dir must be an existing directory")
    try:
        workdir = tempfile.mkdtemp(prefix="correlate-windows-", dir=scratch_root)
    except OSError as exc:
        _window_error(f"cannot create scratch space: {exc}")

    connection = None
    try:
        connection = sqlite3.connect(os.path.join(workdir, "windows.db"),
                                     isolation_level=None)
        for pragma in ("journal_mode=OFF", "synchronous=OFF",
                       "temp_store=FILE", "cache_size=-4096", "mmap_size=0"):
            connection.execute("PRAGMA " + pragma)
        connection.execute(
            "CREATE TABLE facts (win INTEGER NOT NULL, side INTEGER NOT NULL, "
            "key TEXT NOT NULL, t INTEGER NOT NULL, seq INTEGER NOT NULL, "
            "PRIMARY KEY (win, side, key, t, seq)) WITHOUT ROWID")
        connection.execute(
            "CREATE TABLE pending (win INTEGER NOT NULL, t INTEGER NOT NULL, "
            "seq INTEGER NOT NULL, key TEXT NOT NULL, "
            "PRIMARY KEY (win, t, seq)) WITHOUT ROWID")

        correlation = _WindowCorrelation(
            windows, timeout, connection, alert_destination, coverage_destination)
        for seq, item in enumerate(feed):
            correlation.handle(seq, item)
            correlation.seal_ready()
        correlation.eof()
        return correlation.results()
    finally:
        if connection is not None:
            connection.close()
        shutil.rmtree(workdir, ignore_errors=True)


# ---------------------------------------------------------------------------
# Cold archive: erasure-coded local cold storage for one RetainedDestination
# stream.  Every sealed batch is split into three position-ordered byte
# chunks (s0, s1, s2); each chunk is replicated on two of the three volumes,
# and any two volumes together hold all three chunks.  Losing any single
# volume therefore never loses data, while each volume stores only about
# two thirds of the batch bytes.  Integrity rests on SHA-256 hashes held in
# the catalog: parseable JSON or matching file sizes are never evidence.
# ---------------------------------------------------------------------------

_COLD_MAX_BYTES = 256 * 1024 * 1024
_COLD_MAX_RECORDS = 8192
_COLD_MAX_PAGE = 64
_COLD_MAX_LINE = 64 * 1024
_COLD_HEADER_BUDGET = 2 * 1024
_COLD_CATALOG_LIMIT = 16 * 1024 * 1024
_COLD_STREAM_CHUNK = 256 * 1024
# Volume index -> shard indices held by that volume.
_COLD_VOLUME_SHARDS = ((0, 1), (1, 2), (0, 2))
# Shard index -> volume indices that carry a copy of that shard.
_COLD_SHARD_CARRIERS = ((0, 2), (0, 1), (1, 2))


class ColdArchiveError(Exception):
    """A controlled cold-archive failure.

    ``reason`` is one of ``source_conflict``, ``source_gap``, ``degraded``,
    ``source_ack_failed``, ``capacity_full``, ``sink_error`` or
    ``unrecoverable``.
    """

    def __init__(self, reason, message=""):
        super().__init__(message or reason)
        self.reason = reason


def _is_under(child, parent):
    """Whether ``child`` is the same directory as ``parent`` or inside it."""
    try:
        child.relative_to(parent)
    except ValueError:
        return False
    return True


class ColdArchive:
    """Three-volume erasure-coded cold archive for one retained stream.

    Construction takes an exclusive catalog directory and exactly three
    named volume directories; the four directories must not overlap.  The
    same catalog directory, ``stream_id`` and volume names/paths reopen the
    archive after a process exit; an offline volume may simply be missing.
    All state on the catalog filesystem is treated as reliable; volume data
    may be offline, truncated or replaced with same-length bad bytes.
    """

    def __init__(self, catalog_dir, volumes, *, stream_id):
        if not isinstance(stream_id, str) or not _NAME_RE.match(stream_id):
            raise ValueError(
                "stream_id must be 1-64 non-space visible ASCII characters")
        if not isinstance(volumes, Mapping) or len(volumes) != 3:
            raise ValueError("volumes must map exactly three names to directories")
        names = list(volumes)
        if any(not isinstance(name, str) or not _NAME_RE.match(name)
               for name in names):
            raise ValueError(
                "volume names must be 1-64 non-space visible ASCII characters")
        normalized = {}
        for name in names:
            try:
                path = Path(volumes[name])
            except TypeError as exc:
                raise ValueError("volume paths must be path-like") from exc
            if not path.is_absolute():
                raise ValueError("volume paths must be absolute")
            normalized[name] = path
        catalog = Path(catalog_dir)
        if not catalog.is_absolute():
            raise ValueError("catalog_dir must be an absolute path")
        all_paths = [catalog] + list(normalized.values())
        if len({str(path) for path in all_paths}) != len(all_paths):
            raise ValueError("catalog and volume directories must not overlap")
        for index, path in enumerate(all_paths):
            for other in all_paths[index + 1:]:
                if _is_under(path, other) or _is_under(other, path):
                    raise ValueError(
                        "catalog and volume directories must not overlap")
        self._stream_id = stream_id
        self._volume_names = tuple(names)
        self._volume_paths = tuple(normalized[name] for name in names)
        self._catalog = catalog
        self._identity_path = catalog / "identity.json"
        self._journal_path = catalog / "journal.jsonl"
        identity = {
            "stream_id": stream_id,
            "volumes": {name: str(normalized[name]) for name in names},
        }
        try:
            catalog.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise ValueError(f"cannot open catalog directory: {exc}") from exc
        if not catalog.is_dir():
            raise ValueError("catalog_dir is not a directory")
        present = sorted(entry.name for entry in catalog.iterdir())
        if present and present != ["identity.json", "journal.jsonl"]:
            raise ValueError("catalog directory holds foreign files")
        if self._identity_path.exists():
            try:
                stored = json.loads(self._identity_path.read_text(encoding="ascii"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ValueError("catalog identity is unreadable") from exc
            if stored != identity:
                raise ValueError(
                    "reopen identity does not match the catalog: stream id and "
                    "volume names and paths must be unchanged")
            first_use = False
        else:
            first_use = True
        self._batches = {}          # first_seq -> batch record
        self._ordered = []          # batch records in sequence order
        self._total_records = 0
        self._total_bytes = 0
        if self._journal_path.exists():
            self._load_journal()
        elif not first_use:
            raise ValueError("catalog is missing its journal")
        if first_use:
            # First use requires every volume directory to exist and be empty.
            for path in self._volume_paths:
                if not path.is_dir():
                    raise ValueError(
                        "first use requires all three volume directories to exist")
                if any(path.iterdir()):
                    raise ValueError(
                        "first use requires empty volume directories")
            self._atomic_write_json(self._identity_path, identity)
            try:
                self._journal_path.touch()
            except OSError as exc:
                raise ValueError(f"cannot initialize catalog journal: {exc}") from exc

    # ------------------------------------------------------------- catalog I/O
    def _load_journal(self):
        try:
            raw = self._journal_path.read_bytes()
        except OSError as exc:
            raise ValueError(f"catalog journal is unreadable: {exc}") from exc
        lines = raw.split(b"\n")
        if lines and lines[-1] == b"":
            lines.pop()
        valid_count = len(lines)
        for index, line in enumerate(lines):
            try:
                record = json.loads(line.decode("ascii"))
                self._validate_journal_record(record)
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
                if index == len(lines) - 1:
                    # A process exit mid-append can only tear the final line;
                    # the catalog filesystem itself is otherwise reliable.
                    valid_count = index
                    break
                raise ValueError("catalog journal is corrupt") from exc
            if record["first_seq"] in self._batches:
                raise ValueError("catalog journal contains a duplicate batch")
            self._batches[record["first_seq"]] = record
        if valid_count != len(lines):
            # Drop the torn suffix so later appends cannot inherit its bytes.
            kept = b"\n".join(lines[:valid_count])
            if kept:
                kept += b"\n"
            with self._journal_path.open("wb", buffering=0) as handle:
                handle.write(kept)
                handle.flush()
                os.fsync(handle.fileno())
        self._ordered = sorted(self._batches.values(),
                               key=lambda record: record["first_seq"])
        self._recompute_totals()
        previous_last = 0
        for record in self._ordered:
            if record["first_seq"] != previous_last + 1:
                raise ValueError("catalog journal has a sequence gap")
            previous_last = record["last_seq"]

    @staticmethod
    def _validate_journal_record(record):
        if not isinstance(record, dict):
            raise ValueError("bad journal record")
        keys = {"first_seq", "last_seq", "line_count", "data_size",
                "shard_size", "data_sha256", "shards"}
        if set(record) != keys:
            raise ValueError("bad journal record")
        ints = ("first_seq", "last_seq", "line_count", "shard_size", "data_size")
        for key in ints:
            if type(record[key]) is not int or record[key] <= 0:
                raise ValueError("bad journal record")
        if record["last_seq"] - record["first_seq"] + 1 != record["line_count"]:
            raise ValueError("bad journal record")
        if not isinstance(record["data_sha256"], str) \
                or not re.fullmatch(r"[0-9a-f]{64}", record["data_sha256"]):
            raise ValueError("bad journal record")
        shards = record["shards"]
        if not isinstance(shards, list) or len(shards) != 3:
            raise ValueError("bad journal record")
        for shard in shards:
            if (not isinstance(shard, dict) or set(shard) != {"size", "sha256"}
                    or type(shard["size"]) is not int or shard["size"] < 0
                    or not isinstance(shard["sha256"], str)
                    or not re.fullmatch(r"[0-9a-f]{64}", shard["sha256"])):
                raise ValueError("bad journal record")
        if sum(shard["size"] for shard in shards) != record["data_size"]:
            raise ValueError("bad journal record")

    def _recompute_totals(self):
        self._total_records = sum(record["line_count"]
                                  for record in self._ordered)
        self._total_bytes = sum(record["data_size"]
                                for record in self._ordered)

    def _append_journal(self, record):
        line = (json.dumps(record, allow_nan=False, separators=(",", ":"),
                           sort_keys=True, ensure_ascii=True) + "\n").encode("ascii")
        try:
            current = self._journal_path.stat().st_size if \
                self._journal_path.exists() else 0
        except OSError as exc:
            raise ColdArchiveError(
                "sink_error", f"cannot inspect catalog journal: {exc}") from exc
        if current + len(line) > _COLD_CATALOG_LIMIT:
            raise ColdArchiveError(
                "sink_error", "catalog size budget exhausted")
        try:
            with self._journal_path.open("ab", buffering=0) as handle:
                handle.write(line)
                handle.flush()
                os.fsync(handle.fileno())
        except OSError as exc:
            raise ColdArchiveError(
                "sink_error", f"cannot write catalog journal: {exc}") from exc

    @staticmethod
    def _atomic_write_json(path, document):
        try:
            _atomic_write_json(path, document)
        except OSError as exc:
            raise ColdArchiveError(
                "sink_error", f"cannot write {path.name}: {exc}") from exc

    @property
    def sealed_sequences(self):
        """Number of sequences already held in published batches."""
        return self._total_records

    # ------------------------------------------------------------ volume files
    def _batch_file(self, volume_index, record):
        return self._volume_paths[volume_index] / \
            f"batch-{record['first_seq']:010d}.dat"

    def _sweep_volume(self, volume_index):
        """Remove temp files and batch files unknown to the catalog."""
        directory = self._volume_paths[volume_index]
        for entry in directory.iterdir():
            if not entry.is_file():
                continue
            name = entry.name
            known = name.startswith("batch-") and name.endswith(".dat") \
                and any(self._batch_file(volume_index, record).name == name
                        for record in self._ordered)
            if known:
                continue
            try:
                entry.unlink()
            except OSError as exc:
                raise ColdArchiveError(
                    "sink_error", f"cannot clean volume file {entry}: {exc}") from exc

    def _available_volumes(self):
        result = []
        for index, path in enumerate(self._volume_paths):
            if path.is_dir():
                result.append(index)
        return result

    def _read_volume_header(self, volume_index, record):
        path = self._batch_file(volume_index, record)
        try:
            with path.open("rb", buffering=0) as handle:
                prefix = handle.read(14)
        except OSError as exc:
            raise ColdArchiveError(
                "sink_error", f"cannot read volume file {path}: {exc}") from exc
        marker = b"COLDARCH1\n"
        if len(prefix) != 14 or not prefix.startswith(marker):
            raise ValueError("bad volume header")
        header_len = int.from_bytes(prefix[len(marker):], "big")
        if not 14 <= header_len <= _COLD_HEADER_BUDGET:
            raise ValueError("bad volume header")
        try:
            with path.open("rb", buffering=0) as handle:
                handle.seek(14)
                raw = handle.read(header_len - 14)
        except OSError as exc:
            raise ColdArchiveError(
                "sink_error", f"cannot read volume file {path}: {exc}") from exc
        if len(raw) != header_len - 14:
            raise ValueError("bad volume header")
        try:
            header = json.loads(raw.decode("ascii"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("bad volume header") from exc
        if (not isinstance(header, dict)
                or header.get("first_seq") != record["first_seq"]
                or header.get("last_seq") != record["last_seq"]
                or header.get("shard_size") != record["shard_size"]
                or header.get("stream_id") != self._stream_id
                or not isinstance(header.get("shards"), list)
                or len(header["shards"]) != 3):
            raise ValueError("bad volume header")
        for shard in header["shards"]:
            if (not isinstance(shard, dict)
                    or type(shard.get("size")) is not int
                    or not isinstance(shard.get("sha256"), str)):
                raise ValueError("bad volume header")
        return header, header_len

    @staticmethod
    def _encode_volume_header(header):
        body = json.dumps(header, allow_nan=False, separators=(",", ":"),
                          sort_keys=True, ensure_ascii=True).encode("ascii")
        encoded = b"COLDARCH1\n" + (14 + len(body)).to_bytes(4, "big") + body
        if len(encoded) > _COLD_HEADER_BUDGET:
            raise ColdArchiveError(
                "sink_error", "batch metadata exceeds its header budget")
        return encoded

    def _healthy_shard_copy(self, volume_index, shard_index, record):
        """Return ``(offset, size, digest)`` for a verified shard copy, or None."""
        path = self._batch_file(volume_index, record)
        if not path.is_file():
            return None
        try:
            header, header_len = self._read_volume_header(volume_index, record)
            entry = header["shards"][shard_index]
            expected = record["shards"][shard_index]
            if entry["size"] != expected["size"] \
                    or entry["sha256"] != expected["sha256"]:
                return None
            offset = header_len
            for earlier in _COLD_VOLUME_SHARDS[volume_index]:
                if earlier == shard_index:
                    break
                offset += header["shards"][earlier]["size"]
            digest = hashlib.sha256()
            remaining = expected["size"]
            read_total = 0
            with path.open("rb", buffering=0) as handle:
                handle.seek(offset)
                while remaining:
                    chunk = handle.read(min(_COLD_STREAM_CHUNK, remaining))
                    if not chunk:
                        break
                    digest.update(chunk)
                    read_total += len(chunk)
                    remaining -= len(chunk)
            # A truncated tail hashes fine over its bytes; the expected length
            # is what proves the copy is complete.
            if read_total != expected["size"]:
                return None
            if digest.hexdigest() != expected["sha256"]:
                return None
            return offset, expected["size"], expected["sha256"]
        except Exception:
            # Any failure to verify (including a damaged header or a read
            # error) simply means this copy is not healthy; callers that need
            # the bytes raise the controlled error from _read_shard.
            return None

    def _batch_protection(self, record):
        """Every shard needs two healthy copies to survive any volume loss."""
        for shard_index in range(3):
            healthy = 0
            for volume_index in _COLD_SHARD_CARRIERS[shard_index]:
                if self._healthy_shard_copy(volume_index, shard_index, record):
                    healthy += 1
            if healthy < 2:
                return False
        return True

    def _read_shard(self, shard_index, record):
        """Stream one shard from any healthy carrier, yielding byte chunks."""
        for volume_index in _COLD_SHARD_CARRIERS[shard_index]:
            located = self._healthy_shard_copy(volume_index, shard_index, record)
            if located is None:
                continue
            offset, size, _digest = located
            path = self._batch_file(volume_index, record)
            try:
                handle = path.open("rb", buffering=0)
            except OSError as exc:
                raise ColdArchiveError(
                    "sink_error", f"cannot read volume file {path}: {exc}") from exc
            try:
                handle.seek(offset)
                remaining = size
                read_total = 0
                digest = hashlib.sha256()
                while remaining:
                    chunk = handle.read(min(_COLD_STREAM_CHUNK, remaining))
                    if not chunk:
                        break
                    digest.update(chunk)
                    read_total += len(chunk)
                    remaining -= len(chunk)
                    yield chunk
                if read_total != size:
                    raise ColdArchiveError(
                        "unrecoverable",
                        f"batch starting at {record['first_seq']} is truncated")
                if digest.hexdigest() != record["shards"][shard_index]["sha256"]:
                    raise ColdArchiveError(
                        "unrecoverable",
                        f"batch starting at {record['first_seq']} failed verification")
            finally:
                handle.close()
            return
        raise ColdArchiveError(
            "unrecoverable",
            f"batch starting at {record['first_seq']} cannot be reconstructed")

    def _reconstruct_batch(self, record):
        """Yield the original batch byte stream from any two healthy volumes."""
        for shard_index in range(3):
            yield from self._read_shard(shard_index, record)

    def _verified_batch_stream(self, record):
        """Reconstruct a batch and verify its end-to-end content digest."""
        digest = hashlib.sha256()
        seen = 0
        for chunk in self._reconstruct_batch(record):
            digest.update(chunk)
            seen += len(chunk)
            yield chunk
        if seen != record["data_size"] \
                or digest.hexdigest() != record["data_sha256"]:
            raise ColdArchiveError(
                "unrecoverable",
                f"batch starting at {record['first_seq']} failed verification")

    def _verified_batch_lines(self, record):
        """Yield ``(seq, raw_line)`` pairs from a reconstructed batch stream."""
        sequence = record["first_seq"]
        carry = b""
        for chunk in self._verified_batch_stream(record):
            data = carry + chunk
            parts = data.split(b"\n")
            carry = parts.pop()
            for raw_line in parts:
                yield sequence, raw_line + b"\n"
                sequence += 1
        if carry:
            raise ColdArchiveError(
                "unrecoverable",
                f"batch starting at {record['first_seq']} ends without a "
                "line terminator")
        if sequence != record["last_seq"] + 1:
            raise ColdArchiveError(
                "unrecoverable",
                f"batch starting at {record['first_seq']} lost a line")

    # --------------------------------------------------------------- publishing
    def _publish_batch(self, lines, first_seq, last_seq):
        """Seal one continuous suffix as a batch across all three volumes."""
        available = self._available_volumes()
        if len(available) != 3:
            raise ColdArchiveError(
                "degraded",
                "publishing a new batch requires all three volumes online")
        for volume_index in available:
            self._sweep_volume(volume_index)
        data_size = sum(len(line) for line in lines)
        shard_size = math.ceil(data_size / 3)
        shard_pieces = [[], [], []]
        shard_hashes = [hashlib.sha256() for _ in range(3)]
        position = 0
        for line in lines:
            for shard_index in range(3):
                start = max(position, shard_index * shard_size)
                end = min(position + len(line), (shard_index + 1) * shard_size)
                if end > start:
                    piece = line[start - position:end - position]
                    shard_pieces[shard_index].append(piece)
                    shard_hashes[shard_index].update(piece)
            position += len(line)
        shard_digests = [digest.hexdigest() for digest in shard_hashes]
        data_digest = hashlib.sha256()
        for line in lines:
            data_digest.update(line)
        shard_lengths = [
            sum(len(piece) for piece in shard_pieces[shard_index])
            for shard_index in range(3)]
        record = {
            "first_seq": first_seq,
            "last_seq": last_seq,
            "line_count": last_seq - first_seq + 1,
            "data_size": data_size,
            "shard_size": shard_size,
            "data_sha256": data_digest.hexdigest(),
            "shards": [
                {"size": shard_lengths[index], "sha256": shard_digests[index]}
                for index in range(3)],
        }
        handles = []
        temp_paths = []
        try:
            for volume_index in range(3):
                directory = self._volume_paths[volume_index]
                descriptor, temp_name = tempfile.mkstemp(
                    prefix=f"batch-{first_seq:010d}.", suffix=".tmp",
                    dir=str(directory))
                temp_paths.append(Path(temp_name))
                header = {
                    "first_seq": first_seq,
                    "last_seq": last_seq,
                    "shard_size": shard_size,
                    "stream_id": self._stream_id,
                    "shards": record["shards"],
                }
                header_bytes = self._encode_volume_header(header)
                handle = os.fdopen(descriptor, "wb", buffering=0)
                handles.append(handle)
                handle.write(header_bytes)
                for shard_index in _COLD_VOLUME_SHARDS[volume_index]:
                    for piece in shard_pieces[shard_index]:
                        handle.write(piece)
                handle.flush()
                os.fsync(handle.fileno())
        except OSError as exc:
            for handle in handles:
                try:
                    handle.close()
                except OSError:
                    pass
            for path in temp_paths:
                try:
                    path.unlink()
                except OSError:
                    pass
            raise ColdArchiveError(
                "sink_error", f"cannot write cold volume: {exc}") from exc
        for handle in handles:
            handle.close()
        # Rename into place only after every volume file is complete.
        final_paths = []
        try:
            for volume_index in range(3):
                final_path = self._batch_file(volume_index, record)
                os.replace(temp_paths[volume_index], final_path)
                final_paths.append(final_path)
        except OSError as exc:
            for path in temp_paths:
                try:
                    path.unlink()
                except OSError:
                    pass
            raise ColdArchiveError(
                "sink_error", f"cannot publish cold volume file: {exc}") from exc
        # The catalog entry is the commit point: before it exists the batch
        # files are orphans that the next sweep removes.
        self._append_journal(record)
        self._batches[record["first_seq"]] = record
        self._ordered.append(record)
        self._total_records += record["line_count"]
        self._total_bytes += record["data_size"]
        if not self._batch_protection(record):
            raise ColdArchiveError(
                "degraded",
                "the freshly published batch does not verify on every volume")
        return record

    # ----------------------------------------------------------------- archive
    def archive(self, source, reader, limit=64):
        """Pull one page from ``source``, seal new suffixes, then acknowledge.

        Returns the last acknowledged sequence, or ``None`` for an empty
        page.  Failures are :class:`ColdArchiveError` with the documented
        ``reason``; no failure advances the source acknowledgement.
        """
        if type(limit) is not int or isinstance(limit, bool) \
                or not 1 <= limit <= _COLD_MAX_PAGE:
            raise ValueError("limit must be an integer between 1 and 64")
        for volume_index in self._available_volumes():
            self._sweep_volume(volume_index)
        try:
            page = source.read_archive(reader, limit)
        except OSError as exc:
            raise ColdArchiveError(
                "sink_error", f"cannot read from source: {exc}") from exc
        if not page:
            return None
        if (not isinstance(page, list)
                or any(not isinstance(row, tuple) or len(row) != 2
                       for row in page)):
            raise ColdArchiveError("sink_error", "source returned a malformed page")
        sequences = [seq for seq, _payload in page]
        if any(type(seq) is not int or seq <= 0 for seq in sequences):
            raise ColdArchiveError("sink_error", "source returned bad sequences")
        if sequences != list(range(sequences[0], sequences[0] + len(sequences))):
            raise ColdArchiveError("source_gap", "source page is not continuous")
        page_first, page_last = sequences[0], sequences[-1]
        sealed_last = self._total_records
        if page_first > sealed_last + 1:
            raise ColdArchiveError(
                "source_gap",
                f"page starts at {page_first} but sealed history ends at {sealed_last}")

        # Verify the overlapping prefix against already published batches; the
        # same sequence must always carry the identical projection bytes.
        if page_first <= sealed_last:
            overlap_end = min(page_last, sealed_last)
            expected = {}
            for record in self._batches_for_range(page_first, overlap_end):
                for seq, raw_line in self._verified_batch_lines(record):
                    if page_first <= seq <= overlap_end:
                        expected[seq] = raw_line
            for seq, payload in page:
                if seq > overlap_end:
                    break
                actual = self._encode_projection(payload)
                if expected.get(seq) != actual:
                    raise ColdArchiveError(
                        "source_conflict",
                        f"sequence {seq} carries a different projection than "
                        "the sealed batch")

        suffix = [(seq, payload) for seq, payload in page
                  if seq > sealed_last]
        if suffix:
            if suffix[0][0] != sealed_last + 1:
                raise ColdArchiveError(
                    "source_gap", "new suffix does not continue sealed history")
            new_records = self._total_records + len(suffix)
            new_bytes = self._total_bytes
            encoded_suffix = []
            for _seq, payload in suffix:
                line = self._encode_projection(payload)
                if len(line) > _COLD_MAX_LINE:
                    raise ColdArchiveError(
                        "sink_error", "projection exceeds the 64 KiB line limit")
                encoded_suffix.append(line)
                new_bytes += len(line)
            if new_records > _COLD_MAX_RECORDS or new_bytes > _COLD_MAX_BYTES:
                raise ColdArchiveError(
                    "capacity_full",
                    "cold archive capacity is 8192 records and 256 MiB")
            self._publish_batch(encoded_suffix, suffix[0][0], suffix[-1][0])

        # Every batch touched by this page must survive losing any one volume
        # before the source is allowed to reclaim its records.
        involved = self._batches_for_range(page_first, page_last)
        for record in involved:
            if not self._batch_protection(record):
                raise ColdArchiveError(
                    "degraded",
                    f"batch starting at {record['first_seq']} is not protected "
                    "against a single volume loss")
        try:
            source.ack(reader, page_last)
        except OSError as exc:
            raise ColdArchiveError(
                "source_ack_failed",
                f"source rejected the acknowledgement: {exc}") from exc
        return page_last

    @staticmethod
    def _encode_projection(payload):
        # Canonical cold-archive wire form: sorted-key compact ASCII JSON with
        # explicit nulls, no non-finite floats, plus one LF.  A re-pull is
        # re-encoded the same way, so identical projections always compare
        # equal and changed content raises source_conflict.
        try:
            return (json.dumps(payload, allow_nan=False, separators=(",", ":"),
                               sort_keys=True, ensure_ascii=True)
                    + "\n").encode("ascii")
        except (TypeError, ValueError, OverflowError) as exc:
            raise ColdArchiveError(
                "sink_error", f"projection is not representable: {exc}") from exc

    def _batches_for_range(self, first, last):
        index = bisect.bisect_right(
            self._ordered, first, key=lambda record: record["first_seq"]) - 1
        if index < 0:
            return []
        result = []
        for record in self._ordered[index:]:
            if record["first_seq"] > last:
                break
            result.append(record)
        return result

    # ----------------------------------------------------------------- restore
    def restore(self, first, last, target):
        """Export sealed sequences ``[first, last]`` byte-for-byte to ``target``.

        Returns the number of lines written.  A failure either leaves an
        existing target untouched or removes a target that did not exist
        before the call; no half result is ever published.
        """
        if type(first) is not int or type(last) is not int \
                or isinstance(first, bool) or isinstance(last, bool) \
                or first <= 0 or last < first:
            raise ValueError("first and last must form a positive closed interval")
        target_path = Path(target)
        if not target_path.is_absolute():
            raise ValueError("target must be an absolute path")
        for directory in [self._catalog, *self._volume_paths]:
            if _is_under(target_path, directory):
                raise ValueError("target must not live inside the archive directories")
        sealed_last = self._total_records
        if last > sealed_last or first > sealed_last:
            raise ValueError(
                f"requested range exceeds sealed history (1..{sealed_last})")
        for volume_index in self._available_volumes():
            self._sweep_volume(volume_index)
        parent = target_path.parent
        if target_path.exists() and not target_path.is_file():
            raise ColdArchiveError(
                "sink_error",
                f"export target {target_path} exists and is not a regular file")
        try:
            parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise ColdArchiveError(
                "sink_error", f"cannot prepare target directory: {exc}") from exc
        # The target is only ever touched through the temp file plus an atomic
        # replace, so an existing file stays byte-identical on every failure.
        descriptor, temp_name = tempfile.mkstemp(
            prefix=target_path.name + ".", suffix=".tmp", dir=str(parent))
        temp_path = Path(temp_name)
        written = 0
        handle = os.fdopen(descriptor, "wb", buffering=0)
        try:
            try:
                for record in self._batches_for_range(first, last):
                    for sequence, raw_line in self._verified_batch_lines(record):
                        if first <= sequence <= last:
                            handle.write(raw_line)
                            written += 1
                handle.flush()
                os.fsync(handle.fileno())
            except OSError as exc:
                raise ColdArchiveError(
                    "sink_error", f"cannot write export target: {exc}") from exc
            finally:
                handle.close()
            expected = last - first + 1
            if written != expected:
                raise ColdArchiveError(
                    "unrecoverable",
                    f"export produced {written} of {expected} requested lines")
            try:
                os.replace(temp_path, target_path)
            except OSError as exc:
                raise ColdArchiveError(
                    "sink_error", f"cannot publish export target: {exc}") from exc
        except BaseException:
            try:
                temp_path.unlink()
            except OSError:
                pass
            raise
        return written

    # ------------------------------------------------------------------ repair
    def repair(self, volume):
        """Rebuild every shard the named volume is responsible for, in place."""
        if not isinstance(volume, str) or volume not in self._volume_names:
            raise ValueError("unknown volume name")
        volume_index = self._volume_names.index(volume)
        directory = self._volume_paths[volume_index]
        try:
            directory.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise ColdArchiveError(
                "sink_error", f"cannot bring volume directory back: {exc}") from exc
        if not directory.is_dir():
            raise ColdArchiveError("sink_error", "volume path is not a directory")
        self._sweep_volume(volume_index)
        needed = set(_COLD_VOLUME_SHARDS[volume_index])
        for record in self._ordered:
            final_path = self._batch_file(volume_index, record)
            if final_path.exists():
                intact = all(
                    self._healthy_shard_copy(volume_index, shard_index, record)
                    for shard_index in needed)
                if intact:
                    continue
                try:
                    final_path.unlink()
                except OSError as exc:
                    raise ColdArchiveError(
                        "sink_error",
                        f"cannot remove damaged volume file {final_path}: {exc}") from exc
            descriptor, temp_name = tempfile.mkstemp(
                prefix=f"batch-{record['first_seq']:010d}.", suffix=".tmp",
                dir=str(directory))
            temp_path = Path(temp_name)
            handle = os.fdopen(descriptor, "wb", buffering=0)
            try:
                try:
                    header = {
                        "first_seq": record["first_seq"],
                        "last_seq": record["last_seq"],
                        "shard_size": record["shard_size"],
                        "stream_id": self._stream_id,
                        "shards": record["shards"],
                    }
                    header_bytes = self._encode_volume_header(header)
                    handle.write(header_bytes)
                    # Stream each needed shard straight from a healthy carrier;
                    # only one chunk is in memory at any time.
                    for shard_index in _COLD_VOLUME_SHARDS[volume_index]:
                        for chunk in self._read_shard(shard_index, record):
                            handle.write(chunk)
                    handle.flush()
                    os.fsync(handle.fileno())
                except OSError as exc:
                    raise ColdArchiveError(
                        "sink_error",
                        f"cannot rebuild volume file {final_path}: {exc}") from exc
                finally:
                    handle.close()
                try:
                    os.replace(temp_path, final_path)
                except OSError as exc:
                    raise ColdArchiveError(
                        "sink_error",
                        f"cannot publish rebuilt volume file: {exc}") from exc
            except BaseException:
                try:
                    temp_path.unlink()
                except OSError:
                    pass
                raise
            # The rebuilt file must itself verify before the repair is accepted.
            if not all(self._healthy_shard_copy(volume_index, shard_index, record)
                       for shard_index in needed):
                raise ColdArchiveError(
                    "unrecoverable",
                    f"rebuilt volume file for the batch starting at "
                    f"{record['first_seq']} does not verify")
        self._sweep_volume(volume_index)
