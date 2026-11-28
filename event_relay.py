"""Project a structured event independently for each append-only destination."""

import bisect
import fcntl
import json
import math
import os
import re
import shutil
import sqlite3
import tempfile
from array import array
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
