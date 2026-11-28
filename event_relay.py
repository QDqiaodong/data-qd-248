"""Project a structured event independently for each append-only destination."""

import json
import math
from dataclasses import dataclass
from pathlib import Path

_MISSING = object()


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
        projected = {}
        for field in self.fields:
            value = event
            for part in field.source:
                value = value.get(part, _MISSING) if isinstance(value, dict) else _MISSING
            if value is _MISSING:
                if field.required:
                    return Delivery(self.name, "missing_field", field.output)
                continue
            if not (value is None or type(value) in (str, int, bool, float)) or (
                type(value) is float and not math.isfinite(value)
            ) or (type(value) is int and not -2**63 <= value < 2**63):
                return Delivery(self.name, "invalid_value", field.output)
            projected[field.output] = value
        if not projected:
            return Delivery(self.name, "empty_projection")
        line = (json.dumps(projected, allow_nan=False, separators=(",", ":")) + "\n").encode("ascii")
        try:
            with self.path.open("ab") as sink:
                sink.write(line)
        except OSError:
            return Delivery(self.name, "sink_error")
        return Delivery(self.name, "written")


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
