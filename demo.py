import json
from pathlib import Path
from tempfile import TemporaryDirectory

from event_relay import Destination, Field, Relay


def main():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        ops = Destination("ops", root / "ops.jsonl", [
            Field(("event",), "event", True), Field(("context", "cluster"), "cluster", True)])
        usage = Destination("usage", root / "usage.jsonl", [Field(("event",), "event", True)])
        relay = Relay([ops, usage])
        first = relay.emit({"event": "finished", "context": {"cluster": "blue", "token": "sample"}})
        ops_row, usage_row = [json.loads(sink.path.read_bytes()) for sink in (ops, usage)]
        assert all(x.status == "written" for x in first)
        assert ops_row == {"event": "finished", "cluster": "blue"} and usage_row == {"event": "finished"}
        print(f"同一事件 → ops={ops_row}；usage={usage_row}")
        rejected, allowed = relay.emit({"event": "retry"})
        assert (rejected.status, rejected.field, allowed.status) == ("missing_field", "cluster", "written")
        assert len(ops.path.read_bytes().splitlines()) == 1 and len(usage.path.read_bytes().splitlines()) == 2
        print(f"缺字段 → {rejected.destination}:{rejected.status}/{rejected.field}；"
              f"{allowed.destination}:{allowed.status}")


if __name__ == "__main__":
    main()
