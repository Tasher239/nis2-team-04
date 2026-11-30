"""Read only newly appended complete attempt records while waiting for a stop point."""

import json
from pathlib import Path


class AttemptProgress:
    def __init__(self, path: Path) -> None:
        self._path = path
        self._offsets: dict[Path, int] = {}
        self.records = 0
        self.users: set[int] = set()

    def ready(self, expected_users: set[int], minimum_events: int) -> bool:
        for path in sorted(self._path.glob("attempt-*.jsonl")):
            with path.open("rb") as stream:
                stream.seek(self._offsets.get(path, 0))
                while True:
                    offset = stream.tell()
                    line = stream.readline()
                    if not line.endswith(b"\n"):
                        # A worker may still be writing this line. Retry from its beginning.
                        self._offsets[path] = offset
                        break
                    row = json.loads(line)
                    self.records += 1
                    self.users.add(row["user_id"])
        return self.records >= minimum_events and expected_users <= self.users
