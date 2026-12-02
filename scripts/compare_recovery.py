"""Audit phase ownership and compare event IDs in the extracted archive."""

import json
import sys
from pathlib import Path


def audit(directory: Path, users: set[int], parallelism: int) -> tuple[set[int], dict]:
    commands = [
        json.loads(line) for line in (directory / "commands.jsonl").read_text().splitlines()
    ]
    restart = next(row["time_ns"] for row in commands if row["event"] == "restore_requested")
    result = set()
    owners = ({}, {})
    for path in directory.rglob("part-*"):
        with path.open() as stream:
            for line in stream:
                record = json.loads(line)
                phase = int(record["processed_at_ns"] >= restart)
                owners[phase].setdefault(record["user_id"], set()).add(record["subtask"])
                if phase == 0:
                    result.add(record["event_id"])
    phases = []
    for mapping, limit in zip(owners, (2, parallelism), strict=True):
        phases.append({
            "users": len(mapping),
            "missing_users": len(users - mapping.keys()),
            "unexpected_users": len(mapping.keys() - users),
            "conflicting_keys": sum(len(indices) != 1 for indices in mapping.values()),
            "invalid_keys": sum(any(i < 0 or i >= limit for i in indices)
                                for indices in mapping.values()),
            "subtasks": sorted({i for indices in mapping.values() for i in indices}),
        })
    return result, {"before": phases[0], "after": phases[1]}


root = Path(sys.argv[1])
with (root / "nis2-kt2-input-100k.jsonl").open() as stream:
    users = {json.loads(line)["user_id"] for line in stream}
restart, restart_phases = audit(root / "restart6", users, 2)
rescale, rescale_phases = audit(root / "rescale1", users, 4)
print(json.dumps({
    "restart_before_ids": len(restart), "rescale_before_ids": len(rescale),
    "restart_only": len(restart - rescale), "rescale_only": len(rescale - restart),
    "restart_partitioning": restart_phases, "rescale_partitioning": rescale_phases,
}, indent=2))
