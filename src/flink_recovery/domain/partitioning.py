from collections import defaultdict


def partition_summary(before, after, expected_users, initial_parallelism, restore_parallelism):
    """Check ownership independently in each execution, allowing keys to move on restore."""
    phases = []
    for records, parallelism in ((before, initial_parallelism), (after, restore_parallelism)):
        owners = defaultdict(set)
        for record in records:
            owners[record.user_id].add(record.subtask)
        conflicts = {str(k): sorted(v) for k, v in owners.items() if len(v) != 1}
        invalid = {str(k): sorted(v) for k, v in owners.items()
                   if any(s < 0 or s >= parallelism for s in v)}
        phases.append({
            "records": len(records), "users": len(owners),
            "missing_users": sorted(expected_users - owners.keys()),
            "unexpected_users": sorted(owners.keys() - expected_users),
            "conflicting_owners": conflicts, "invalid_subtasks": invalid,
            "subtasks": sorted({s for values in owners.values() for s in values}),
        })
    return {"before": phases[0], "after": phases[1]}
