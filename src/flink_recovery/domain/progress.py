def progress_ready(rows, expected_users, minimum_events):
    """Require the target count and at least one observation of every input key."""
    return len(rows) >= minimum_events and expected_users <= {row["user_id"] for row in rows}
