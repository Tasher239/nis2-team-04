from flink_recovery.domain.progress import progress_ready


def test_stop_requires_both_count_and_all_users():
    rows = [{"user_id": 1}, {"user_id": 1}, {"user_id": 2}]
    assert not progress_ready(rows, {1, 2}, 4)
    assert not progress_ready(rows, {1, 2, 3}, 3)
    assert progress_ready(rows, {1, 2}, 3)
