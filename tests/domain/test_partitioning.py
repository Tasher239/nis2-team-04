from types import SimpleNamespace

from flink_recovery.domain.partitioning import partition_summary


def row(user, subtask):
    return SimpleNamespace(user_id=user, subtask=subtask)


def test_keys_can_move_between_executions_but_not_within_one():
    report = partition_summary(
        [row(1, 0), row(2, 1)], [row(1, 3), row(2, 2)], {1, 2}, 2, 4
    )
    assert report["before"]["conflicting_owners"] == {}
    assert report["after"]["conflicting_owners"] == {}
    assert report["after"]["missing_users"] == []


def test_conflicts_missing_users_and_invalid_subtasks_are_reported():
    report = partition_summary(
        [row(1, 0), row(1, 1)], [row(1, 4), row(3, 0)], {1, 2}, 2, 4
    )
    assert report["before"]["conflicting_owners"] == {"1": [0, 1]}
    assert report["before"]["missing_users"] == [2]
    assert report["after"]["invalid_subtasks"] == {"1": [4]}
    assert report["after"]["unexpected_users"] == [3]
