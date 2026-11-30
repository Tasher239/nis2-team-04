from pathlib import Path

from flink_recovery.data.attempt_progress import AttemptProgress


def test_progress_does_not_count_old_or_partial_lines_twice(tmp_path: Path) -> None:
    path = tmp_path / "attempt-0-test.jsonl"
    path.write_bytes(b'{"user_id": 1}\n{"user_')
    progress = AttemptProgress(tmp_path)
    assert not progress.ready({1, 2}, 2)
    assert not progress.ready({1, 2}, 2)
    assert progress.records == 1
    with path.open("ab") as stream:
        stream.write(b'id": 2}\n')
    assert progress.ready({1, 2}, 2)
    assert progress.ready({1, 2}, 2)
    assert progress.records == 2


def test_progress_waits_for_every_user_and_discovers_new_files(tmp_path: Path) -> None:
    progress = AttemptProgress(tmp_path)
    assert not progress.ready({1, 2}, 1)
    (tmp_path / "attempt-0-first.jsonl").write_text('{"user_id": 1}\n')
    assert not progress.ready({1, 2}, 1)
    (tmp_path / "attempt-1-second.jsonl").write_text('{"user_id": 2}\n')
    assert progress.ready({1, 2}, 2)
