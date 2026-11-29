import json
from pathlib import Path

import pytest

from flink_recovery.data.jsonl import JsonLinesReader
from flink_recovery.data.run_directory import RunDirectory, portable_path
from flink_recovery.domain.journal import CommandEvent, CommandRecord


def write_parts(directory: Path, rows: list[dict]) -> None:
    (directory / "nested").mkdir(parents=True)
    (directory / "nested" / "part-0").write_text(
        "".join(json.dumps(row) + "\n" for row in rows)
    )


def test_records_come_from_every_part_file(tmp_path: Path) -> None:
    write_parts(tmp_path, [{"processed_at_ns": 1}, {"processed_at_ns": 2}])
    (tmp_path / "commands.jsonl").write_text(
        json.dumps({"event": "job_finished", "time_ns": 5}) + "\n"
    )
    journal = RunDirectory(tmp_path).journal()
    assert [record.processed_at_ns for record in journal.records] == [1, 2]
    assert journal.of(CommandEvent.JOB_FINISHED) == (
        CommandRecord(event=CommandEvent.JOB_FINISHED, time_ns=5),
    )


def test_missing_commands_journal_is_empty(tmp_path: Path) -> None:
    write_parts(tmp_path, [{"processed_at_ns": 1}])
    assert RunDirectory(tmp_path).commands() == []


def test_partial_last_attempt_is_not_treated_as_a_complete_event(tmp_path: Path) -> None:
    attempts = tmp_path / "attempts"
    attempts.mkdir()
    row = {"processed_at_ns": 1}
    (attempts / "attempt-0-test.jsonl").write_text(json.dumps(row) + '\n{"event_id":')
    assert RunDirectory(tmp_path).attempts() == [row]


def test_invalid_complete_attempt_is_not_silently_ignored(tmp_path: Path) -> None:
    attempts = tmp_path / "attempts"
    attempts.mkdir()
    (attempts / "attempt-0-test.jsonl").write_text("not json\n")
    with pytest.raises(json.JSONDecodeError):
        RunDirectory(tmp_path).attempts()


def test_normal_input_does_not_require_a_trailing_newline(tmp_path: Path) -> None:
    path = tmp_path / "input.jsonl"
    path.write_text('{"event_id": 1}')
    assert JsonLinesReader(path).objects() == [{"event_id": 1}]


def test_metadata_round_trip(tmp_path: Path) -> None:
    from flink_recovery.streaming.runner import RunMetadata

    directory = RunDirectory(tmp_path / "run")
    metadata = RunMetadata(
        job_id="job",
        net_runtime_ms=10,
        parallelism=2,
        checkpoint_directory="output/checkpoints",
    )
    directory.write_metadata(metadata)
    assert directory.read_metadata(RunMetadata) == metadata


def test_paths_inside_working_directory_are_relative(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    assert portable_path(tmp_path / "output" / "savepoints") == "output/savepoints"
    assert portable_path(Path("output/run")) == "output/run"


def test_failure_text_hides_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    directory = RunDirectory(tmp_path / "run")
    directory.write_failure(f'File "{tmp_path.resolve()}/src/module.py", line 1')
    assert directory.failure_path.read_text() == 'File "src/module.py", line 1'
