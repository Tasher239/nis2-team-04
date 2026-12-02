import os
import signal
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from unittest.mock import Mock

import pytest

from flink_recovery.config import Settings
from flink_recovery.data.jsonl import JsonLinesWriter
from flink_recovery.data.run_directory import RunDirectory
from flink_recovery.domain.journal import CommandEvent
from flink_recovery.domain.metrics import JournalAnalyzer
from flink_recovery.domain.purchases import AggregateRecord, Purchase
from flink_recovery.domain.validation import ResultValidator
from flink_recovery.streaming.failure import (
    LocalCluster,
    TaskManagerFailure,
    attempt_summary,
)


def record(event_id: int, attempt: str, timestamp_s: int) -> dict:
    return {
        "event_id": event_id,
        "user_id": 1,
        "amount_cents": 100,
        "purchase_count": event_id,
        "total_cents": event_id * 100,
        "subtask": 0,
        "processed_at_ns": timestamp_s * 1_000_000_000,
        "attempt_id": attempt,
    }


def test_replay_uses_common_journal_and_metrics(tmp_path: Path) -> None:
    rows = [record(i, "first", i + 9) for i in (1, 2, 3)]
    rows += [record(i, "second", i + 18) for i in (2, 3, 4)]
    directory = RunDirectory(tmp_path)
    JsonLinesWriter(tmp_path / "attempts" / "attempt-0-test.jsonl").write(rows)
    JsonLinesWriter(directory.commands_path).write([
        {"event": CommandEvent.TASKMANAGER_KILL_REQUESTED, "time_ns": 13_000_000_000},
        {"event": CommandEvent.RESTORE_REQUESTED, "time_ns": 14_000_000_000},
        {"event": CommandEvent.JOB_FINISHED, "time_ns": 35_000_000_000},
    ])
    summary = attempt_summary(directory.attempts(), {"first"})
    metrics = JournalAnalyzer().analyze(directory.journal(attempts=True))
    assert summary["replayed_events"] == 2
    assert summary["replayed_event_ids_sample"] == [2, 3]
    assert metrics.processed_records == 6
    assert metrics.pause_s == 8
    assert metrics.recovery_s == 6
    assert metrics.throughput_events_s == 0.3


def test_success_requires_observed_replay() -> None:
    rows = [record(1, "first", 10), record(2, "second", 20)]
    with pytest.raises(ValueError, match="demonstrate replay"):
        attempt_summary(rows, {"first"})


def test_replayed_attempts_and_committed_results_are_checked_separately() -> None:
    source = [Purchase(event_id=i, user_id=1, amount_cents=100) for i in range(1, 5)]
    committed = [AggregateRecord.model_validate(record(i, "second", i)) for i in range(1, 5)]
    attempted = committed[:3] + committed[1:]
    validator = ResultValidator()
    assert validator.validate(source, attempted).duplicate_events == 2
    assert validator.validate(source, committed).ok


def test_stop_kills_only_the_owned_process_group() -> None:
    command = [sys.executable, "-c", "import time; time.sleep(60)"]
    victim = subprocess.Popen(command, start_new_session=True)
    other = subprocess.Popen(command, start_new_session=True)
    try:
        LocalCluster.stop(victim, kill=True)
        assert victim.returncode == -signal.SIGKILL
        assert other.poll() is None
    finally:
        LocalCluster.stop(victim)
        LocalCluster.stop(other)


@contextmanager
def parent_with_child(
    *, parent_exits: bool = False, ignore_term: bool = False
) -> Iterator[tuple[subprocess.Popen[str], int]]:
    child_code = (
        "import signal,time; "
        + ("signal.signal(signal.SIGTERM,signal.SIG_IGN); " if ignore_term else "")
        + "print('ready',flush=True); time.sleep(60)"
    )
    parent_code = (
        "import subprocess,sys,time; "
        f"child=subprocess.Popen([sys.executable,'-c',{child_code!r}],stdout=subprocess.PIPE); "
        "child.stdout.readline(); print(child.pid,flush=True); "
        + ("pass" if parent_exits else "time.sleep(60)")
    )
    parent = subprocess.Popen(
        [sys.executable, "-c", parent_code],
        stdout=subprocess.PIPE, text=True, start_new_session=True,
    )
    try:
        assert parent.stdout is not None
        child_pid = int(parent.stdout.readline())
        if parent_exits:
            parent.wait(timeout=5)
        yield parent, child_pid
    finally:
        with suppress(ProcessLookupError):
            os.killpg(parent.pid, signal.SIGKILL)
        parent.wait(timeout=5)
        if parent.stdout is not None:
            parent.stdout.close()


def test_stop_cleans_up_child_after_parent_has_exited() -> None:
    with parent_with_child(parent_exits=True) as (parent, child_pid):
        assert parent.returncode == 0
        assert os.getpgid(child_pid) == parent.pid
        assert not LocalCluster.group_stopped(parent)
        LocalCluster.stop(parent)
        assert LocalCluster.group_stopped(parent)
        with pytest.raises(ProcessLookupError):
            os.killpg(parent.pid, 0)


def test_stop_kills_stubborn_child_after_parent_exits_on_sigterm() -> None:
    with parent_with_child(ignore_term=True) as (parent, child_pid):
        assert parent.poll() is None
        assert os.getpgid(child_pid) == parent.pid
        LocalCluster.stop(parent, timeout_s=1)
        assert parent.returncode == -signal.SIGTERM
        assert LocalCluster.group_stopped(parent)
        with pytest.raises(ProcessLookupError):
            os.killpg(parent.pid, 0)


def test_existing_experiment_is_not_overwritten(tmp_path: Path) -> None:
    directory = tmp_path / "existing"
    directory.mkdir()
    marker = directory / "failure-smoke.json"
    marker.write_text("previous result")
    settings = Settings(_env_file=None, output_root=tmp_path, run_name="existing")
    with pytest.raises(FileExistsError):
        TaskManagerFailure(settings).run(100, 1, 30)
    assert marker.read_text() == "previous result"


def test_cluster_cleanup_attempts_every_process_even_if_one_stop_fails() -> None:
    cluster = object.__new__(LocalCluster)
    cluster.processes = {"manager": Mock(), "worker": Mock()}
    cluster.stop = Mock(side_effect=[TimeoutError("worker"), None])
    with pytest.raises(RuntimeError, match="1 process group"):
        cluster.close()
    assert cluster.stop.call_count == 2
