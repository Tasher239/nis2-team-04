import hashlib
import json
import os
import signal
import socket
import subprocess
import sys
import time
import traceback
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import pyflink

from flink_recovery.config import Settings
from flink_recovery.constants import NANOSECONDS_PER_SECOND, POLL_INTERVAL_S
from flink_recovery.data.jsonl import JsonLinesReader
from flink_recovery.data.run_directory import RunDirectory
from flink_recovery.domain.journal import CommandEvent
from flink_recovery.domain.metrics import JournalAnalyzer, RunPhases
from flink_recovery.domain.purchases import AggregateRecord, Purchase
from flink_recovery.domain.validation import ResultValidator
from flink_recovery.streaming.runner import CommandLog


def attempt_summary(
    rows: list[dict[str, Any]], initial_attempts: set[str]
) -> dict[str, Any]:
    before = [r for r in rows if r["attempt_id"] in initial_attempts]
    after = [r for r in rows if r["attempt_id"] not in initial_attempts]
    if not before or not after:
        raise ValueError("Expected processing attempts before and after the worker failure")
    replayed = sorted({r["event_id"] for r in before} & {r["event_id"] for r in after})
    if not replayed:
        raise ValueError("Failure did not demonstrate replay after the checkpoint")
    return {
        "attempts_before_failure": len(before),
        "attempts_after_failure": len(after),
        "replayed_events": len(replayed),
        "replayed_event_ids_sample": replayed[:20],
    }


class LocalCluster:
    def __init__(self, directory: Path, settings: Settings) -> None:
        self.directory = directory
        self.processes: dict[str, subprocess.Popen] = {}
        self.home = Path(pyflink.__file__).parent
        with socket.socket() as rest, socket.socket() as rpc:
            rest.bind(("127.0.0.1", 0))
            rpc.bind(("127.0.0.1", 0))
            rest_port, rpc_port = rest.getsockname()[1], rpc.getsockname()[1]
        self.url = f"http://127.0.0.1:{rest_port}"
        self.options = {
            "rest.address": "127.0.0.1",
            "rest.bind-address": "127.0.0.1",
            "rest.port": str(rest_port),
            "rest.bind-port": str(rest_port),
            "jobmanager.rpc.address": "127.0.0.1",
            "jobmanager.bind-host": "127.0.0.1",
            "jobmanager.rpc.port": str(rpc_port),
            "jobmanager.memory.process.size": "1024m",
            "taskmanager.host": "127.0.0.1",
            "taskmanager.bind-host": "127.0.0.1",
            "taskmanager.rpc.port": "0",
            "taskmanager.data.port": "0",
            "taskmanager.memory.process.size": "2048m",
            "taskmanager.numberOfTaskSlots": str(settings.parallelism),
            "blob.server.port": "0",
            "heartbeat.interval": "1000ms",
            "heartbeat.timeout": "5000ms",
            "restart-strategy.type": "fixed-delay",
            "restart-strategy.fixed-delay.attempts": "1",
            "restart-strategy.fixed-delay.delay": "1s",
        }
        self.env = os.environ.copy()
        java_home = self.env.get("JAVA_HOME")
        if not java_home and sys.platform == "darwin":
            java_home = subprocess.check_output(
                ["/usr/libexec/java_home", "-v", "17"], text=True
            ).strip()
        if not java_home:
            raise ValueError("Set JAVA_HOME to JDK 17")
        self.java_version = subprocess.run(
            [str(Path(java_home) / "bin/java"), "-version"],
            capture_output=True, text=True, check=True,
        ).stderr.strip()
        log_dir = directory / "logs"
        log_dir.mkdir()
        self.env.update({
            "JAVA_HOME": java_home,
            "FLINK_HOME": str(self.home),
            "FLINK_LOG_DIR": str(log_dir),
            "PYTHONPATH": str(Path(__file__).resolve().parents[2]),
            "PYFLINK_CLIENT_EXECUTABLE": sys.executable,
        })
        for key, value in settings.model_dump(mode="json").items():
            if value is not None:
                self.env[key.upper()] = str(value)

    def start(self, name: str, command: list[str]) -> subprocess.Popen:
        with (self.directory / f"{name}.log").open("wb") as stream:
            process = subprocess.Popen(
                command, env=self.env, stdout=stream, stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        self.processes[name] = process
        return process

    def component(self, name: str, script: str) -> subprocess.Popen:
        return self.start(name, [
            str(self.home / "bin" / script), "start-foreground",
            *(arg for key, value in self.options.items() for arg in ("-D", f"{key}={value}")),
        ])

    @staticmethod
    def group_stopped(process: subprocess.Popen) -> bool:
        process.poll()
        try:
            os.killpg(process.pid, 0)
        except ProcessLookupError:
            return True
        except PermissionError:
            return False
        return False

    @staticmethod
    def stop(
        process: subprocess.Popen, *, kill: bool = False, timeout_s: float = 10
    ) -> None:
        for sig in ((signal.SIGKILL,) if kill else (signal.SIGTERM, signal.SIGKILL)):
            try:
                os.killpg(process.pid, sig)
            except ProcessLookupError:
                process.wait(timeout=timeout_s)
                return
            deadline = time.monotonic() + timeout_s
            while not LocalCluster.group_stopped(process):
                if time.monotonic() >= deadline:
                    break
                time.sleep(POLL_INTERVAL_S)
            else:
                return
        raise TimeoutError(f"Process group {process.pid} did not stop")

    def close(self) -> None:
        errors = []
        for process in reversed(list(self.processes.values())):
            try:
                self.stop(process)
            except Exception as error:
                errors.append(error)
        if errors:
            raise RuntimeError(f"Failed to stop {len(errors)} process group(s)") from errors[0]

    def request(self, path: str, body: dict | None = None) -> dict[str, Any]:
        request = Request(
            self.url + path,
            data=json.dumps(body).encode() if body is not None else None,
            headers={"Content-Type": "application/json"},
        )
        with urlopen(request, timeout=5) as response:
            return json.load(response)

    def wait(self, predicate, description: str, timeout_s: float):
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            manager = self.processes.get("jobmanager")
            if manager is not None and manager.poll() is not None:
                raise RuntimeError("JobManager exited; inspect jobmanager.log")
            try:
                result = predicate()
                if result:
                    return result
            except HTTPError as error:
                if error.code not in (404, 503):
                    raise
            except URLError:
                pass
            time.sleep(POLL_INTERVAL_S)
        raise TimeoutError(f"Timed out waiting for {description}")


class TaskManagerFailure:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.directory = RunDirectory(settings.output_path.absolute())
        self.log = CommandLog(self.directory)

    def run(self, events_after_checkpoint: int, event_delay_ms: float, timeout_s: float) -> dict:
        if self.directory.exists():
            raise FileExistsError("Output directory exists; choose a new RUN_NAME")
        if not self.settings.input_path.is_file():
            raise FileNotFoundError(self.settings.input_path)
        self.directory.create()
        settings = self.settings.model_copy(update={
            "input_path": self.settings.input_path.absolute(),
            "output_root": self.settings.output_root.absolute(),
            "checkpoint_path": self.directory.path / "checkpoints",
            # The checkpoint is triggered explicitly, so it cannot advance before the failure.
            "checkpoint_interval_ms": 3_600_000,
            "attempt_path": self.directory.path / "attempts",
            "event_delay_ms": event_delay_ms,
        })
        cluster = None
        try:
            cluster = LocalCluster(self.directory.path, settings)
            report = self._experiment(cluster, settings, events_after_checkpoint, timeout_s)
        except BaseException as error:
            failure = traceback.format_exc()
            if cluster is not None:
                try:
                    cluster.close()
                except Exception as cleanup_error:
                    failure += "\nCleanup also failed:\n" + traceback.format_exc()
                    error.add_note(f"Cluster cleanup also failed: {cleanup_error}")
            self.directory.write_failure(failure)
            raise
        try:
            cluster.close()
        except Exception:
            self.directory.write_failure("Cluster cleanup failed:\n" + traceback.format_exc())
            raise
        report["processes_stopped"] = all(
            cluster.group_stopped(p) for p in cluster.processes.values()
        )
        (self.directory.path / "failure-smoke.json").write_text(json.dumps(report, indent=2) + "\n")
        return report

    def _experiment(
        self, cluster: LocalCluster, settings: Settings, extra_events: int, timeout_s: float
    ) -> dict:
        def wait(predicate, description):
            return cluster.wait(predicate, description, timeout_s)

        manager = cluster.component("jobmanager", "jobmanager.sh")
        wait(lambda: cluster.request("/overview"), "JobManager")
        worker = cluster.component("taskmanager-before", "taskmanager.sh")
        wait(lambda: cluster.request("/taskmanagers")["taskmanagers"], "TaskManager")
        initial_worker = cluster.request("/taskmanagers")["taskmanagers"][0]["id"]
        entry = Path(__file__).resolve().parents[1] / "__main__.py"
        self.log.record(CommandEvent.EXECUTE_REQUESTED)
        client = cluster.start("submit", [
            str(cluster.home / "bin" / "flink"), "run", "--detached",
            *(f"-D{key}={value}" for key, value in cluster.options.items()),
            "-py", str(entry), "-pyexec", sys.executable, "-pyclientexec", sys.executable,
            "submit",
        ])
        client.wait(timeout=timeout_s)
        if client.returncode:
            raise RuntimeError("Submission failed; inspect submit.log")
        jobs = cluster.request("/jobs/overview")["jobs"]
        if len(jobs) != 1:
            raise RuntimeError(f"Expected one job, got {len(jobs)}")
        job_id = jobs[0]["jid"]

        def status():
            state = cluster.request(f"/jobs/{job_id}")["state"]
            if state in {"FAILED", "CANCELED", "SUSPENDED"}:
                raise RuntimeError(f"Job is {state}; inspect Flink logs")
            return state

        def attempts_ready(minimum: int):
            if status() == "FINISHED":
                raise RuntimeError("Input ended before failure; increase input or event delay")
            rows = self.directory.attempts()
            return rows if len(rows) >= minimum else None

        wait(lambda: status() == "RUNNING", "running job")
        wait(lambda: attempts_ready(settings.user_count), "initial state")
        trigger = cluster.request(f"/jobs/{job_id}/checkpoints", {"checkpointType": "CONFIGURED"})
        self.log.record(
            CommandEvent.CHECKPOINT_REQUESTED, job_id=job_id, trigger_id=trigger["request-id"]
        )

        def completed_checkpoint():
            status()
            return cluster.request(f"/jobs/{job_id}/checkpoints")["latest"].get("completed")

        checkpoint = wait(completed_checkpoint, "completed checkpoint")
        self.log.record(CommandEvent.CHECKPOINT_COMPLETED, checkpoint_id=checkpoint["id"])
        baseline = len(self.directory.attempts())
        wait(lambda: attempts_ready(baseline + extra_events), "post-checkpoint events")
        failure = self.log.record(
            CommandEvent.TASKMANAGER_KILL_REQUESTED, pid=worker.pid, worker_id=initial_worker
        )
        cluster.stop(worker, kill=True)
        # Include every attempt created by the original worker, including a subtask
        # that began after the last poll. The replacement has not been started yet.
        initial_attempts = {row["attempt_id"] for row in self.directory.attempts()}
        if manager.poll() is not None:
            raise RuntimeError("JobManager did not survive the worker failure")
        wait(
            lambda: all(t["id"] != initial_worker
                        for t in cluster.request("/taskmanagers")["taskmanagers"]),
            "failed TaskManager removal",
        )
        self.log.record(CommandEvent.RESTORE_REQUESTED)
        restored_worker = cluster.component("taskmanager-after", "taskmanager.sh")
        wait(lambda: cluster.request("/taskmanagers")["taskmanagers"], "replacement TaskManager")
        final_worker = cluster.request("/taskmanagers")["taskmanagers"][0]["id"]
        if final_worker == initial_worker:
            raise RuntimeError("TaskManager identity did not change")
        wait(lambda: status() == "FINISHED", "job completion after recovery")
        self.log.record(CommandEvent.JOB_FINISHED, job_id=job_id)
        restored = cluster.request(f"/jobs/{job_id}/checkpoints")["latest"].get("restored")
        if not restored or restored["id"] != checkpoint["id"]:
            raise RuntimeError("Job did not restore from the checkpoint recorded before failure")
        summary = attempt_summary(self.directory.attempts(), initial_attempts)
        phases = RunPhases.from_journal(self.directory.journal(attempts=True))
        metrics = JournalAnalyzer.from_phases(phases)
        events = JsonLinesReader(settings.input_path).models(Purchase)
        output = self.directory.records(AggregateRecord)
        validation = ResultValidator().validate(events, output)
        return {
            "ok": validation.ok,
            "job_id": job_id,
            "job_state": status(),
            "input_events": len(events),
            "input_sha256": hashlib.sha256(settings.input_path.read_bytes()).hexdigest(),
            "parameters": settings.model_dump(mode="json"),
            "flink_configuration": cluster.options,
            "java": cluster.java_version,
            "checkpoint": checkpoint,
            "restored_checkpoint": restored,
            "jobmanager_pid": manager.pid,
            "failed_taskmanager_pid": worker.pid,
            "failed_taskmanager_returncode": worker.returncode,
            "replacement_taskmanager_pid": restored_worker.pid,
            "initial_taskmanager_id": initial_worker,
            "replacement_taskmanager_id": final_worker,
            **summary,
            "metrics": metrics.model_dump(),
            "failure_to_first_event_s": (
                phases.window_start_ns - failure.time_ns
            ) / NANOSECONDS_PER_SECOND,
            "committed_events": len(output),
            "check": validation.model_dump(),
        }
