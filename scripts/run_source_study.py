"""Run the source-position study sequentially, with one Python/JVM process tree per case."""

import argparse
import hashlib
import importlib.metadata
import json
import os
import platform
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

from flink_recovery.data.generator import PurchaseGenerator


def memory_sample(pid: int) -> dict:
    processes = {}
    result = subprocess.run(
        ["ps", "-axo", "pid=,ppid=,rss=,comm="],
        capture_output=True, text=True, check=True,
    )
    for line in result.stdout.splitlines():
        columns = line.split(None, 3)
        if len(columns) == 4:
            child, parent, rss, command = columns
            processes[int(child)] = (int(parent), int(rss) * 1024, command)
    owned = {pid}
    pending = True
    while pending:
        children = {p for p, (parent, _, _) in processes.items() if parent in owned}
        pending = not children <= owned
        owned.update(children)
    rss = python = java = 0
    for child in owned & processes.keys():
        _, size, command = processes[child]
        rss += size
        python += size if "python" in command.lower() else 0
        java += size if Path(command).name == "java" else 0
    return {"rss_bytes": rss, "python_rss_bytes": python, "java_rss_bytes": java}


def group_alive(group: int) -> bool:
    listing = subprocess.check_output(["ps", "-axo", "pgid=,stat="], text=True)
    return any(
        int(columns[0]) == group and not columns[1].startswith("Z")
        for line in listing.splitlines() if len(columns := line.split()) == 2
    )


def stop_group(process: subprocess.Popen) -> None:
    for sig in (signal.SIGTERM, signal.SIGKILL):
        if not group_alive(process.pid):
            break
        signal_error = None
        try:
            os.killpg(process.pid, sig)
        except (ProcessLookupError, PermissionError) as error:
            signal_error = error
        deadline = time.monotonic() + 10
        while group_alive(process.pid) and time.monotonic() < deadline:
            process.poll()
            time.sleep(0.1)
        if signal_error is not None and group_alive(process.pid):
            raise signal_error
    process.wait(timeout=10)
    if group_alive(process.pid):
        raise RuntimeError(f"Process group {process.pid} is still running")


def measure(command: list[str], env: dict, directory: Path, timeout_s: float) -> None:
    directory.mkdir(parents=True, exist_ok=False)
    start = time.monotonic()
    peak = {"rss_bytes": 0, "python_rss_bytes": 0, "java_rss_bytes": 0}
    with (directory / "console.log").open("w") as log, \
            (directory / "resources.jsonl").open("w") as samples:
        process = subprocess.Popen(
            command, env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
        )
        try:
            while process.poll() is None:
                sample = memory_sample(process.pid)
                for key in peak:
                    peak[key] = max(peak[key], sample[key])
                samples.write(json.dumps({"elapsed_s": time.monotonic() - start, **sample}) + "\n")
                samples.flush()
                if time.monotonic() - start > timeout_s:
                    raise TimeoutError(f"Experiment exceeded {timeout_s} seconds")
                time.sleep(0.5)
        finally:
            cleanup_ok = False
            try:
                stop_group(process)
                cleanup_ok = True
            finally:
                (directory / "resources.json").write_text(json.dumps({
                    "wall_s": time.monotonic() - start,
                    "pid": process.pid,
                    "returncode": process.returncode,
                    "cleanup_ok": cleanup_ok,
                    "peak_sampled": peak,
                    "sampling_interval_s": 0.5,
                    "command": command,
                }, indent=2) + "\n")
    if process.returncode:
        raise RuntimeError(f"Experiment failed; see {directory / 'console.log'}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--events", type=int, default=1_000_000)
    parser.add_argument("--users", type=int, nargs="+", default=[1000, 10_000, 100_000])
    parser.add_argument("--positions", type=float, nargs="+", default=[0.15, 0.4, 0.7])
    parser.add_argument("--state-progress", type=float, default=0.4)
    parser.add_argument("--line-bytes", type=int, default=80)
    parser.add_argument("--delay-ms", type=float, default=0)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--timeout-s", type=float, default=600)
    args = parser.parse_args()
    if args.events < 1 or args.repeats < 1 or args.delay_ms < 0:
        parser.error("events/repeats must be positive and delay must be nonnegative")
    if any(n < 1 or args.events % n for n in args.users):
        parser.error("events must be divisible by each positive user count")
    if any(not 0 < p < 1 for p in [*args.positions, args.state_progress]):
        parser.error("progress fractions must be between zero and one")
    root = args.root.resolve()
    if root.exists() and not args.resume:
        parser.error("root already exists; choose a fresh directory or --resume")
    root.mkdir(parents=True, exist_ok=args.resume)
    env = os.environ.copy()
    if not env.get("JAVA_HOME") and sys.platform == "darwin":
        env["JAVA_HOME"] = subprocess.check_output(
            ["/usr/libexec/java_home", "-v", "17"], text=True,
        ).strip()
    env["PATH"] = str(Path(env["JAVA_HOME"]) / "bin") + os.pathsep + env["PATH"]
    java = subprocess.run(["java", "-version"], env=env, capture_output=True, text=True, check=True)
    cases = sorted({
        (args.users[0], int(args.events * p)) for p in args.positions
    } | {(n, int(args.events * args.state_progress)) for n in args.users})
    if any(target < users or target >= args.events for users, target in cases):
        parser.error("each stop target must cover all users and leave input after restore")
    if args.resume:
        manifest = json.loads((root / "manifest.json").read_text())
        expected = {
            "events": args.events, "users": args.users, "cases": [list(c) for c in cases],
            "repeats": args.repeats, "delay_ms": args.delay_ms, "line_bytes": args.line_bytes,
            "state_progress": args.state_progress, "positions": args.positions,
        }
        if any(manifest[key] != value for key, value in expected.items()):
            parser.error("resume requires the same parameters as the existing manifest")
    for users in ([] if args.resume else args.users):
        # JSON permits trailing spaces. Equal-width lines control both rows and byte progress.
        with (root / f"input-{users}.jsonl").open("w", encoding="utf-8", newline="\n") as stream:
            for event in PurchaseGenerator(users, args.events // users).events():
                line = json.dumps(event.model_dump())
                if len(line) + 1 > args.line_bytes:
                    parser.error("line-bytes is too small for this input")
                stream.write(line.ljust(args.line_bytes - 1) + "\n")
    manifest = {
        "platform": platform.platform(), "python": sys.version, "java": java.stderr.strip(),
        "packages": {name: importlib.metadata.version(name) for name in (
            "apache-flink", "pydantic", "pydantic-settings", "typer",
        )},
        "uv_lock_sha256": hashlib.sha256(Path("uv.lock").read_bytes()).hexdigest(),
        "events": args.events, "users": args.users, "positions": args.positions,
        "state_progress": args.state_progress, "delay_ms": args.delay_ms,
        "line_bytes": args.line_bytes,
        "repeats": args.repeats, "cases": cases,
    }
    if not args.resume:
        (root / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    for repeat in range(1, args.repeats + 1):
        ordered = cases if repeat % 2 else list(reversed(cases))
        for users, target in ordered:
            name = f"n{users}-at{target}-r{repeat}"
            directory = root / "measurements" / name
            report = root / "runs" / name / "source-recovery.json"
            resources = directory / "resources.json"
            completed = json.loads(resources.read_text()) if resources.exists() else {}
            if (
                args.resume and report.exists() and completed.get("returncode") == 0
                and completed.get("cleanup_ok", True)
            ):
                print(f"Keeping completed {name}", flush=True)
                continue
            if directory.exists() or report.parent.exists():
                preserved = root / "interrupted" / f"{name}-{time.time_ns()}"
                preserved.mkdir(parents=True)
                for path in (directory, report.parent):
                    if path.exists():
                        shutil.move(str(path), str(preserved / path.parent.name))
            print(f"Starting {name}", flush=True)
            child_env = {**env,
                "INPUT_PATH": str(root / f"input-{users}.jsonl"),
                "OUTPUT_ROOT": str(root / "runs"), "RUN_NAME": name,
                "CHECKPOINT_PATH": str(root / "checkpoints" / name),
                "CHECKPOINT_INTERVAL_MS": "1000", "PARALLELISM": "2",
                "EVENT_DELAY_MS": str(args.delay_ms), "ATTEMPT_PATH": "",
            }
            child_env.pop("ATTEMPT_PATH")
            command = [sys.executable, "-m", "flink_recovery", "source-smoke",
                       "--stop-after-events", str(target), "--timeout-s", str(args.timeout_s)]
            measure(command, child_env, root / "measurements" / name, args.timeout_s)
            print(f"Finished {name}", flush=True)


if __name__ == "__main__":
    main()
