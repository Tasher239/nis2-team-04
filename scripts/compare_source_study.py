"""Verify source-study conditions and summarize locally saved reports."""

import argparse
import hashlib
import json
from pathlib import Path
from statistics import median

from flink_recovery.constants import TOTALS_UID
from flink_recovery.data.jsonl import JsonLinesReader
from flink_recovery.data.run_directory import RunDirectory
from flink_recovery.domain.purchases import AggregateRecord, Purchase
from flink_recovery.domain.validation import ResultValidator


def summarize(root: Path, *, full_check: bool = False) -> dict:
    manifest = json.loads((root / "manifest.json").read_text())
    rows = []
    for users, target in manifest["cases"]:
        for repeat in range(1, manifest["repeats"] + 1):
            name = f"n{users}-at{target}-r{repeat}"
            directory = root / "runs" / name
            report = json.loads((directory / "source-recovery.json").read_text())
            resources = json.loads((root / "measurements" / name / "resources.json").read_text())
            position = report["source_position"]
            if (
                not report["check"]["ok"] or resources["returncode"] != 0
                or not resources.get("cleanup_ok", True)
            ):
                raise ValueError(f"Failed run: {name}")
            if report["users"] != users or not position["matches_processed_prefix"]:
                raise ValueError(f"State is not fully populated or prefix mismatch: {name}")
            if report["input_events"] != manifest["events"] or report["parallelism"] != 2:
                raise ValueError(f"Different workload or parallelism: {name}")
            if report["checkpoint_interval_ms"] != 1000:
                raise ValueError(f"Different checkpoint interval: {name}")
            if report["event_delay_ms"] != manifest["delay_ms"]:
                raise ValueError(f"Different processing delay: {name}")
            expected_bytes = manifest["events"] * manifest["line_bytes"]
            if report["input_bytes"] != expected_bytes:
                raise ValueError(f"Input byte lengths differ: {name}")
            if position["logical_prefix_bytes"] != (
                position["records_after_offset"] * manifest["line_bytes"]
            ):
                raise ValueError(f"Reader progress differs in rows and bytes: {name}")
            if full_check:
                input_path = root / f"input-{users}.jsonl"
                if hashlib.sha256(input_path.read_bytes()).hexdigest() != report["input_sha256"]:
                    raise ValueError(f"Input hash mismatch: {name}")
                validation = ResultValidator().validate(
                    JsonLinesReader(input_path).models(Purchase),
                    RunDirectory(directory).records(AggregateRecord),
                )
                if not validation.ok:
                    raise ValueError(f"Independent output validation failed: {name}")
            rows.append({
                "run": name, "users": users, "requested_stop_events": target,
                "source_lines": position["records_after_offset"],
                "source_bytes": position["logical_prefix_bytes"],
                "source_fraction": position["fraction"],
                "savepoint_bytes": report["savepoint_bytes"],
                "keyed_state_bytes": report["operators"][TOTALS_UID]["managed_keyed_bytes"],
                "recovery_s": report["recovery_s"],
                "reader_probe_median_s": median(report["reader_reopen_skip_probe_s"]),
                "wall_s": resources["wall_s"],
                "peak_rss_bytes": resources["peak_sampled"]["rss_bytes"],
                "peak_python_rss_bytes": resources["peak_sampled"]["python_rss_bytes"],
                "peak_java_rss_bytes": resources["peak_sampled"]["java_rss_bytes"],
                "restored_net_runtime_ms": report["restored_net_runtime_ms"],
                "check_ok": True,
            })
    state_target = int(manifest["events"] * manifest["state_progress"])
    state_rows = [r for r in rows if r["requested_stop_events"] == state_target]
    spread = max(r["source_fraction"] for r in state_rows) - min(
        r["source_fraction"] for r in state_rows
    )
    # Predeclared allowance for buffers after STOP_REQUESTED: 2.5% of the whole file.
    comparable = spread <= 0.025
    fixed_rows = [r for r in rows if r["users"] == manifest["users"][0]]
    hashes = {
        json.loads(
            (root / "runs" / row["run"] / "source-recovery.json").read_text()
        )["input_sha256"]
        for row in fixed_rows
    }
    if len(hashes) != 1:
        raise ValueError("Fixed-user series used different inputs")
    if not comparable:
        raise ValueError(f"State series source progress differs by {spread:.4f}; rerun")
    return {
        "source_progress_spread": spread,
        "source_progress_tolerance": 0.025,
        "state_series_comparable": comparable,
        "full_output_rechecked": full_check,
        "runs": rows,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--full-check", action="store_true")
    args = parser.parse_args()
    print(json.dumps(summarize(args.root, full_check=args.full_check), indent=2))


if __name__ == "__main__":
    main()
