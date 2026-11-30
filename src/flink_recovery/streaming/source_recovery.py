"""Inspect the actual text-file reader position in a canonical Flink 2.3 savepoint."""

import json
import time
from pathlib import Path

from pyflink.java_gateway import get_gateway

from flink_recovery.config import Settings
from flink_recovery.constants import SOURCE_UID, TOTALS_UID
from flink_recovery.data.jsonl import JsonLinesReader
from flink_recovery.data.run_directory import RunDirectory, portable_path
from flink_recovery.domain.journal import CommandEvent
from flink_recovery.streaming.smoke import RecoverySmoke


def prefix_bytes(path: Path, lines: int) -> int:
    """Map a logical line position to a byte position, without guessing a seek offset."""
    with path.open("rb") as stream:
        for _ in range(lines):
            if not stream.readline():
                raise ValueError("Saved reader position exceeds the input")
        return stream.tell()


def inspect_savepoint(path: Path) -> tuple[dict, list]:
    """Use Flink's own state backend and split serializer, including state compression."""
    jvm = get_gateway().jvm
    loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    stream = jvm.java.io.DataInputStream(jvm.java.io.FileInputStream(str(path / "_metadata")))
    try:
        metadata = jvm.org.apache.flink.runtime.checkpoint.Checkpoints.loadCheckpointMetadata(
            stream, loader, path.as_uri()
        )
    finally:
        stream.close()
    operators = {}
    splits = []
    for operator in metadata.getOperatorStates().toArray():
        uid = operator.getOperatorUid().orElse(str(operator.getOperatorID()))
        operators[uid] = {
            "total_handle_bytes": operator.getStateSize(),
            "managed_keyed_bytes": sum(
                handle.getStateSize()
                for state in operator.getStates().toArray()
                for handle in state.getManagedKeyedState().asList()
            ),
        }
        if uid != SOURCE_UID:
            continue
        for state in operator.getStates().toArray():
            backend = jvm.org.apache.flink.runtime.state.DefaultOperatorStateBackendBuilder(
                loader, jvm.org.apache.flink.api.common.ExecutionConfig(), False,
                state.getManagedOperatorState(), jvm.org.apache.flink.core.fs.CloseableRegistry(),
            ).build()
            try:
                descriptor = jvm.org.apache.flink.api.common.state.ListStateDescriptor(
                    "SourceReaderState",
                    jvm.org.apache.flink.api.common.typeutils.base.array
                    .BytePrimitiveArraySerializer.INSTANCE,
                )
                for serialized in backend.getListState(descriptor).get():
                    split = (
                        jvm.org.apache.flink.core.io.SimpleVersionedSerialization
                        .readVersionAndDeSerialize(
                            jvm.org.apache.flink.connector.file.src
                            .FileSourceSplitSerializer.INSTANCE,
                            serialized,
                        )
                    )
                    splits.append(split)
            finally:
                backend.close()
                backend.dispose()
    if SOURCE_UID not in operators or TOTALS_UID not in operators:
        raise ValueError("Savepoint does not contain the expected source and totals operators")
    return operators, splits


def probe_text_reader(split, repeats: int = 3) -> list[float]:
    """Warm-cache diagnostic of reopening and skipping, outside the measured job run."""
    jvm = get_gateway().jvm
    adapter = jvm.org.apache.flink.connector.file.src.impl.StreamFormatAdapter(
        jvm.org.apache.flink.connector.file.src.reader.TextLineInputFormat()
    )
    samples = []
    for _ in range(repeats):
        start = time.perf_counter()
        reader = adapter.restoreReader(jvm.org.apache.flink.configuration.Configuration(), split)
        samples.append(time.perf_counter() - start)
        reader.close()
    return samples


class SourceRecoveryExperiment:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def run(self, stop_after_events: int, timeout_s: float = 300) -> dict:
        settings = self._settings
        if not settings.input_path.is_file():
            raise ValueError("Source experiment requires one uncompressed JSONL file")
        report = RecoverySmoke(settings).run(
            settings.parallelism, 1, stop_after_events, timeout_s
        )
        directory = RunDirectory(settings.output_path)
        operators, splits = inspect_savepoint(Path(report.savepoint.savepoint_path).resolve())
        if len(splits) != 1:
            raise ValueError("Expected one unfinished source split; use an earlier stop target")
        split = splits[0]
        position = split.getReaderPosition().orElse(None)
        if position is None or position.getOffset() != -1 or split.offset() != 0:
            raise ValueError("Expected TextLineInputFormat position (-1, skipped line count)")
        lines = position.getRecordsAfterOffset()
        restart_ns = next(
            c.time_ns for c in directory.commands() if c.event == CommandEvent.RESTORE_REQUESTED
        )
        before_ids = set()
        first_after = None
        for part in directory.part_files():
            for line in JsonLinesReader(part).lines():
                row = json.loads(line)
                if row["processed_at_ns"] < restart_ns:
                    before_ids.add(row["event_id"])
                elif first_after is None or row["processed_at_ns"] < first_after["processed_at_ns"]:
                    first_after = row
        # For generator input event_id equals the one-based line number. Check every ID.
        prefix_matches = before_ids == set(range(1, lines + 1))
        if not report.check.ok or not prefix_matches or lines >= report.input_events:
            raise ValueError("Saved source position and validated processed prefix do not agree")
        result = {
            "run_name": settings.run_name,
            "input_path": portable_path(settings.input_path),
            "input_sha256": report.input_sha256,
            "input_events": report.input_events,
            "input_bytes": settings.input_path.stat().st_size,
            "users": report.users_before_restore,
            "parallelism": settings.parallelism,
            "event_delay_ms": settings.event_delay_ms,
            "checkpoint_interval_ms": settings.checkpoint_interval_ms,
            "requested_stop_events": stop_after_events,
            "source_position": {
                "split_id": split.splitId(),
                "split_offset": split.offset(),
                "split_length": split.length(),
                "checkpoint_offset": position.getOffset(),
                "records_after_offset": lines,
                "logical_prefix_bytes": prefix_bytes(settings.input_path, lines),
                "fraction": lines / report.input_events,
                "matches_processed_prefix": prefix_matches,
            },
            "savepoint_bytes": report.savepoint.savepoint_bytes,
            "operators": operators,
            "first_after_restore": first_after,
            "restore_requested_ns": restart_ns,
            "recovery_s": report.metrics.recovery_s,
            "pause_s": report.metrics.pause_s,
            "restored_net_runtime_ms": report.restored_run.net_runtime_ms,
            "reader_reopen_skip_probe_s": probe_text_reader(split),
            "check": report.check.model_dump(),
        }
        (directory.path / "source-recovery.json").write_text(json.dumps(result, indent=2) + "\n")
        return result
