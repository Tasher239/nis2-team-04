from pathlib import Path

import pytest

from flink_recovery.config import Settings
from flink_recovery.streaming.source_recovery import SourceRecoveryExperiment, prefix_bytes


def test_line_position_is_measured_in_bytes_for_utf8(tmp_path: Path) -> None:
    path = tmp_path / "input.jsonl"
    path.write_bytes('первая\nsecond\nlast\n'.encode())
    assert prefix_bytes(path, 0) == 0
    assert prefix_bytes(path, 1) == len('первая\n'.encode())
    assert prefix_bytes(path, 2) == len('первая\nsecond\n'.encode())


def test_saved_position_beyond_file_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "input.jsonl"
    path.write_text("one\n")
    with pytest.raises(ValueError, match="exceeds"):
        prefix_bytes(path, 2)


def test_directory_input_is_rejected_before_starting_flink(tmp_path: Path) -> None:
    settings = Settings(_env_file=None, input_path=tmp_path)
    with pytest.raises(ValueError, match="one uncompressed"):
        SourceRecoveryExperiment(settings).run(1)
