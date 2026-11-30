import json
import os
import runpy
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

SCRIPT = Path(__file__).parents[2] / "scripts/run_source_study.py"


def test_finished_process_group_is_not_signalled(monkeypatch: pytest.MonkeyPatch) -> None:
    helpers = runpy.run_path(str(SCRIPT))
    process = subprocess.Popen([sys.executable, "-c", "pass"], start_new_session=True)
    process.wait()
    signal = Mock(side_effect=AssertionError("Finished process must not be signalled"))
    monkeypatch.setattr(os, "killpg", signal)
    helpers["stop_group"](process)
    signal.assert_not_called()


def test_measurements_survive_cleanup_failure(tmp_path: Path) -> None:
    helpers = runpy.run_path(str(SCRIPT))
    helpers["measure"].__globals__["stop_group"] = Mock(side_effect=PermissionError("cleanup"))
    directory = tmp_path / "measurement"
    with pytest.raises(PermissionError, match="cleanup"):
        helpers["measure"](
            [sys.executable, "-c", "pass"], os.environ.copy(), directory, 10,
        )
    report = json.loads((directory / "resources.json").read_text())
    assert report["returncode"] == 0
    assert report["cleanup_ok"] is False
    assert report["wall_s"] > 0
