import json
import os
import runpy
import signal
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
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


@pytest.mark.parametrize("disappears", [True, False], ids=["exiting", "still-running"])
def test_permission_error_waits_for_group_exit(
    monkeypatch: pytest.MonkeyPatch, disappears: bool
) -> None:
    helpers = runpy.run_path(str(SCRIPT))
    process = Mock(pid=123, returncode=0)
    state = {"alive": True, "elapsed": 0.0}

    def sleep(seconds: float) -> None:
        state["elapsed"] += seconds
        if disappears:
            state["alive"] = False

    globals_ = helpers["stop_group"].__globals__
    globals_["group_alive"] = lambda group: state["alive"]
    globals_["time"] = SimpleNamespace(monotonic=lambda: state["elapsed"], sleep=sleep)
    send_signal = Mock(side_effect=PermissionError("group signal denied"))
    monkeypatch.setattr(os, "killpg", send_signal)

    if disappears:
        helpers["stop_group"](process)
        process.wait.assert_called_once()
    else:
        with pytest.raises(PermissionError, match="group signal denied"):
            helpers["stop_group"](process)
    assert 0 < state["elapsed"] <= 10.2
    send_signal.assert_called_once_with(process.pid, signal.SIGTERM)


def test_measurements_survive_cleanup_failure(tmp_path: Path) -> None:
    helpers = runpy.run_path(str(SCRIPT))
    cleanup = Mock(side_effect=PermissionError("cleanup"))
    helpers["measure"].__globals__["stop_group"] = cleanup
    directory = tmp_path / "measurement"
    with pytest.raises(PermissionError, match="cleanup"):
        helpers["measure"](
            [sys.executable, "-c", "pass"], os.environ.copy(), directory, 10,
        )
    report = json.loads((directory / "resources.json").read_text())
    assert report["pid"] == cleanup.call_args.args[0].pid
    assert report["returncode"] == 0
    assert report["cleanup_ok"] is False
    assert report["wall_s"] > 0
