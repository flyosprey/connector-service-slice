import os
import subprocess
import sys
from pathlib import Path


def test_main_runs_demo_sync(tmp_path):
    """Prove the CLI entrypoint works because the exercise needs a runnable end-to-end demo."""
    repo_root = Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    env["SYNC_DB_PATH"] = str(tmp_path / "sync.db")

    result = subprocess.run(
        [sys.executable, "main.py"],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0
    assert "exported=" in result.stdout
