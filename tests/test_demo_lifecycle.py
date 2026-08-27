from pathlib import Path

from demo_lifecycle import run_demo


def test_demo_lifecycle_shows_all_review_phases(tmp_path: Path):
    output = run_demo(tmp_path / "demo.db")

    assert "1. schedule" in output
    assert "2. worker processing" in output
    assert "retryable failure recovered" in output
    assert "sync_runs=1 (status=completed)" in output
    assert "3. replay" in output
    assert "target exports unchanged" in output
    assert "4. second page" in output
    assert "inv_3 ledger_state=permanent_failure" in output
    assert "5. trace" in output
    assert "6. reconciliation" in output
    assert "drift_type': 'missing_in_target'" in output
    assert "inv_3" in output
