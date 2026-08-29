from pathlib import Path

from demo_lifecycle import run_demo


def test_demo_lifecycle_shows_successor_replay_and_durable_outcomes(tmp_path: Path):
    output = run_demo(tmp_path / "demo.db")

    assert "1. schedule: enqueued 1 initial work item" in output
    assert (
        "2. first page: exported 2 invoices; retryable failure recovered after "
        "3 target attempts; checkpoint=2; automatic successors pending=1"
    ) in output
    assert "sync_runs=1 (status=completed); sync_attempts=4 {'claimed': 2, 'exported': 2}" in output
    assert (
        "3. replay setup: manually reset checkpoint from 2 to None; "
        "processing the already-pending successor"
    ) in output
    assert (
        "4. idempotent replay: target exports unchanged at 2; checkpoint=2; "
        "automatic successors pending=1"
    ) in output
    assert "sync_runs=1 (status=completed); sync_attempts=0 {}" in output
    assert (
        "5. terminal page: inv_3 ledger_state=permanent_failure; "
        "checkpoint=3; source_exhausted=True; automatic successors pending=0"
    ) in output
    assert "sync_runs=1 (status=completed); sync_attempts=2 {'claimed': 1, 'final_failed': 1}" in output
    assert "6. reconciliation" in output
    assert "drift_type': 'missing_in_target'" in output
    assert "inv_3" in output


def test_demo_lifecycle_can_run_twice_against_the_same_database(tmp_path: Path):
    db_path = tmp_path / "demo.db"

    first_output = run_demo(db_path)
    second_output = run_demo(db_path)

    assert "retryable failure recovered after 3 target attempts" in first_output
    assert "Invoice lifecycle demonstration" in second_output
    assert "2. first page: idempotent replay made no new target exports" in second_output
    assert "retryable failure recovered after 0 target attempts" not in second_output
    assert "6. reconciliation" in second_output
