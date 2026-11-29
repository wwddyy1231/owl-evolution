"""End-to-end crash recovery tests using forcibly terminated Windows processes."""

from __future__ import annotations

import json
import os
from pathlib import Path
import queue
import subprocess
import sys
import threading
import time

import pytest


ROOT = Path(__file__).resolve().parents[3]
CHILD = Path(__file__).with_name("process_crash_fixture.py")


def _environment(temp_directory: Path) -> dict[str, str]:
    environment = os.environ.copy()
    existing = environment.get("PYTHONPATH")
    environment["PYTHONPATH"] = (
        str(ROOT) if not existing else str(ROOT) + os.pathsep + existing
    )
    environment["PYTHONUNBUFFERED"] = "1"
    environment["CAMEL_MODEL_LOG_ENABLED"] = "False"
    environment["CAMEL_LOG_DIR"] = str(temp_directory / "camel-logs")
    return environment


def _start_and_kill(
    mode: str,
    database: Path,
    marker: Path,
) -> dict[str, object]:
    process = subprocess.Popen(
        [
            sys.executable,
            str(CHILD),
            f"setup_{mode}",
            str(database),
            str(marker),
        ],
        cwd=ROOT,
        env=_environment(database.parent),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    output_lines: queue.Queue[str | None] = queue.Queue()

    def collect_stdout() -> None:
        for output_line in process.stdout:
            output_lines.put(output_line)
        output_lines.put(None)

    reader = threading.Thread(target=collect_stdout, daemon=True)
    reader.start()
    try:
        deadline = time.monotonic() + 30
        ready = None
        observed_lines = []
        while ready is None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                process.kill()
                process.wait(timeout=20)
                pytest.fail(
                    "crash fixture did not reach its barrier within 30 seconds"
                )
            try:
                line = output_lines.get(timeout=remaining)
            except queue.Empty:
                process.kill()
                process.wait(timeout=20)
                pytest.fail(
                    "crash fixture did not reach its barrier within 30 seconds"
                )
            if line is None:
                stderr = process.stderr.read()
                pytest.fail(
                    f"crash fixture exited before its barrier "
                    f"(code={process.returncode})\n"
                    f"{''.join(observed_lines)}\n{stderr}"
                )
            observed_lines.append(line)
            try:
                ready = json.loads(line)
            except ValueError:
                continue

        # Popen.kill maps to TerminateProcess on Windows; no child cleanup runs.
        process.kill()
        process.wait(timeout=20)
        reader.join(timeout=20)
        assert process.returncode not in (None, 0)
        assert process.poll() is not None
        return ready
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=20)
        if process.stdin is not None:
            process.stdin.close()
        if process.stdout is not None:
            process.stdout.close()
        if process.stderr is not None:
            process.stderr.close()


def _run_recovery(
    mode: str,
    database: Path,
    ready: dict[str, object],
    marker: Path,
) -> dict[str, object]:
    completed = subprocess.run(
        [
            sys.executable,
            str(CHILD),
            mode,
            str(database),
            str(ready["run_id"]),
            str(ready["durable_task_id"]),
            str(ready["attempt_id"]),
            str(ready.get("tool_execution_id") or ""),
            str(marker),
        ],
        cwd=ROOT,
        env=_environment(database.parent),
        capture_output=True,
        text=True,
        timeout=45,
        check=False,
    )
    assert completed.returncode == 0, (
        f"{mode} recovery process failed ({completed.returncode})\n"
        f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
    )
    lines = [line for line in completed.stdout.splitlines() if line.strip()]
    assert lines, f"{mode} recovery process produced no state report"
    return json.loads(lines[-1])


def _assert_sqlite_sidecars_are_unlocked(database: Path) -> None:
    for suffix in ("-wal", "-shm"):
        sidecar = Path(str(database) + suffix)
        if sidecar.exists():
            assert sidecar.stat().st_size == 0


def test_real_process_crash_after_cp2_before_dispatch(tmp_path: Path) -> None:
    database = tmp_path / "cp2-before-dispatch.sqlite"
    marker = tmp_path / "unused-marker.txt"
    ready = _start_and_kill("a", database, marker)

    assert ready["stage"] == "AFTER_CP2_BEFORE_DISPATCH"
    recovered = _run_recovery("recover_a", database, ready, marker)
    before = recovered["before_resume"]
    after = recovered["after_resume"]
    assert before["task_status"] == "UNKNOWN"
    assert before["attempt_status"] == "UNKNOWN"
    assert before["attempt_id"] == ready["attempt_id"]
    assert after["task_status"] == "READY"
    assert after["attempt_status"] == "UNKNOWN"
    assert after["attempt_id"] == ready["attempt_id"]
    assert after["attempt_count"] == 1
    assert recovered["ready_task_count"] == 1
    assert after["approvals"][0]["status"] == "APPROVED"
    _assert_sqlite_sidecars_are_unlocked(database)


def test_real_process_crash_during_worker_execution_stays_unknown(
    tmp_path: Path,
) -> None:
    database = tmp_path / "worker-running.sqlite"
    marker = tmp_path / "unused-marker.txt"
    ready = _start_and_kill("b", database, marker)

    assert ready["stage"] == "WORKER_RUNNING"
    recovered = _run_recovery("recover_b", database, ready, marker)
    state = recovered["state"]
    assert state["task_status"] == "UNKNOWN"
    assert state["attempt_status"] == "UNKNOWN"
    assert state["attempt_id"] == ready["attempt_id"]
    assert recovered["active_attempt_count"] == 0
    assert state["attempt_count"] == 1
    assert recovered["ready_task_count"] == 0
    assert recovered["pending_approval_count"] >= 1
    _assert_sqlite_sidecars_are_unlocked(database)


def test_real_process_tool_success_before_cp3_is_not_repeated(
    tmp_path: Path,
) -> None:
    database = tmp_path / "tool-before-cp3.sqlite"
    marker = tmp_path / "local-operation-marker.txt"
    ready = _start_and_kill("c", database, marker)

    assert ready["stage"] == "TOOL_SUCCEEDED_BEFORE_CP3"
    recovered = _run_recovery("recover_c", database, ready, marker)
    state = recovered["state"]
    assert state["task_status"] == "UNKNOWN"
    assert state["attempt_status"] == "UNKNOWN"
    assert state["attempt_id"] == ready["attempt_id"]
    assert state["tool_status"] == "SUCCEEDED"
    assert state["tool_result_hash"] == ready["tool_result_hash"]
    assert recovered["marker_lines"] == ["stable-marker-operation"]
    assert recovered["marker_hash"] == ready["marker_hash"]
    assert recovered["recovery_pending_approval_count"] >= 1
    _assert_sqlite_sidecars_are_unlocked(database)


def test_real_process_crash_after_cp3_reuses_committed_worker_result(
    tmp_path: Path,
) -> None:
    database = tmp_path / "after-cp3.sqlite"
    marker = tmp_path / "unused-marker.txt"
    ready = _start_and_kill("d", database, marker)

    assert ready["stage"] == "AFTER_CP3_BEFORE_CHANNEL_RETURN"
    recovered = _run_recovery("recover_d", database, ready, marker)
    state = recovered["state"]
    assert state["task_status"] == "SUCCEEDED"
    assert state["attempt_status"] == "SUCCEEDED"
    assert state["attempt_id"] == ready["attempt_id"]
    assert state["attempt_count"] == 1
    assert recovered["ready_task_count"] == 0
    assert recovered["pending_approval_count"] == 0
    _assert_sqlite_sidecars_are_unlocked(database)


def test_real_process_dispatch_ack_loss_is_unknown_and_not_replayed(
    tmp_path: Path,
) -> None:
    database = tmp_path / "dispatch-ack-loss.sqlite"
    marker = tmp_path / "unused-marker.txt"
    ready = _start_and_kill("e", database, marker)

    assert ready["stage"] == "DISPATCH_ACCEPTED_ACK_LOST"
    assert ready["channel_accepted"] is True
    assert ready["dispatch_error"] == "DurableTaskDispatchError"
    recovered = _run_recovery("recover_e", database, ready, marker)
    before = recovered["before_resume"]
    after = recovered["after_resume"]
    assert before["task_status"] == "UNKNOWN"
    assert before["attempt_status"] == "UNKNOWN"
    assert before["attempt_error_type"] == "DispatchOutcomeUnknown"
    assert before["attempt_id"] == ready["attempt_id"]
    assert after["task_status"] == "UNKNOWN"
    assert after["attempt_status"] == "UNKNOWN"
    assert after["attempt_id"] == ready["attempt_id"]
    assert after["attempt_count"] == 1
    assert after["approvals"][0]["status"] == "APPROVED"
    assert recovered["ready_task_count"] == 0
    _assert_sqlite_sidecars_are_unlocked(database)


def test_real_process_approval_survives_restart_and_reconciles_again(
    tmp_path: Path,
) -> None:
    database = tmp_path / "approval-restart.sqlite"
    reconciliations = tmp_path / "reconcile-calls.txt"
    fixture = _start_and_kill("f", database, reconciliations)

    approval_process = subprocess.Popen(
        [
            sys.executable,
            str(CHILD),
            "resolve_f",
            str(database),
            str(fixture["run_id"]),
        ],
        cwd=ROOT,
        env=_environment(database.parent),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    try:
        line = approval_process.stdout.readline()
        assert line, "approval process exited before its crash barrier"
        resolved = json.loads(line)
        assert len(resolved["resolved_approval_ids"]) >= 2
        assert all(
            approval["status"] == "APPROVED"
            and approval["resolved_by"] == "process-test-operator"
            and approval["decision_note"]
            and approval["resolved_at"]
            for approval in resolved["state"]["approvals"]
        )
        approval_process.kill()
        approval_process.communicate(timeout=20)
        assert approval_process.returncode not in (None, 0)
    finally:
        if approval_process.poll() is None:
            approval_process.kill()
            approval_process.wait(timeout=20)
        if approval_process.stdin is not None:
            approval_process.stdin.close()
        if approval_process.stdout is not None:
            approval_process.stdout.close()
        if approval_process.stderr is not None:
            approval_process.stderr.close()

    recovered = _run_recovery(
        "recover_f",
        database,
        {
            "run_id": fixture["run_id"],
            "durable_task_id": fixture["durable_task_id"],
            "attempt_id": fixture["attempt_id"],
            "tool_execution_id": fixture["tool_execution_id"],
        },
        reconciliations,
    )
    state = recovered["state"]
    assert state["run_status"] == "WAITING_APPROVAL"
    assert state["task_status"] == "UNKNOWN"
    assert state["attempt_status"] == "UNKNOWN"
    assert state["attempt_id"] == fixture["attempt_id"]
    assert state["tool_status"] == "UNKNOWN"
    assert recovered["ready_task_count"] == 0
    assert recovered["pending_approval_count"] >= 1
    assert recovered["reconcile_call_count"] == 1
    approved = [
        approval
        for approval in state["approvals"]
        if approval["status"] == "APPROVED"
    ]
    assert approved
    assert all(
        approval["resolved_by"] == "process-test-operator"
        and approval["decision_note"]
        and approval["resolved_at"]
        for approval in approved
    )
    _assert_sqlite_sidecars_are_unlocked(database)
