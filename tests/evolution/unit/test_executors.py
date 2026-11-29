"""Controlled subprocess execution tests using isolated temporary workspaces."""

import hashlib
import io
import subprocess
import sys

import pytest

from owl.evolution.tools import (
    ControlledSubprocessExecutor,
    ExecutionPolicyError,
    OutputLimitExceeded,
    UntrustedExecutionUnavailable,
    WorkspaceBoundaryError,
    WorkspacePolicy,
    sha256_file,
)


def test_workspace_rejects_parent_traversal_and_external_paths(tmp_path):
    workspace = WorkspacePolicy(tmp_path)

    with pytest.raises(WorkspaceBoundaryError, match="traversal"):
        workspace.resolve("subdir\\..\\outside.txt")
    with pytest.raises(WorkspaceBoundaryError, match="outside"):
        workspace.resolve(tmp_path.parent / "outside.txt")


def test_subprocess_uses_argv_and_records_input_output_hashes(tmp_path):
    workspace = WorkspacePolicy(tmp_path, trusted=True)
    executor = ControlledSubprocessExecutor(workspace)

    result = executor.run(
        (sys.executable, "-c", "print('safe')"),
        cwd=".",
    )

    assert result.exit_code == 0
    assert result.stdout in {"safe\n", "safe\r\n"}
    assert result.stderr == ""
    assert result.input_hash
    assert result.stdout_hash == hashlib.sha256(
        result.stdout.encode("utf-8")
    ).hexdigest()
    assert result.stderr_hash == hashlib.sha256(b"").hexdigest()


def test_untrusted_workspace_refuses_direct_local_subprocess(tmp_path):
    executor = ControlledSubprocessExecutor(WorkspacePolicy(tmp_path))

    with pytest.raises(UntrustedExecutionUnavailable):
        executor.run((sys.executable, "-c", "print('not sandboxed')"), cwd=".")


def test_subprocess_output_limit_is_enforced_during_capture(tmp_path):
    executor = ControlledSubprocessExecutor(
        WorkspacePolicy(tmp_path, trusted=True), max_output_bytes=32
    )

    with pytest.raises(OutputLimitExceeded):
        executor.run(
            (sys.executable, "-c", "import sys; print('x' * 1000000)"),
            cwd=".",
        )


def test_subprocess_timeout_is_enforced(tmp_path):
    executor = ControlledSubprocessExecutor(
        WorkspacePolicy(tmp_path, trusted=True), timeout_seconds=0.1
    )

    with pytest.raises(subprocess.TimeoutExpired):
        executor.run(
            (sys.executable, "-c", "import time; time.sleep(5)"),
            cwd=".",
        )


def test_high_impact_git_commands_require_approval(tmp_path):
    executor = ControlledSubprocessExecutor(
        WorkspacePolicy(tmp_path, trusted=True)
    )

    with pytest.raises(ExecutionPolicyError, match="approval"):
        executor.run(("git", "push", "origin", "main"), cwd=".")


def test_external_absolute_paths_require_approval(tmp_path):
    executor = ControlledSubprocessExecutor(
        WorkspacePolicy(tmp_path, trusted=True)
    )

    with pytest.raises(ExecutionPolicyError, match="approval"):
        executor.run(
            (sys.executable, str(tmp_path.parent / "outside.py")),
            cwd=".",
        )


def test_docker_bind_mount_outside_workspace_requires_approval(tmp_path):
    executor = ControlledSubprocessExecutor(
        WorkspacePolicy(tmp_path, trusted=True)
    )
    external_path = tmp_path.parent / "outside"

    with pytest.raises(ExecutionPolicyError, match="approval"):
        executor.run(
            (
                "docker",
                "run",
                "--mount",
                f"type=bind,source={external_path},target=/outside",
            ),
            cwd=".",
        )


def test_untrusted_execution_requires_docker_and_is_non_root(
    tmp_path, monkeypatch
):
    workspace = WorkspacePolicy(tmp_path, trusted=False)
    executor = ControlledSubprocessExecutor(workspace)
    captured = {}

    class FakeProcess:
        stdout = io.BytesIO()
        stderr = io.BytesIO()

        def wait(self, timeout=None):
            return 0

        def kill(self):
            return None

    def fake_popen(argv, **kwargs):
        captured["argv"] = argv
        captured["kwargs"] = kwargs
        return FakeProcess()

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *args, **kwargs: subprocess.CompletedProcess(args[0], 0, b"", b""),
    )
    monkeypatch.setattr(executor, "docker_available", lambda: True)
    monkeypatch.setattr(subprocess, "Popen", fake_popen)

    executor.run_untrusted(("python", "script.py"), image="python:3.12")

    argv = captured["argv"]
    assert argv[:2] == ["docker", "run"]
    assert argv[2] == "--name"
    assert argv[argv.index("--network") + 1] == "none"
    assert argv[argv.index("--user") + 1] == "65534:65534"
    assert argv[argv.index("--pids-limit") + 1] == "64"
    assert argv[argv.index("--memory") + 1] == "512m"
    assert captured["kwargs"]["shell"] is False


def test_untrusted_execution_fails_closed_without_docker(tmp_path, monkeypatch):
    executor = ControlledSubprocessExecutor(
        WorkspacePolicy(tmp_path, trusted=False)
    )
    monkeypatch.setattr(executor, "docker_available", lambda: False)

    with pytest.raises(UntrustedExecutionUnavailable):
        executor.run_untrusted(("python", "script.py"), image="python:3.12")


def test_file_hash_uses_contents(tmp_path):
    path = tmp_path / "input.txt"
    path.write_bytes(b"input")

    assert sha256_file(path) == hashlib.sha256(b"input").hexdigest()
