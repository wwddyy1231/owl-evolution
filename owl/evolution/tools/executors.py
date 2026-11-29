"""Small, controlled local execution primitives for trusted workspaces."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Mapping, Optional, Sequence
from uuid import uuid4


class ExecutionPolicyError(RuntimeError):
    pass


class WorkspaceBoundaryError(ExecutionPolicyError):
    pass


class UntrustedExecutionUnavailable(ExecutionPolicyError):
    pass


class OutputLimitExceeded(ExecutionPolicyError):
    pass


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


@dataclass(frozen=True, slots=True)
class WorkspacePolicy:
    root: Path
    trusted: bool = False

    def __post_init__(self) -> None:
        root = Path(self.root).resolve(strict=True)
        if not root.is_dir():
            raise WorkspaceBoundaryError("workspace root must be a directory")
        object.__setattr__(self, "root", root)

    def resolve(self, path: str | Path, *, must_exist: bool = False) -> Path:
        candidate = Path(path)
        if ".." in candidate.parts:
            raise WorkspaceBoundaryError("parent traversal is not allowed")
        if not candidate.is_absolute():
            candidate = self.root / candidate
        absolute = candidate.absolute()
        try:
            lexical_relative = absolute.relative_to(self.root)
        except ValueError as exc:
            raise WorkspaceBoundaryError("path is outside the allowed workspace") from exc

        current = self.root
        for part in lexical_relative.parts:
            if part == "..":
                raise WorkspaceBoundaryError("parent traversal is not allowed")
            current = current / part
            if current.is_symlink():
                raise WorkspaceBoundaryError("symlink paths are not allowed")

        resolved = candidate.resolve(strict=must_exist)
        try:
            resolved.relative_to(self.root)
        except ValueError as exc:
            raise WorkspaceBoundaryError("path is outside the allowed workspace") from exc
        return resolved


@dataclass(frozen=True, slots=True)
class ProcessResult:
    argv: tuple[str, ...]
    cwd: str
    input_hash: str
    exit_code: int
    stdout: str
    stderr: str
    stdout_hash: str
    stderr_hash: str


class ControlledSubprocessExecutor:
    def __init__(
        self,
        workspace: WorkspacePolicy,
        *,
        timeout_seconds: float = 60.0,
        max_output_bytes: int = 1_000_000,
    ) -> None:
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        if max_output_bytes <= 0:
            raise ValueError("max_output_bytes must be positive")
        self.workspace = workspace
        self.timeout_seconds = timeout_seconds
        self.max_output_bytes = max_output_bytes

    def run(
        self,
        argv: Sequence[str],
        *,
        cwd: str | Path = ".",
        env: Optional[Mapping[str, str]] = None,
        approval_granted: bool = False,
    ) -> ProcessResult:
        """Run trusted commands; a confined cwd alone is not a sandbox."""
        if not argv or any(not isinstance(item, str) or not item for item in argv):
            raise ExecutionPolicyError("argv must contain non-empty strings")
        if not self.workspace.trusted:
            raise UntrustedExecutionUnavailable(
                "untrusted execution requires a Docker-backed executor"
            )
        self._require_approval(argv, approval_granted=approval_granted)
        resolved_cwd = self.workspace.resolve(cwd, must_exist=True)
        if not resolved_cwd.is_dir():
            raise WorkspaceBoundaryError("cwd must be a directory")

        effective_env = dict(os.environ) if env is None else dict(env)
        if any(
            not isinstance(key, str)
            or not key
            or not isinstance(value, str)
            for key, value in effective_env.items()
        ):
            raise ExecutionPolicyError("environment keys and values must be strings")
        input_hash = hashlib.sha256(
            json.dumps(
                {
                    "argv": list(argv),
                    "cwd": str(resolved_cwd),
                    "env": effective_env,
                },
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()

        process = subprocess.Popen(
            list(argv),
            cwd=resolved_cwd,
            env=effective_env,
            shell=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if process.stdout is None or process.stderr is None:
            process.kill()
            raise ExecutionPolicyError("subprocess output pipes were not created")
        chunks: tuple[list[bytes], list[bytes]] = ([], [])
        output_size = 0
        output_lock = threading.Lock()
        output_exceeded = threading.Event()
        reader_errors: list[OSError] = []

        def drain(stream: IO[bytes], destination: list[bytes]) -> None:
            nonlocal output_size
            try:
                while True:
                    chunk = stream.read(65536)
                    if not chunk:
                        return
                    with output_lock:
                        remaining = max(0, self.max_output_bytes - output_size)
                        if remaining:
                            destination.append(chunk[:remaining])
                        output_size += len(chunk)
                        exceeded = output_size > self.max_output_bytes
                        if exceeded:
                            output_exceeded.set()
                    if exceeded:
                        process.kill()
            except OSError as exc:
                with output_lock:
                    reader_errors.append(exc)
                process.kill()

        stdout_thread = threading.Thread(
            target=drain, args=(process.stdout, chunks[0]), daemon=True
        )
        stderr_thread = threading.Thread(
            target=drain, args=(process.stderr, chunks[1]), daemon=True
        )
        stdout_thread.start()
        stderr_thread.start()
        try:
            exit_code = process.wait(timeout=self.timeout_seconds)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            stdout_thread.join()
            stderr_thread.join()
            raise
        stdout_thread.join()
        stderr_thread.join()
        if reader_errors:
            raise ExecutionPolicyError(
                "failed while reading subprocess output"
            ) from reader_errors[0]
        if output_exceeded.is_set():
            raise OutputLimitExceeded("subprocess output exceeded configured limit")
        stdout_bytes = b"".join(chunks[0])
        stderr_bytes = b"".join(chunks[1])
        return ProcessResult(
            argv=tuple(argv),
            cwd=str(resolved_cwd),
            input_hash=input_hash,
            exit_code=exit_code,
            stdout=stdout_bytes.decode("utf-8", errors="replace"),
            stderr=stderr_bytes.decode("utf-8", errors="replace"),
            stdout_hash=hashlib.sha256(stdout_bytes).hexdigest(),
            stderr_hash=hashlib.sha256(stderr_bytes).hexdigest(),
        )

    def _require_approval(
        self, argv: Sequence[str], *, approval_granted: bool
    ) -> None:
        executable = Path(argv[0]).name.lower().removesuffix(".exe")
        normalized = [value.lower() for value in argv[1:]]
        external_path_argument = False
        for index, value in enumerate(argv[1:], start=1):
            path_value = value.partition("=")[-1] if value.startswith("-") else value
            if executable == "docker":
                mount_value = None
                if value.startswith("--mount="):
                    mount_value = value.partition("=")[-1]
                elif index > 1 and argv[index - 1] == "--mount":
                    mount_value = value
                if mount_value is not None:
                    source = next(
                        (
                            part.partition("=")[-1]
                            for part in mount_value.split(",")
                            if part.startswith(("source=", "src="))
                        ),
                        None,
                    )
                    if source is not None:
                        path_value = source
            if (
                executable == "docker"
                and index > 1
                and argv[index - 1] in {"-v", "--volume"}
            ):
                separator = (
                    value.find(":", 2)
                    if len(value) > 2 and value[1] == ":"
                    else value.find(":")
                )
                if separator >= 0:
                    path_value = value[:separator]
            candidate = Path(path_value)
            if candidate.is_absolute() or ".." in candidate.parts:
                try:
                    resolved = (
                        candidate
                        if candidate.is_absolute()
                        else self.workspace.root / candidate
                    ).resolve(strict=False)
                    resolved.relative_to(self.workspace.root)
                except ValueError:
                    external_path_argument = True
                    break
        dangerous = (
            executable
            in {
                "curl",
                "wget",
                "irm",
                "iwr",
                "ssh",
                "scp",
                "sftp",
                "nc",
                "ncat",
                "netcat",
                "telnet",
                "ftp",
            }
            or (
                executable in {"powershell", "pwsh"}
                and any(
                    value
                    in {
                        "invoke-webrequest",
                        "invoke-restmethod",
                        "start-bitstransfer",
                    }
                    for value in normalized
                )
            )
            or executable
            in {"rm", "rmdir", "del", "erase", "unlink", "remove-item"}
            or (
                executable == "git"
                and any(value in {"push", "reset", "clean"} for value in normalized)
            )
            or (
                executable in {"pip", "pip3"}
                and any(value in {"install", "uninstall"} for value in normalized)
            )
            or (
                executable == "uv"
                and any(value in {"install", "add", "remove"} for value in normalized)
            )
            or (
                executable == "npm"
                and any(
                    value in {"install", "i", "ci", "uninstall"}
                    for value in normalized
                )
            )
            or (
                executable in {"python", "python3", "py"}
                and len(normalized) > 1
                and normalized[0] == "-m"
                and normalized[1] in {"pip", "ensurepip"}
                and any(
                    value in {"install", "uninstall"}
                    for value in normalized[2:]
                )
            )
            or external_path_argument
        )
        if dangerous and not approval_granted:
            raise ExecutionPolicyError(
                "this subprocess action requires explicit approval"
            )

    @staticmethod
    def docker_available() -> bool:
        return shutil.which("docker") is not None

    def run_untrusted(
        self,
        argv: Sequence[str],
        *,
        image: Optional[str],
        cwd: str | Path = ".",
    ) -> ProcessResult:
        if not image or image.startswith("-") or not self.docker_available():
            raise UntrustedExecutionUnavailable(
                "Docker and an explicit image are required for untrusted code"
            )
        resolved_cwd = self.workspace.resolve(cwd, must_exist=True)
        relative_cwd = resolved_cwd.relative_to(self.workspace.root)
        container_cwd = (
            "/workspace"
            if not relative_cwd.parts
            else f"/workspace/{relative_cwd.as_posix()}"
        )
        docker_argv = (
            "docker",
            "run",
            "--name",
            f"owl-t5-{uuid4().hex}",
            "--network",
            "none",
            "--user",
            "65534:65534",
            "--memory",
            "512m",
            "--memory-swap",
            "512m",
            "--cpus",
            "1",
            "--pids-limit",
            "64",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges",
            "-v",
            f"{self.workspace.root}:/workspace:rw",
            "-w",
            container_cwd,
            image,
            *argv,
        )
        trusted_policy = WorkspacePolicy(self.workspace.root, trusted=True)
        executor = ControlledSubprocessExecutor(
            trusted_policy,
            timeout_seconds=self.timeout_seconds,
            max_output_bytes=self.max_output_bytes,
        )
        try:
            return executor.run(
                docker_argv, cwd=self.workspace.root, env=os.environ
            )
        finally:
            cleanup = subprocess.run(
                ("docker", "rm", "-f", docker_argv[3]),
                cwd=self.workspace.root,
                env=os.environ,
                shell=False,
                capture_output=True,
                timeout=min(10.0, self.timeout_seconds),
                check=False,
            )
            if cleanup.returncode != 0:
                raise UntrustedExecutionUnavailable(
                    "Docker container cleanup failed"
                )
