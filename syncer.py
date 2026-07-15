from __future__ import annotations

import os
import shlex
import shutil
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Callable

REMOTE_USER = "leju_kuavo"
REMOTE_HOST = "192.168.110.52"
REMOTE_PASS = "leju_kuavo"
DEFAULT_REMOTE_DIR = "/media/data/kuavo_5w_sync_bags"
DEFAULT_LOCAL_DIR = "/mnt/data/kuavo/raw_bags"
DEFAULT_QUALIFIED_DIR = "/mnt/data/kuavo/tmp"

SSH_OPTS = [
    "-o", "StrictHostKeyChecking=accept-new",
    "-o", "PreferredAuthentications=password",
    "-o", "PubkeyAuthentication=no",
    "-o", "NumberOfPasswordPrompts=1",
]


@dataclass(frozen=True)
class RemoteBag:
    relative_path: str
    size: int
    mtime: float

    @property
    def signature(self) -> tuple[int, float]:
        return self.size, self.mtime


class AuthContext:
    def __init__(self, password: str = REMOTE_PASS) -> None:
        self.password = password
        self.mode = "sshpass" if shutil.which("sshpass") else "askpass"
        self._askpass_file: str | None = None
        self.env = os.environ.copy()
        if self.mode == "askpass":
            fd, path = tempfile.mkstemp(prefix="kuavo_askpass_", text=True)
            os.close(fd)
            Path(path).write_text(
                "#!/usr/bin/env bash\nprintf '%s\\n' " + shlex.quote(password) + "\n",
                encoding="utf-8",
            )
            os.chmod(path, 0o700)
            self._askpass_file = path
            self.env["SSH_ASKPASS"] = path
            self.env["SSH_ASKPASS_REQUIRE"] = "force"
            self.env.setdefault("DISPLAY", ":0")

    def close(self) -> None:
        if self._askpass_file and os.path.exists(self._askpass_file):
            os.unlink(self._askpass_file)
            self._askpass_file = None

    def wrap(self, command: list[str]) -> list[str]:
        if self.mode == "sshpass":
            return ["sshpass", "-p", self.password, *command]
        return ["setsid", "-w", *command]


def run_cmd(
    auth: AuthContext,
    command: list[str],
    on_line: Callable[[str], None] | None = None,
) -> tuple[int, list[str]]:
    lines: list[str] = []
    process = subprocess.Popen(
        auth.wrap(command), stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, env=auth.env, bufsize=1,
    )
    assert process.stdout is not None
    for raw in process.stdout:
        line = raw.rstrip("\n")
        lines.append(line)
        if on_line:
            on_line(line)
    return process.wait(), lines


def validate_remote_dir(value: str) -> str:
    value = value.strip().rstrip("/")
    if not value.startswith("/") or "\n" in value or "\r" in value:
        raise ValueError("目录1必须是远端绝对路径")
    return value


def validate_local_dir(value: str, label: str) -> Path:
    path = Path(value.strip()).expanduser()
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError(f"{label}必须是不含 .. 的绝对路径")
    return path.resolve(strict=False)


def list_remote_bags(auth: AuthContext, remote_dir: str) -> dict[str, RemoteBag]:
    remote_dir = validate_remote_dir(remote_dir)
    remote_command = (
        "cd " + shlex.quote(remote_dir) +
        " && find . -type f -name '*.bag' -printf '%P\\t%s\\t%T@\\n'"
    )
    code, lines = run_cmd(auth, [
        "ssh", *SSH_OPTS, f"{REMOTE_USER}@{REMOTE_HOST}", remote_command,
    ])
    if code != 0:
        raise RuntimeError("远端扫描失败: " + "\n".join(lines[-10:]))
    bags: dict[str, RemoteBag] = {}
    for line in lines:
        parts = line.rsplit("\t", 2)
        if len(parts) != 3:
            continue
        relative, size, mtime = parts
        pure = PurePosixPath(relative)
        if pure.is_absolute() or ".." in pure.parts:
            continue
        bags[relative] = RemoteBag(relative, int(size), float(mtime))
    return bags


def list_remote_subdirs(auth: AuthContext, remote_dir: str) -> list[str]:
    remote_dir = validate_remote_dir(remote_dir)
    remote_command = (
        "cd " + shlex.quote(remote_dir) +
        " && find . -mindepth 1 -maxdepth 1 -type d -printf '%f\\n' | sort"
    )
    code, lines = run_cmd(auth, [
        "ssh", *SSH_OPTS, f"{REMOTE_USER}@{REMOTE_HOST}", remote_command,
    ])
    if code != 0:
        raise RuntimeError("远端目录浏览失败: " + "\n".join(lines[-10:]))
    parent = str(PurePosixPath(remote_dir).parent)
    choices = [remote_dir]
    if parent != remote_dir:
        choices.append(parent)
    choices.extend(remote_dir + "/" + name for name in lines if name.strip())
    return choices


def transfer_bag(
    auth: AuthContext,
    remote_dir: str,
    bag: RemoteBag,
    local_dir: Path,
    on_line: Callable[[str], None] | None = None,
) -> Path:
    pure = PurePosixPath(bag.relative_path)
    if pure.is_absolute() or ".." in pure.parts:
        raise ValueError("非法 bag 相对路径")
    destination = local_dir.joinpath(*pure.parts)
    destination.parent.mkdir(parents=True, exist_ok=True)
    remote_file = validate_remote_dir(remote_dir) + "/" + bag.relative_path
    source = f"{REMOTE_USER}@{REMOTE_HOST}:{remote_file}"
    command = [
        "rsync", "-avh", "--partial", "--progress",
        "-e", "ssh " + " ".join(SSH_OPTS), source, str(destination),
    ]
    code, lines = run_cmd(auth, command, on_line=on_line)
    if code != 0:
        raise RuntimeError("rsync失败: " + "\n".join(lines[-10:]))
    return destination
