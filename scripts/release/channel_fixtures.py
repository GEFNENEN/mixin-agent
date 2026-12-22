#!/usr/bin/env python3
"""Shared fixtures for the channel install/reinstall self-test.

A local HTTP release feed (the channel layout), a hermetic environment with a
temporary HOME/prefix, and a process runner with a hard timeout. Only the
current (mixin-agent) installer contract is exercised here.
"""
from __future__ import annotations

import contextlib
import hashlib
import http.server
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import threading

ARCHIVE_NAME = re.compile(r"mixin-agent-(\d+\.\d+\.\d+(?:-[0-9A-Za-z.]+)?)-(darwin|linux)-(arm64|x64)([^/]*)\.tar\.gz$")


def digest(path: Path) -> str:
    checksum = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            checksum.update(block)
    return checksum.hexdigest()


def archive_identity(path: Path) -> tuple[str, str]:
    match = ARCHIVE_NAME.fullmatch(path.name)
    if not match:
        raise ValueError(f"Expected a versioned native release archive: {path.name}")
    version, system, architecture, suffix = match.groups()
    return version, f"{system}-{architecture}{suffix}"


@contextlib.contextmanager
def release_server(root: Path):
    class Handler(http.server.SimpleHTTPRequestHandler):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, directory=str(root), **kwargs)

        def log_message(self, *_args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def publish_archive(feed: Path, archive: Path) -> Path:
    version, _ = archive_identity(archive)
    directory = feed / "releases" / "download" / f"v{version}"
    directory.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(archive, directory / archive.name)
    checksums = directory / "SHA256SUMS"
    checksums.write_text(f"{digest(archive)}  {archive.name}\n")
    return checksums


def isolated_environment(root: Path, base_url: str) -> dict[str, str]:
    # An allowlist prevents inheriting credentials, daemon addresses, package
    # roots, update overrides, or user-specific runtime paths from the host.
    env = {name: os.environ[name] for name in ("PATH", "LANG", "LC_ALL", "SYSTEMROOT") if name in os.environ}
    for name, relative in {
        "HOME": "home", "TMPDIR": "tmp", "XDG_DATA_HOME": "data",
        "XDG_CONFIG_HOME": "config", "XDG_CACHE_HOME": "cache",
        "XDG_RUNTIME_DIR": "run", "PRIME_AGENT_CODING_AGENT_DIR": "home/.mixin-agent",
        "PRIME_AGENT_INSTALL_DIR": "install root", "PRIME_AGENT_BIN_DIR": "public bin",
    }.items():
        path = root / relative
        path.mkdir(parents=True, exist_ok=True)
        env[name] = str(path)
    env["npm_config_prefix"] = str(root / "npm")
    env["npm_config_userconfig"] = str(root / "npmrc")
    env.update({
        "SHELL": "/bin/sh", "DO_NOT_TRACK": "1", "TERM": "dumb",
        "PRIME_AGENT_DOWNLOAD_BASE_URL": base_url,
        "PRIME_AGENT_ALLOW_INSECURE_HTTP_FOR_TESTS": "1",
        "PRIME_AGENT_INSTALL_METHOD": "binary", "PRIME_AGENT_INSTALLER_NONINTERACTIVE": "1",
        "PRIME_AGENT_INSTALLER_PLAIN": "1", "PRIME_AGENT_BOOTSTRAP_KERNEL_ON_INSTALL": "0",
        "PRIME_AGENT_INSTALL_LINK": "1", "PRIME_AGENT_PROBE_TIMEOUT_SECONDS": "30",
    })
    env["PATH"] = env["PRIME_AGENT_BIN_DIR"] + os.pathsep + env.get("PATH", "/usr/bin:/bin")
    return env


def execute(command: list[str], env: dict[str, str], expected_success: bool = True) -> dict:
    process = subprocess.Popen(command, env=env, cwd=env["HOME"], stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True, start_new_session=True)
    try:
        stdout, stderr = process.communicate(timeout=180)
    except subprocess.TimeoutExpired:
        # Installer descendants must not outlive the temporary installation.
        os.killpg(process.pid, signal.SIGKILL)
        stdout, stderr = process.communicate()
        raise RuntimeError(json.dumps({"command": command, "error": "timed out after 180s", "stdout": stdout, "stderr": stderr}))
    evidence = {"command": command, "exit_code": process.returncode, "stdout": stdout, "stderr": stderr}
    if (process.returncode == 0) != expected_success:
        raise RuntimeError(json.dumps(evidence, indent=2))
    return evidence
