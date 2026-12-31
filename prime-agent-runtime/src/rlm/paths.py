"""Shared runtime path resolution."""

import os
from pathlib import Path


def _agent_dir() -> Path:
    raw = (
        os.environ.get("PRIME_AGENT_CODING_AGENT_DIR")
        or os.environ.get("PI_CODING_AGENT_DIR")
        or str(Path.home() / ".mixin-agent")
    )
    # resolve() so a relative env override reads files from the right place,
    # not relative to the kernel's cwd.
    return Path(raw).expanduser().resolve()
