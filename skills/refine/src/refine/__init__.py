"""Prime Agent refine skill: continual harness refinement from the kernel.

Refinement runs host-side (the same implementation as /refine); these
functions are thin typed wrappers over the generic host bridge
(`rlm.host_request`). They only work inside the Prime Agent Python kernel.
"""

from __future__ import annotations

from typing import Any, Literal

from rlm import host_request

HarnessScope = Literal["local", "project", "global"]


async def status() -> dict[str, Any]:
    """Read current refine state.

    Returns a dict with `pending` (whether a requested refine is already
    queued for this turn) and `in_flight` (whether a refine is currently
    planning or applying).
    """
    return await host_request("refine.status")


async def run(
    instructions: str | None = None,
    global_: bool = False,
    *,
    scope: HarnessScope | None = None,
) -> dict[str, Any]:
    """Schedule continual harness refinement.

    Refinement never runs mid-cell: it runs when the current turn ends and
    the harness applies changes and rebuilds the system prompt, then resumes
    you automatically. Returns `{"scheduled": True}`, or
    `{"scheduled": False, "reason": ...}` when refinement cannot start.
    Optional `instructions` focus the refinement on a specific observation.
    Set `scope="project"` to target this repository's cross-session store,
    or `scope="global"` (or the legacy `global_=True`) for every project;
    omit for local (session-scoped) refinement.
    """
    if instructions is not None and not isinstance(instructions, str):
        raise TypeError(
            f"instructions must be str or None, got {type(instructions).__name__}"
        )
    if not isinstance(global_, bool):
        raise TypeError(f"global_ must be bool, got {type(global_).__name__}")
    if scope is not None and scope not in ("local", "project", "global"):
        raise TypeError(f"scope must be 'local', 'project', or 'global', got {scope!r}")
    if global_ and scope not in (None, "global"):
        raise TypeError("scope and global_ disagree")
    payload: dict[str, Any] = {}
    if scope is not None:
        payload["scope"] = scope
    if instructions is not None:
        payload["instructions"] = instructions
    if global_:
        payload["global"] = True
    return await host_request("refine.run", payload)
