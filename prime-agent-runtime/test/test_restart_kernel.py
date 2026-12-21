from __future__ import annotations

import asyncio
import importlib
import unittest
from unittest.mock import AsyncMock, patch


rlm_module = importlib.import_module("rlm")


class RlmRestartKernelTest(unittest.TestCase):
    def test_namespace_delegates_restart_kernel(self) -> None:
        """The cell-facing `rlm` is the _RLMNamespace instance, not the
        module, so the namespace must expose `restart_kernel`; otherwise
        `await rlm.restart_kernel(...)` raises AttributeError in every cell.
        """
        host_request = AsyncMock(
            return_value={
                "scheduled": True,
                "mode": "restore",
                "hadKernel": True,
                "hadSnapshot": True,
            }
        )

        with patch.object(rlm_module, "host_request", host_request):
            result = asyncio.run(rlm_module.rlm.restart_kernel("restore"))

        host_request.assert_awaited_once_with("restart_kernel", {"mode": "restore"})
        assert result["scheduled"] is True
        assert result["mode"] == "restore"

    def test_defaults_to_restore(self) -> None:
        host_request = AsyncMock(return_value={"scheduled": True, "mode": "restore"})

        with patch.object(rlm_module, "host_request", host_request):
            asyncio.run(rlm_module.rlm.restart_kernel())

        host_request.assert_awaited_once_with("restart_kernel", {"mode": "restore"})

    def test_rejects_unknown_mode_before_host_request(self) -> None:
        host_request = AsyncMock()

        with patch.object(rlm_module, "host_request", host_request):
            with self.assertRaisesRegex(ValueError, "mode must be 'restore' or 'reset'"):
                asyncio.run(rlm_module.rlm.restart_kernel("bogus"))

        host_request.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
