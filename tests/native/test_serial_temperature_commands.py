"""Regression tests for conservative thermostat command serialization."""

from __future__ import annotations

import ast
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
INTEGRATION_DIR = ROOT / "custom_components" / "linking_the_world_temp_ha"
HUB_MODULES = tuple(
    (path.read_text(encoding="utf-8"), ast.parse(path.read_text(encoding="utf-8")))
    for path in (
        INTEGRATION_DIR / "hub.py",
        INTEGRATION_DIR / "command_dispatcher.py",
    )
)


def method_source(name: str) -> str:
    """Return one hub method from the parsed hub/command dispatcher source."""
    for source_text, tree in HUB_MODULES:
        for node in ast.walk(tree):
            if (
                isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                and node.name == name
            ):
                source = ast.get_source_segment(source_text, node)
                assert source is not None
                return source
    raise AssertionError(f"hub method not found: {name}")


class SerialTemperatureCommandTests(unittest.TestCase):
    def test_session_loop_never_promotes_an_unconfirmed_replacement(self) -> None:
        session_loop = method_source("_async_session_loop")
        self.assertNotIn("_promote_superseded", session_loop)

    def test_unsent_queued_value_cannot_confirm_the_pending_command(self) -> None:
        confirm_pending = method_source("_confirm_pending")
        self.assertNotIn("self._queued", confirm_pending)
        self.assertIn("self._pending", confirm_pending)


if __name__ == "__main__":
    unittest.main()
