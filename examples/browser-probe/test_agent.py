"""The sandbox class comes from the agent's config, not a hardcoded name.

Run with the SDK's environment:
``uv run --project sdk/python/daimyo-agent-sdk pytest examples/browser-probe``.
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

import agent  # noqa: E402


def test_bundle_value_wins() -> None:
    environ = {agent.SANDBOX_CLASS_ENV: "from-env"}
    assert agent.sandbox_class({"sandboxClass": "chromium"}, environ) == "chromium"


def test_env_is_the_fallback() -> None:
    environ = {agent.SANDBOX_CLASS_ENV: "from-env"}
    assert agent.sandbox_class(None, environ) == "from-env"
    assert agent.sandbox_class({"model": "e2e-fake"}, environ) == "from-env"
    assert agent.sandbox_class({"sandboxClass": "  "}, environ) == "from-env"


def test_browser_is_the_default() -> None:
    assert agent.sandbox_class(None, {}) == "browser"
    assert agent.sandbox_class({"sandboxClass": 3}, {}) == "browser"


def test_probe_creates_the_configured_class(monkeypatch: Any) -> None:
    created: list[str] = []

    class FakeSandbox:
        def __init__(self, org: str) -> None:
            self.org = org

        def create(self, cls: str, ttl: Any, labels: Any, key: Any) -> dict[str, str]:
            created.append(cls)
            return {"id": "sbx-1"}

        def write_file(self, *args: Any) -> None:
            pass

        def exec(self, *args: Any) -> list[dict[str, Any]]:
            return [
                {"type": "stdout", "data": '{"findings": []}\n'},
                {"type": "exit", "exitCode": 0, "timedOut": False},
            ]

        def delete(self, *args: Any) -> None:
            pass

    async def emit(_event: Any) -> None:
        pass

    monkeypatch.setattr(agent, "SandboxClient", FakeSandbox)
    ctx = SimpleNamespace(
        config={"sandboxClass": "chromium"},
        task=SimpleNamespace(org="seven30"),
        emit=emit,
    )
    result = asyncio.run(agent.probe(ctx, {"url": "http://x/"}))
    assert result == {"findings": []}
    assert created == ["chromium"]
