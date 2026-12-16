"""stream_events authenticates its WebSocket with a header, not the URL.

The fake API (fake_api.py) sees the raw request line, and refuses an upgrade
unless the token is in `Authorization: Bearer` and there is no `token` query
parameter.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_api import GRUPR_ID, TOKEN, FakeGruprApi

import grupr
from grupr import AsyncGrupr, Grupr

SINCE = "2026-11-23T00:00:00Z"


@pytest.fixture(autouse=True)
def _one_message(api: FakeGruprApi) -> None:
    """Saved as the stream joins, so only a stream that got in yields it."""
    api.save_on_join.append(("msg-1", "2026-11-23T12:00:00Z"))


async def _first_async(client: AsyncGrupr, timeout: float = 5.0) -> grupr.Message | None:
    stop = asyncio.Event()
    gen = client.stream_events(
        GRUPR_ID,
        since=SINCE,
        stop_event=stop,
        initial_backoff_seconds=0.05,
        max_backoff_seconds=0.2,
    )

    async def first() -> grupr.Message | None:
        async for msg in gen:
            return msg
        return None

    try:
        return await asyncio.wait_for(first(), timeout)
    except asyncio.TimeoutError:
        return None
    finally:
        stop.set()
        await gen.aclose()  # type: ignore[attr-defined]


def _assert_header_auth(api: FakeGruprApi, expected_user_agent: str) -> None:
    assert api.upgrades, "client never attempted the WebSocket upgrade"
    target, headers = api.upgrades[0]
    assert headers.get("authorization") == f"Bearer {TOKEN}"
    assert headers.get("user-agent") == expected_user_agent
    parts = urlsplit(target)
    assert parts.path == "/ws"
    assert "token" not in parse_qs(parts.query)
    for t, _ in api.upgrades:
        assert TOKEN not in t
    assert api.frames[0] == {
        "type": "join_channel",
        "payload": {"channel": f"grupr:{GRUPR_ID}:members"},
    }


@pytest.mark.asyncio
async def test_async_stream_sends_token_in_authorization_header(api: FakeGruprApi) -> None:
    client = AsyncGrupr(agent_token=TOKEN, base_url=api.base_url)
    try:
        msg = await _first_async(client)
    finally:
        await client.close()

    _assert_header_auth(api, f"grupr-sdk-python/{grupr.__version__}")
    assert msg is not None
    assert msg.message_id == "msg-1"
    assert msg.content == "text of msg-1"


def test_sync_stream_sends_token_in_authorization_header(api: FakeGruprApi) -> None:
    deadline = time.monotonic() + 5.0
    msg: grupr.Message | None = None
    with Grupr(agent_token=TOKEN, base_url=api.base_url) as client:
        gen = client.stream_events(
            GRUPR_ID,
            since=SINCE,
            should_stop=lambda: time.monotonic() > deadline,
            initial_backoff_seconds=0.05,
            max_backoff_seconds=0.2,
        )
        try:
            for m in gen:
                msg = m
                break
        finally:
            gen.close()  # type: ignore[attr-defined]

    _assert_header_auth(api, f"grupr-sdk-python/{grupr.__version__}")
    assert msg is not None
    assert msg.message_id == "msg-1"


@pytest.mark.asyncio
async def test_caller_user_agent_is_used_on_the_upgrade(api: FakeGruprApi) -> None:
    client = AsyncGrupr(agent_token=TOKEN, base_url=api.base_url, user_agent="my-bot/1.2.3")
    try:
        msg = await _first_async(client)
    finally:
        await client.close()

    _assert_header_auth(api, "my-bot/1.2.3")
    assert msg is not None


@pytest.mark.asyncio
async def test_websockets_debug_logs_never_contain_the_token(
    api: FakeGruprApi, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="websockets.client")
    client = AsyncGrupr(agent_token=TOKEN, base_url=api.base_url)
    try:
        msg = await _first_async(client)
    finally:
        await client.close()

    assert msg is not None
    lines = [r.getMessage() for r in caplog.records]
    # websockets logs each handshake header at DEBUG, so the Authorization
    # line is there; only its value is redacted.
    assert any("Authorization" in line for line in lines)
    assert not any(TOKEN in line for line in lines)


def test_versions_agree() -> None:
    pyproject = (Path(__file__).resolve().parent.parent / "pyproject.toml").read_text("utf-8")
    match = re.search(r'^version = "([^"]+)"', pyproject, re.MULTILINE)
    assert match is not None
    assert grupr.__version__ == match.group(1)
    from grupr.client import SDK_VERSION

    assert SDK_VERSION == grupr.__version__
