"""stream_events yields what a poll hands out, in order, each message once."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

import pytest
from fake_api import GRUPR_ID, TOKEN, FakeGruprApi, micros

from grupr import AsyncGrupr, Grupr


def at(s: str) -> str:
    return f"2026-12-16T12:00:{s}Z"


SINCE = at("00")


async def until(what: str, ok: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not ok():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        await asyncio.sleep(0.005)


async def settled(api: FakeGruprApi, joins: int = 1) -> None:
    """The stream has joined, and has had time to read the room after it."""
    await until("the join", lambda: api.joins >= joins)
    await asyncio.sleep(0.1)


@contextlib.asynccontextmanager
async def follow(api: FakeGruprApi, since: Optional[str] = SINCE) -> AsyncIterator[list[str]]:
    """Follow the room in the background; the list fills with the ids yielded."""
    got: list[str] = []
    stop = asyncio.Event()
    async with AsyncGrupr(agent_token=TOKEN, base_url=api.base_url) as client:

        async def run() -> None:
            async for msg in client.stream_events(
                GRUPR_ID,
                since=since,
                stop_event=stop,
                initial_backoff_seconds=0.02,
                max_backoff_seconds=0.1,
            ):
                assert msg.content == f"text of {msg.message_id}"
                got.append(msg.message_id)

        task = asyncio.create_task(run())
        try:
            yield got
        finally:
            stop.set()
            await asyncio.wait_for(task, 5)


# ── A reply still being written ─────────────────────────


@pytest.mark.asyncio
async def test_nothing_is_yielded_past_a_held_reply(api: FakeGruprApi) -> None:
    async with follow(api) as got:
        await settled(api)
        api.save("reply", at("10.25"), streaming=True)
        api.post("post", at("11"))
        await asyncio.sleep(0.3)
        assert got == []

        api.finish("reply")
        api.push("reply")
        await until("both", lambda: len(got) >= 2)
        await asyncio.sleep(0.1)
        assert got == ["reply", "post"]


@pytest.mark.asyncio
async def test_agent_response_complete_alone_is_a_wake(api: FakeGruprApi) -> None:
    async with follow(api) as got:
        await settled(api)
        api.save("reply", at("10"), streaming=True)
        api.post("post", at("11"))
        await asyncio.sleep(0.05)
        api.finish("reply")
        payload = {"message_id": "reply", "full_content": "x"}
        api.send({"type": "agent_response_complete", "payload": payload})
        await until("both", lambda: len(got) >= 2, 1.0)
        assert got == ["reply", "post"]


@pytest.mark.asyncio
async def test_asks_again_after_two_seconds_when_nothing_says_the_reply_finished(
    api: FakeGruprApi,
) -> None:
    async with follow(api) as got:
        await settled(api)
        api.save("reply", at("10"), streaming=True)
        api.post("post", at("11"))
        await asyncio.sleep(0.1)
        polls = len(api.polls)
        api.finish("reply")
        await asyncio.sleep(1.0)
        assert len(api.polls) == polls
        await until("both", lambda: len(got) >= 2, 2.0)
        assert got == ["reply", "post"]


@pytest.mark.asyncio
async def test_a_reply_started_before_since_is_yielded_once_the_socket_brings_it(
    api: FakeGruprApi,
) -> None:
    api.save("older", at("01"))
    api.save("reply", at("02"), streaming=True)
    async with follow(api, since=at("03")) as got:
        await settled(api)
        api.post("post", at("04"))
        await until("the post", lambda: len(got) >= 1)
        api.finish("reply")
        api.push("reply")
        await until("the reply", lambda: len(got) >= 2)
        api.push("reply")
        api.post("later", at("05"))
        await until("the later post", lambda: len(got) >= 3)
        assert got == ["post", "reply", "later"]


# ── What the socket misses ──────────────────────────────


@pytest.mark.asyncio
async def test_a_post_saved_between_the_first_read_and_the_join(api: FakeGruprApi) -> None:
    api.save_on_join.append(("missed", at("01")))
    async with follow(api) as got:
        await until("the post", lambda: len(got) >= 1)
        assert got == ["missed"]


@pytest.mark.asyncio
async def test_a_reconnect_keeps_the_place(api: FakeGruprApi) -> None:
    async with follow(api) as got:
        await settled(api)
        api.post("first", at("01"))
        await until("the first post", lambda: len(got) >= 1)
        api.save("reply", at("02"), streaming=True)
        api.post("post", at("03"))
        await asyncio.sleep(0.05)

        api.drop()
        api.finish("reply")
        api.save("while away", at("04"))
        await settled(api, joins=2)
        api.push("post")  # the socket repeats itself
        api.post("after", at("05"))
        await until("all five", lambda: len(got) >= 5)
        await asyncio.sleep(0.1)
        assert got == ["first", "reply", "post", "while away", "after"]


@pytest.mark.asyncio
async def test_a_failed_poll_is_asked_again_from_the_same_place(api: FakeGruprApi) -> None:
    async with follow(api) as got:
        await settled(api)
        api.fail_polls = 2
        api.post("post", at("01"))
        await until("the post", lambda: len(got) >= 1)
        await asyncio.sleep(0.1)
        assert got == ["post"]


# ── Message times ───────────────────────────────────────


@pytest.mark.asyncio
async def test_times_whose_trailing_zeros_the_api_dropped(api: FakeGruprApi) -> None:
    async with follow(api, since=at("44")) as got:
        await settled(api)
        # As strings the first three sort the other way round.
        times = {"a": "44.5", "b": "44.51", "c": "44.512345", "d": "44.6", "e": "45"}
        for i, (id, s) in enumerate(times.items(), 1):
            api.post(id, at(s))
            await until(id, lambda n=i: len(got) >= n, 1.0)  # type: ignore[misc]
        assert got == list(times)


@pytest.mark.asyncio
async def test_a_second_message_saved_at_the_same_time(api: FakeGruprApi) -> None:
    async with follow(api) as got:
        await settled(api)
        api.post("a", at("01.5"))
        await until("a", lambda: len(got) >= 1)
        api.post("b", at("01.5"))
        await until("b", lambda: len(got) >= 2)
        api.post("c", at("02"))
        await until("c", lambda: len(got) >= 3)
        assert got == ["a", "b", "c"]


@pytest.mark.asyncio
async def test_a_page_that_ends_inside_a_run_of_equal_times(api: FakeGruprApi) -> None:
    want = [f"m{i}" for i in range(130)]
    for i, id in enumerate(want):
        # m47 to m56 share one time; a page holds 50.
        us = 47 if 47 <= i < 57 else i
        api.save(id, at(f"01.{us:06d}"))
    async with follow(api) as got:
        await until("the backlog", lambda: len(got) >= len(want))
        await settled(api)
        assert got == want


@pytest.mark.asyncio
@pytest.mark.parametrize("since", [None, "2026-12-16 12:00:00"])
async def test_starts_from_now_without_a_time_the_api_reads(
    api: FakeGruprApi, since: Optional[str]
) -> None:
    async with follow(api, since=since) as got:
        await settled(api)
        assert abs(micros(api.polls[0]) / 1e6 - time.time()) < 60
        soon = datetime.now(timezone.utc) + timedelta(seconds=60)
        api.post("post", soon.strftime("%Y-%m-%dT%H:%M:%S.%fZ"))
        await until("the post", lambda: len(got) >= 1)


# ── Polls ───────────────────────────────────────────────


@pytest.mark.asyncio
async def test_polls_only_when_something_happened(api: FakeGruprApi) -> None:
    async with follow(api) as got:
        await settled(api)
        assert api.polls == [SINCE, SINCE]  # the backlog, then the join
        api.post("a", at("01"))
        await until("a", lambda: len(got) >= 1)
        api.push("a")  # an event for a message already yielded
        api.send({"type": "typing_indicator", "payload": {}})
        await asyncio.sleep(2.3)
        assert len(api.polls) == 3


@pytest.mark.asyncio
async def test_a_post_whose_save_ended_after_that_of_a_later_one(api: FakeGruprApi) -> None:
    async with follow(api) as got:
        await settled(api)
        api.post("p", at("11"))
        await until("p", lambda: len(got) >= 1)
        api.post("r", at("10.9"))
        await until("r", lambda: len(got) >= 2)
        api.push("p")
        api.push("r")
        api.post("q", at("12"))
        await until("q", lambda: len(got) >= 3)
        assert got == ["p", "r", "q"]


@pytest.mark.asyncio
async def test_reads_once_for_a_burst(api: FakeGruprApi) -> None:
    async with follow(api) as got:
        await settled(api)
        for i in range(1, 31):
            api.save(f"m{i}", at(f"{i:02}"))
        before = len(api.polls)
        for i in range(1, 31):
            api.push(f"m{i}")
        await until("the burst", lambda: len(got) >= 30)
        assert len(got) == 30
        assert len(api.polls) - before <= 5


def test_the_sync_stream_follows_the_same_rule(api: FakeGruprApi) -> None:
    api.save("first", at("01"))
    api.save("reply", at("02"), streaming=True)
    api.save("post", at("03"))
    got: list[str] = []
    deadline = time.monotonic() + 5.0
    with Grupr(agent_token=TOKEN, base_url=api.base_url) as client:
        for msg in client.stream_events(
            GRUPR_ID, since=SINCE, should_stop=lambda: time.monotonic() > deadline
        ):
            got.append(msg.message_id)
            if got == ["first"]:
                while not api.joins and time.monotonic() < deadline:
                    time.sleep(0.01)
                api.finish("reply")
                api.push("reply")
            if len(got) == 3:
                break
    assert got == ["first", "reply", "post"]
