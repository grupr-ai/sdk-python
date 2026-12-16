"""RoomReader on a clock the test moves, and the times it compares."""

from __future__ import annotations

import pytest

from grupr import Message
from grupr._room_reader import CHECKS_AFTER_JOIN, OWED_FOR, RoomReader, just_before, time_key


def at(s: str) -> str:
    return f"2026-12-16T12:00:{s}Z"


def msg(id: str, created_at: str, writing: bool = False) -> Message:
    return Message.from_dict({"id": id, "created_at": created_at, "is_streaming": writing})


class Room:
    """A room that answers every poll with `page`."""

    def __init__(self) -> None:
        self.clock = 0.0
        self.page: list[Message] = []
        self.reader = RoomReader(self._list, at("00"), lambda: self.clock)

    async def _list(self, after: str, limit: int) -> list[Message]:
        return self.page

    async def read(self) -> list[str]:
        return [m.message_id for m in await self.reader.read()]


@pytest.mark.asyncio
async def test_asks_again_at_growing_intervals_for_ten_minutes() -> None:
    room = Room()
    await room.read()
    assert room.reader.due_in() is None

    room.reader.brought("held", at("05"))
    waits: list[float] = []
    while (due := room.reader.due_in()) is not None:
        waits.append(due)
        room.clock += due
        assert await room.read() == []
    assert waits[:7] == [0, 2, 4, 8, 15, 15, 15]
    assert max(waits) == 15
    assert OWED_FOR <= room.clock < OWED_FOR + 15

    # Given up on, not skipped: the next read still hands it out.
    room.reader.wake()
    room.page = [msg("held", at("05"))]
    assert await room.read() == ["held"]


@pytest.mark.asyncio
async def test_something_new_is_read_at_once_and_restarts_the_intervals() -> None:
    room = Room()
    room.reader.brought("a", at("05"))
    for want in (0, 2, 4):
        assert room.reader.due_in() == want
        room.clock += want
        await room.read()
    room.reader.brought("b", at("06"))
    assert room.reader.due_in() == 0
    await room.read()
    assert room.reader.due_in() == 2


@pytest.mark.asyncio
async def test_asks_once_at_its_own_time_for_a_message_the_room_has_moved_past() -> None:
    room = Room()
    room.reader.brought("hidden", at("05"))
    await room.read()
    room.page = [msg("next", at("06"))]
    room.reader.brought("next", at("06"))
    assert await room.read() == ["next"]
    assert room.reader.due_in() == 0
    assert await room.read() == []
    assert room.reader.due_in() is None

    # Its save began before that of `next`, and ended after it.
    room.page = [msg("late", at("05.5")), msg("next", at("06"))]
    room.reader.brought("late", at("05.5"))
    assert await room.read() == ["late"]
    assert room.reader.due_in() is None
    room.reader.brought("late", at("05.5"))
    assert room.reader.due_in() is None


@pytest.mark.asyncio
async def test_a_reply_still_being_written_is_handed_out_only_once_finished() -> None:
    room = Room()
    room.page = [msg("reply", at("05"), writing=True), msg("post", at("06"))]
    room.reader.brought("post", at("06"))
    assert await room.read() == ["post"]
    for _ in range(100):
        room.clock += room.reader.due_in() or 0
        assert await room.read() == []
    assert room.clock > OWED_FOR  # owed for as long as it is being written
    room.page = [msg("reply", at("05")), msg("post", at("06"))]
    room.reader.brought("reply", None)  # an event that gives no time
    assert room.reader.due_in() == 0
    assert await room.read() == ["reply"]
    assert room.reader.due_in() is None


@pytest.mark.asyncio
async def test_nothing_twice_when_events_come_after_a_thousand_others() -> None:
    room = Room()
    times = [at(f"01.{i:06}") for i in range(1300)]
    for i, when in enumerate(times):
        room.page = [msg(f"m{i}", when)]
        room.reader.wake()
        assert await room.read() == [f"m{i}"]
    for i, when in enumerate(times):
        room.reader.brought(f"m{i}", when)
    assert room.reader.due_in() is None


@pytest.mark.asyncio
async def test_gives_up_on_a_reply_no_longer_listed() -> None:
    room = Room()
    room.page = [msg("reply", at("05"), writing=True), msg("post", at("06"))]
    room.reader.brought("post", at("06"))
    await room.read()
    room.page = [msg("post", at("06"))]
    room.clock += room.reader.due_in() or 0
    assert await room.read() == []
    assert room.reader.due_in() is None


@pytest.mark.asyncio
async def test_reads_again_three_times_after_a_join() -> None:
    room = Room()
    room.reader.joined()
    assert room.reader.due_in() == 0
    await room.read()
    reads: list[float] = []
    while (due := room.reader.due_in()) is not None:
        room.clock += due
        reads.append(room.clock)
        await room.read()
    assert reads == list(CHECKS_AFTER_JOIN)


@pytest.mark.asyncio
async def test_an_event_that_follows_the_message_itself_owes_nothing() -> None:
    room = Room()
    room.page = [msg("reply", at("05"))]
    room.reader.brought("reply", None)
    assert await room.read() == ["reply"]
    room.reader.brought("reply", at("09"))
    assert room.reader.due_in() is None


@pytest.mark.asyncio
async def test_a_failed_poll_hands_out_nothing_and_forgets_nothing() -> None:
    fail = True
    early = msg("early", "2026-12-16T11:59:59Z")

    async def list_after(after: str, limit: int) -> list[Message]:
        if after < at("00"):
            return [early]
        if fail:
            raise RuntimeError("fake failure")
        return [msg("a", at("01"))]

    reader = RoomReader(list_after, at("00"))
    reader.brought("early", early.created_at)
    with pytest.raises(RuntimeError):
        await reader.read()
    fail = False
    assert [m.message_id for m in await reader.read()] == ["early", "a"]
    assert reader.due_in() is None


def test_time_key_sorts_by_instant_to_the_nanosecond() -> None:
    in_order = [
        "2026-12-16T12:00:44Z",
        "2026-12-16T12:00:44.000001Z",
        "2026-12-16T12:00:44.5Z",
        "2026-12-16T12:00:44.512345Z",
        "2026-12-16T12:00:44.512345001Z",
        "2026-12-16T07:00:44.52-05:00",
        "2026-12-16T12:00:45Z",
    ]
    keys = [time_key(s) or "" for s in in_order]
    assert keys == sorted(set(keys))
    assert time_key("2026-12-16T12:00:44.50Z") == time_key("2026-12-16T12:00:44.5+00:00")


@pytest.mark.parametrize(
    "s",
    [
        "",
        "now",
        "2026-12-16",
        "2026-12-16T12:00:44",
        "2026-12-16 12:00:44Z",
        "2026-13-16T12:00:44Z",
        "2026-12-16T12:00:44Z\n",
    ],
)
def test_time_key_is_none_for_what_the_api_would_not_read(s: str) -> None:
    assert time_key(s) is None


def test_just_before_steps_back_a_microsecond() -> None:
    half = time_key("2026-12-16T12:00:44.5Z")
    year = time_key("2027-01-01T00:00:00Z")
    assert half and year
    assert just_before(half) == "2026-12-16T12:00:44.499999000Z"
    assert just_before(year) == "2026-12-31T23:59:59.999999000Z"
