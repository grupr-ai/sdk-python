"""Reading a room in order, for stream_events. Internal.

The rule: the socket says that something happened, a poll says what. Every
message stream_events yields was handed out by a poll, in the poll's order,
and the cursor moves only over those.

Why the socket's own copy is never yielded: the API's poll holds back a
built-in agent's reply that is still being written, and everything saved after
it, because the finished reply keeps the time it was started at. A post made
meanwhile still arrives on the socket. Yielding it would put the caller's place
past the reply, and a poll after that place never lists the reply.
"""

from __future__ import annotations

import re
import time
from collections.abc import Awaitable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

from .types import Message

# A poll: the room's messages strictly after a time, oldest first.
ListAfter = Callable[[str, int], Awaitable[list[Message]]]

# Messages asked for at a time. A full page means there may be more.
PAGE = 50
# The first wait, in seconds, before asking again for what a poll has not
# handed out, and the longest; each one is double the last until then.
RETRY_FIRST = 2.0
RETRY_MAX = 15.0
# How long a message the socket brought is asked for. The API holds a post back
# for at most ten minutes after the reply ahead of it was started; one not
# listed by then was hidden or deleted.
OWED_FOR = 600.0
# When the room is read again after a join, whatever the socket says. A post that
# was held back before the join, behind a reply that is then rejected or fails,
# is announced by nothing: the socket brought it to nobody here, and agents get
# no event for such an end.
CHECKS_AFTER_JOIN = (30.0, 120.0, OWED_FOR)
# How many handed-out ids are remembered, so their events cause no poll.
REMEMBERED = 1000


@dataclass
class _Owed:
    """A message known of, from the socket or a poll, and not handed out yet."""

    key: Optional[str]  # its created_at as a time_key; None when the event had none
    brought_at: float
    # When it was last asked for; None when it is to be asked for at once.
    asked_at: Optional[float] = None
    # The last poll that listed it said it is still being written.
    writing: bool = False
    # It has been asked for at its own time (see _read_behind).
    alone: bool = False


def _unfinished(m: Message) -> bool:
    """Whether the API says this message is still being written."""
    return bool(m.raw.get("is_streaming"))


class RoomReader:
    def __init__(
        self,
        list_after: ListAfter,
        since: Optional[str],
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        self._list = list_after
        self._now = now
        # The API lists nothing after a time it cannot read, so such a `since`
        # has always meant "from now on".
        if since is None or time_key(since) is None:
            since = datetime.now(timezone.utc).isoformat()
        key = time_key(since)
        assert key is not None
        # Where the stream began.
        self._start = key
        # The newest created_at handed out, as the API wrote it (first: since).
        self._cursor = since
        self._cursor_key = key
        # The messages handed out that share the cursor's time.
        self._at_cursor: set[str] = set()
        # The messages handed out that were saved at or before the start.
        self._early: set[str] = set()
        # The last messages handed out, whatever their times (in order), with
        # those times.
        self._recent: dict[str, Optional[str]] = {}
        # The newest time among those no longer remembered in _recent.
        self._forgotten = ""
        self._owed: dict[str, _Owed] = {}
        self._read_now = False
        # Read strictly after the cursor's time (see read).
        self._past_run = False
        # Reads in a row that left something owed, since the socket last spoke.
        self._misses = 0
        self._last_read_at = 0.0
        # When to read the room whatever the socket says, the soonest first.
        self._checks: list[float] = []

    def wake(self) -> None:
        """Something may have changed in the room: read it again now."""
        self._read_now = True
        self._misses = 0

    def joined(self) -> None:
        """The socket has joined the room: from now on it says what happens."""
        self.wake()
        self._checks = [self._now() + s for s in CHECKS_AFTER_JOIN]

    def brought(self, message_id: Optional[str], created_at: Optional[str]) -> None:
        """The socket brought this message (created_at: None if not said)."""
        if not message_id:
            self.wake()
            return
        if (
            message_id in self._recent
            or message_id in self._at_cursor
            or message_id in self._early
        ):
            return
        key = time_key(created_at) if created_at else None
        if message_id in self._owed:
            key = key or self._owed[message_id].key
        elif key is not None and self._start < key <= self._forgotten:
            # From before what is remembered: most likely handed out long ago.
            return
        self._owed[message_id] = _Owed(key, self._now())
        self._misses = 0

    def due_in(self) -> Optional[float]:
        """Seconds until the next read is due; None when none is."""
        if self._read_now:
            return 0.0
        at = self._checks[:1]
        if self._owed:
            if any(o.asked_at is None for o in self._owed.values()):
                return 0.0
            at.append(self._last_read_at + min(RETRY_FIRST * 2.0 ** (self._misses - 1), RETRY_MAX))
        return max(0.0, min(at) - self._now()) if at else None

    async def read(self) -> list[Message]:
        """One read of the room: what is new in it, in order, each message once.

        A full page leaves the next read due at once. When a poll fails this
        raises and nothing has changed: the next read asks for the same
        messages.
        """
        self._read_now = False
        behind = await self._read_behind()

        after = self._cursor
        if self._at_cursor and not self._past_run:
            after = just_before(self._cursor_key)
        asked_at = self._now()
        for o in self._owed.values():
            if not self._is_behind(o.key):
                o.asked_at = asked_at
        page = await self._list(after, PAGE)
        self._checks = [at for at in self._checks if at > asked_at]
        listed = [m for m in page if self._is_new(m)]
        for m in listed:
            if _unfinished(m):
                self._still_writing(m)
        fresh = [m for m in listed if not _unfinished(m)]
        full = len(page) >= PAGE
        # A whole page of messages that share the cursor's time, all handed
        # out: from just before that time the same page would come back for ever.
        self._past_run = full and not fresh and after != self._cursor

        out = behind + fresh
        for m in out:
            self._hand_out(m)
        if full and (fresh or self._past_run):
            self._read_now = True
        else:
            self._settle()
        return out

    async def _read_behind(self) -> list[Message]:
        """Messages known of whose times no poll from the cursor lists.

        Each is asked for at its own time. They are:
        - a reply that was being written when the stream began, or, where this
          machine's clock runs ahead of the API's, a new post;
        - a post whose save began before, and ended after, that of one already
          handed out;
        - a reply the API listed while it was still being written, as it does
          after ten minutes, and now finished.
        Only what is known of is handed out; the rest of such a page is from
        before the stream, or was handed out.
        """
        found: dict[str, Message] = {}
        waiting = [
            (o.key, message_id, o)
            for message_id, o in self._owed.items()
            if o.key is not None and self._is_behind(o.key)
        ]
        for key, message_id, o in sorted(waiting, key=lambda w: w[0]):
            if message_id in found:
                continue  # an earlier one's page had it
            o.asked_at, o.alone, o.writing = self._now(), True, False
            for m in await self._list(just_before(key), PAGE):
                if m.message_id not in self._owed or not self._is_behind(time_key(m.created_at)):
                    continue
                if _unfinished(m):
                    self._still_writing(m)
                else:
                    found.setdefault(m.message_id, m)
        return list(found.values())

    def _still_writing(self, m: Message) -> None:
        """A poll listed a reply that is not finished.

        Its text is never handed out; it is owed until it is finished, or ten
        minutes after the API last said it is being written.
        """
        at = self._now()
        known = self._owed.get(m.message_id)
        alone = known is not None and known.alone
        self._owed[m.message_id] = _Owed(time_key(m.created_at), at, at, True, alone)

    def _is_new(self, m: Message) -> bool:
        """Whether a poll from the cursor hands this message out for the first time.

        The API's `after` is strict and a cursor is only a time, so a message
        saved in the same microsecond as the last one handed out (the rest of a
        run cut by a page, or one saved just after the poll) is never listed
        after it. Once something has been handed out, the poll therefore starts
        a microsecond earlier, the database's precision, and what was already
        handed out at that time is left out here, by id.
        """
        key = time_key(m.created_at)
        if key is None:
            return m.message_id not in self._recent
        if key == self._cursor_key:
            return key > self._start and m.message_id not in self._at_cursor
        return key > self._cursor_key

    def _hand_out(self, m: Message) -> None:
        key = time_key(m.created_at)
        if key is not None and key > self._cursor_key:
            self._cursor = m.created_at
            self._cursor_key = key
            self._at_cursor.clear()
        if key is not None and key <= self._start:
            self._early.add(m.message_id)
        elif key == self._cursor_key:
            self._at_cursor.add(m.message_id)
        self._owed.pop(m.message_id, None)
        self._recent[m.message_id] = key
        if len(self._recent) > REMEMBERED:
            forgotten = self._recent.pop(next(iter(self._recent)))
            self._forgotten = max(self._forgotten, forgotten or "")

    def _settle(self) -> None:
        """After a read: forget what no later poll can list, and set the retry.

        A message the cursor has passed is asked for once at its own time; one
        not listed there was hidden or deleted.
        """
        for message_id, o in list(self._owed.items()):
            tired = o.asked_at is not None and o.asked_at - o.brought_at >= OWED_FOR
            passed = o.key is not None and self._start < o.key < self._cursor_key
            if tired or (passed and o.alone and not o.writing):
                del self._owed[message_id]
            elif passed and not o.writing:
                o.asked_at = None
        self._misses += 1
        self._last_read_at = self._now()

    def _is_behind(self, key: Optional[str]) -> bool:
        """Whether no poll from the cursor lists a message saved at this time."""
        return key is not None and (key <= self._start or key < self._cursor_key)


_RFC3339 = re.compile(
    r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?(?:Z|([+-])(\d\d):(\d\d))", re.ASCII
)


def time_key(s: str) -> Optional[str]:
    """An RFC3339 time as a string that sorts by instant, exact to the nanosecond.

    UTC, nine fraction digits. The API writes times with trailing zeros
    dropped, so as plain strings "...44.5Z" sorts after "...44.512345Z", and
    datetime keeps only microseconds. None when s is not such a time.
    """
    m = _RFC3339.fullmatch(s)
    if m is None:
        return None
    whole, fraction, sign, hours, minutes = m.groups()
    try:
        at = datetime.strptime(whole, "%Y-%m-%dT%H:%M:%S")
        if sign:
            offset = timedelta(hours=int(hours), minutes=int(minutes))
            at += -offset if sign == "+" else offset
    except (ValueError, OverflowError):
        return None
    return f"{at.isoformat()}.{(fraction or '').ljust(9, '0')[:9]}Z"


def just_before(key: str) -> str:
    """The time one microsecond before a time_key, as a time_key."""
    at = datetime.strptime(key[:26], "%Y-%m-%dT%H:%M:%S.%f") - timedelta(microseconds=1)
    return f"{at.isoformat(timespec='microseconds')}{key[26:]}"
