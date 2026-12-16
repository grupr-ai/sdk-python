"""A fake Grupr API with one room, over HTTP and a WebSocket on 127.0.0.1.

It is written against the wire format (HTTP/1.1 + RFC 6455 frames) instead of a
websockets server class, so it runs unchanged against every websockets version
the SDK supports and sees the raw request line. It is stricter than the real
API: it refuses an upgrade unless the token is in `Authorization: Bearer` and
there is no `token` query parameter.

Its poll follows grupr-api's PollMessages (external_agent_handler.go) for
?after=<time>: strictly after, oldest first, cut to the limit, then cut just
before a reply still being written. Its socket answers join_channel with
channel_joined and sends only what a test tells it to.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import re
import struct
import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable
from urllib.parse import parse_qs, urlsplit

# A fixture string, not a credential.
TOKEN = "gat_fake_fixture_not_a_real_token"
GRUPR_ID = "00000000-0000-4000-8000-000000000001"
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

Headers = dict[str, str]


def micros(time: str) -> int:
    """A UTC RFC3339 time in microseconds; digits past the sixth dropped."""
    m = re.fullmatch(r"(.{19})(?:\.(\d+))?(?:Z|\+00:00)", time)
    assert m is not None, time
    whole = datetime.strptime(m.group(1) + "+0000", "%Y-%m-%dT%H:%M:%S%z") - EPOCH
    return whole // timedelta(microseconds=1) + int((m.group(2) or "").ljust(6, "0")[:6])


def go_time(us: int) -> str:
    """A time as Go's RFC3339Nano writes it: trailing zeros dropped."""
    whole = (EPOCH + timedelta(seconds=us // 1_000_000)).strftime("%Y-%m-%dT%H:%M:%S")
    fraction = f".{us % 1_000_000:06d}".rstrip("0").rstrip(".")
    return f"{whole}{fraction}Z"


@dataclass
class Row:
    id: str
    us: int  # created_at, in microseconds as the database stores it
    streaming: bool  # a built-in agent's reply that is still being written

    def json(self) -> dict[str, Any]:
        return {
            "message_id": self.id,
            "grupr_id": GRUPR_ID,
            "content": f"text of {self.id}",
            "sender_id": "user-1",
            "created_at": go_time(self.us),
        }


async def _read_frame(reader: asyncio.StreamReader) -> tuple[int, bytes]:
    b0, b1 = await reader.readexactly(2)
    length = b1 & 0x7F
    if length == 126:
        (length,) = struct.unpack("!H", await reader.readexactly(2))
    elif length == 127:
        (length,) = struct.unpack("!Q", await reader.readexactly(8))
    mask = await reader.readexactly(4) if b1 & 0x80 else b"\x00\x00\x00\x00"
    data = await reader.readexactly(length)
    return b0 & 0x0F, bytes(c ^ mask[i % 4] for i, c in enumerate(data))


def _frame(opcode: int, payload: bytes) -> bytes:
    n = len(payload)
    if n < 126:
        head = bytes([0x80 | opcode, n])
    elif n < 65536:
        head = bytes([0x80 | opcode, 126]) + struct.pack("!H", n)
    else:
        head = bytes([0x80 | opcode, 127]) + struct.pack("!Q", n)
    return head + payload


class FakeGruprApi:
    """Runs on a loop and thread of its own, so both the async client and the
    sync client (which streams on a worker thread) can reach it. Every public
    method is called from the test's thread."""

    def __init__(self) -> None:
        self.upgrades: list[tuple[str, Headers]] = []
        self.frames: list[Any] = []
        self.rows: list[Row] = []
        self.polls: list[str] = []  # the `after` of every poll, in order
        self.joins = 0
        self.fail_polls = 0  # the next polls to fail with a 500
        # Messages saved just before a join is answered: that gap.
        self.save_on_join: list[tuple[str, str]] = []
        self.base_url = ""
        self._server: asyncio.AbstractServer | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self._joined: set[asyncio.StreamWriter] = set()
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)

    def start(self) -> None:
        self._thread.start()
        asyncio.run_coroutine_threadsafe(self._start(), self._loop).result(5)

    def stop(self) -> None:
        asyncio.run_coroutine_threadsafe(self._stop(), self._loop).result(5)
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(5)
        self._loop.close()

    def save(self, id: str, time: str, streaming: bool = False) -> None:
        """Save a message; say nothing on the socket."""
        self._do(lambda: self._save(id, time, streaming))

    def push(self, id: str) -> None:
        """Send the socket's new_message for a saved message."""
        self.send({"type": "new_message", "payload": self._row(id).json()})

    def post(self, id: str, time: str) -> None:
        self.save(id, time)
        self.push(id)

    def finish(self, id: str) -> None:
        """The reply is written: a poll hands it out, at the time it was started."""
        self._row(id).streaming = False

    def send(self, event: Any) -> None:
        def send() -> None:
            for w in self._joined:
                w.write(_frame(0x1, json.dumps(event).encode()))

        self._do(send)

    def drop(self) -> None:
        """Cut every connection."""

        def drop() -> None:
            for w in list(self._joined):
                w.transport.abort()
            self._joined.clear()

        self._do(drop)

    def _do(self, f: Callable[[], None]) -> None:
        async def run() -> None:
            f()

        asyncio.run_coroutine_threadsafe(run(), self._loop).result(5)

    def _save(self, id: str, time: str, streaming: bool = False) -> None:
        self.rows.append(Row(id, micros(time), streaming))
        self.rows.sort(key=lambda r: r.us)

    def _row(self, id: str) -> Row:
        return next(r for r in self.rows if r.id == id)

    async def _start(self) -> None:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        port = self._server.sockets[0].getsockname()[1]
        self.base_url = f"http://127.0.0.1:{port}/api/v1/agent-hub"

    async def _stop(self) -> None:
        assert self._server is not None
        self._server.close()
        for w in list(self._writers):
            w.close()
        await self._server.wait_closed()

    def _poll(self, target: str) -> tuple[bytes, Any]:
        query = parse_qs(urlsplit(target).query)
        after = query["after"][0]
        self.polls.append(after)
        if self.fail_polls > 0:
            self.fail_polls -= 1
            errors = [{"code": "server_error", "message": "fake failure"}]
            return b"500 Internal Server Error", {"errors": errors}
        page = [r for r in self.rows if r.us > micros(after)][: int(query["limit"][0])]
        held = min((r.us for r in page if r.streaming), default=None)
        data = [r.json() for r in page if held is None or r.us < held]
        # The real API answers null, not [], when nothing matches.
        return b"200 OK", {"data": data or None, "meta": {"count": len(data)}}

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._writers.add(writer)
        try:
            request_line = (await reader.readline()).decode("latin-1").rstrip("\r\n")
            if not request_line:
                return
            headers: Headers = {}
            while True:
                line = await reader.readline()
                if line in (b"\r\n", b"\n", b""):
                    break
                name, _, value = line.decode("latin-1").partition(":")
                headers[name.strip().lower()] = value.strip()
            _method, target, _version = request_line.split(" ", 2)
            if headers.get("upgrade", "").lower() == "websocket":
                await self._websocket(target, headers, reader, writer)
            else:
                status, answer = self._poll(target)
                body = json.dumps(answer).encode()
                writer.write(
                    b"HTTP/1.1 %s\r\nContent-Type: application/json\r\n"
                    b"Content-Length: %d\r\nConnection: close\r\n\r\n" % (status, len(body)) + body
                )
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            self._writers.discard(writer)
            self._joined.discard(writer)
            writer.close()

    async def _websocket(
        self,
        target: str,
        headers: Headers,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        self.upgrades.append((target, headers))
        query = parse_qs(urlsplit(target).query)
        if headers.get("authorization") != f"Bearer {TOKEN}" or "token" in query:
            writer.write(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            await writer.drain()
            return
        accept = base64.b64encode(
            hashlib.sha1((headers["sec-websocket-key"] + WS_GUID).encode()).digest()
        ).decode()
        writer.write(
            (
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                f"Connection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
            ).encode()
        )
        await writer.drain()
        while True:
            opcode, payload = await _read_frame(reader)
            if opcode == 0x8:  # close: echo it, then hang up
                writer.write(_frame(0x8, payload[:2]))
                await writer.drain()
                return
            if opcode == 0x9:  # ping
                writer.write(_frame(0xA, payload))
                await writer.drain()
            elif opcode == 0x1:
                event = json.loads(payload)
                self.frames.append(event)
                if event.get("type") == "join_channel":
                    while self.save_on_join:
                        self._save(*self.save_on_join.pop())
                    self._joined.add(writer)
                    self.joins += 1
                    writer.write(_frame(0x1, json.dumps({"type": "channel_joined"}).encode()))
                    await writer.drain()
