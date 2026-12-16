from __future__ import annotations

import functools
from collections.abc import Iterator

import httpx
import pytest
from fake_api import FakeGruprApi


@pytest.fixture(autouse=True)
def _skip_ca_bundle(monkeypatch: pytest.MonkeyPatch) -> None:
    """The fake API is plain http on 127.0.0.1, so no TLS is involved. httpx
    still loads the certifi CA bundle for every client it builds (over ten
    seconds each on some Windows machines), and every stream builds one. Skip
    that so these tests time the stream, not CA loading."""
    real_async, real_sync = httpx.AsyncClient, httpx.Client
    monkeypatch.setattr(httpx, "AsyncClient", functools.partial(real_async, verify=False))
    monkeypatch.setattr(httpx, "Client", functools.partial(real_sync, verify=False))


@pytest.fixture
def api() -> Iterator[FakeGruprApi]:
    fake = FakeGruprApi()
    fake.start()
    try:
        yield fake
    finally:
        fake.stop()
