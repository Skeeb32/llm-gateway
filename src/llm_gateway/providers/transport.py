"""Bounded HTTP reads and error classification shared by all HTTP providers."""

import json
from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

from .contracts import ChatRequest, Event, ProviderFailure, Route

type Json = dict[str, Any]
MAX_RESPONSE = 16 * 1024 * 1024
MAX_FRAME = 1024 * 1024


def unknown(status: int = 502) -> ProviderFailure:
    # No evidence that an incomplete or invalid response was unbilled.
    return ProviderFailure("outcome_unknown", unknown=True, status=status, unhealthy=True)


def as_object(value: Any) -> Json:
    if not isinstance(value, dict):
        raise unknown()
    return value


def decode_object(data: bytes) -> Json:
    return as_object(json.loads(data.decode("utf-8")))


def text(value: Any) -> str:
    if not isinstance(value, str):
        raise unknown()
    value.encode("utf-8")  # Reject lone surrogate escapes before starting the stream.
    return value


def count(value: Any) -> int | None:
    if value is None:
        return None
    if type(value) is not int or not 0 <= value <= 2**31 - 1:
        raise unknown()
    return value


def _retry_delay(value: str | None) -> float | None:
    if not value:
        return None
    try:
        if value.isascii() and value.isdecimal():
            return float(min(int(value), 2**31 - 1))
        return max(0.0, (parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds())
    except (ValueError, TypeError, OverflowError):
        return None


async def _chunks(response: httpx.Response, limit: int = MAX_RESPONSE) -> AsyncIterator[bytes]:
    if response.headers.get("Content-Encoding", "identity").lower() != "identity":
        raise unknown()
    async for data in response.aiter_bytes():
        limit -= len(data)
        if limit < 0:
            raise unknown()
        yield data


async def _read(response: httpx.Response, limit: int = MAX_RESPONSE) -> bytes:
    return b"".join([data async for data in _chunks(response, limit)])


async def _lines(response: httpx.Response) -> AsyncIterator[bytes]:
    # Split on ASCII newlines before decoding to preserve fragmented UTF-8.
    buffer = bytearray()
    async for chunk in _chunks(response):
        buffer.extend(chunk)
        start = 0
        while (end := buffer.find(b"\n", start)) != -1:
            if end - start > MAX_FRAME:
                raise unknown()
            yield bytes(buffer[start:end]).removesuffix(b"\r")
            start = end + 1
        del buffer[:start]
        if len(buffer) > MAX_FRAME:
            raise unknown()
    if buffer:
        yield bytes(buffer)


async def _frames(response: httpx.Response, *, sse: bool) -> AsyncIterator[bytes]:
    frame = bytearray()
    async for line in _lines(response):
        if not sse:
            if line.strip():
                yield line
        elif not line and frame:
            yield bytes(frame)
            frame.clear()
        elif line.startswith(b"data:"):
            if frame:
                frame.extend(b"\n")
            frame.extend(line[5:].removeprefix(b" "))
            if len(frame) > MAX_FRAME:
                raise unknown()
        # SSE comments, keepalives and event names carry no chat data.
    # A stream ending inside an SSE frame never commits that frame.


class HTTPProvider(ABC):
    endpoint: str
    models_endpoint = "/v1/models"
    sse = True
    throttle_codes: frozenset[str] = frozenset()

    def __init__(self, client: httpx.AsyncClient):
        self.client = client

    def headers(self, route: Route) -> dict[str, str]:
        return {"Authorization": f"Bearer {route.api_key}"} if route.api_key else {}

    def normalize_error(self, status: int, body: bytes, retry_after: str | None) -> ProviderFailure:
        if status in {401, 403}:
            return ProviderFailure("provider_auth")
        if status in {400, 404, 413, 422}:
            return ProviderFailure("provider_rejected")
        if status == 429:
            try:
                error = as_object(decode_object(body).get("error"))
                # Unrecognized rate limits may come from intermediaries after generation.
                code = error.get("code") or error.get("type")
                if isinstance(code, str) and code in self.throttle_codes:
                    return ProviderFailure(
                        "provider_throttled",
                        safe=True,
                        status=503,
                        retry_after=_retry_delay(retry_after),
                    )
            except (ValueError, ProviderFailure, RecursionError):
                pass
        return unknown(504 if status in {408, 504} else 502)

    @abstractmethod
    def payload(self, route: Route, request: ChatRequest, *, stream: bool) -> Json: ...

    @abstractmethod
    def parse(self, body: Json) -> Event: ...

    @abstractmethod
    def events(self, frames: AsyncIterator[bytes]) -> AsyncIterator[Event]: ...

    @asynccontextmanager
    async def _call(
        self, route: Route, path: str, payload: Json | None = None
    ) -> AsyncIterator[httpx.Response]:
        headers = {"Accept-Encoding": "identity", **self.headers(route)}
        url = route.base_url.rstrip("/") + path
        received = False
        try:
            async with self.client.stream(
                "GET" if payload is None else "POST",
                url,
                headers=headers,
                json=payload,
                follow_redirects=False,
            ) as response:
                received = True
                if response.status_code != 200:
                    body = await _read(response, 65_536) if response.status_code == 429 else b""
                    raise self.normalize_error(
                        response.status_code, body, response.headers.get("Retry-After")
                    )
                yield response
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
            if received:
                raise unknown() from None
            raise ProviderFailure(
                "provider_unreachable", safe=True, status=503, unhealthy=True
            ) from None
        except httpx.TimeoutException:
            raise unknown(504) from None
        except (httpx.HTTPError, ValueError, TypeError, KeyError, IndexError, RecursionError):
            # Never include the upstream error, request or response in the outward exception.
            raise unknown() from None

    def _body(self, route: Route, request: ChatRequest, *, stream: bool) -> Json:
        if request.temperature is not None and not route.supports_temperature:
            raise ProviderFailure("unsupported_temperature", status=400)
        return self.payload(route, request, stream=stream)

    async def generate(self, route: Route, request: ChatRequest) -> Event:
        payload = self._body(route, request, stream=False)
        async with self._call(route, self.endpoint, payload) as response:
            return self.parse(decode_object(await _read(response)))

    async def generate_stream(
        self, route: Route, request: ChatRequest
    ) -> AsyncGenerator[Event, None]:
        payload = self._body(route, request, stream=True)
        async with self._call(route, self.endpoint, payload) as response:
            async for event in self.events(_frames(response, sse=self.sse)):
                yield event
                if event.finish is not None:
                    return
            raise unknown()  # Premature EOF, even if a finish fragment was seen.

    def parse_models(self, body: Json) -> list[str]:
        return [text(model["id"]) for model in body["data"]]

    async def list_models(self, route: Route) -> list[str]:
        async with self._call(route, self.models_endpoint) as response:
            return self.parse_models(decode_object(await _read(response)))

    async def health_check(self, route: Route) -> bool:
        # Reachability only. A paginated model list needn't contain the configured model.
        try:
            await self.list_models(route)
            return True
        except ProviderFailure:
            return False
