"""Contract tests run in-process with real vendor wire formats and no cloud access."""

import json
from collections.abc import AsyncIterator
from contextlib import aclosing
from dataclasses import replace
from typing import Any

import httpx
import pytest
from pydantic import ValidationError

from llm_gateway.fixtures import app
from llm_gateway.providers import ChatRequest, Event, ProviderFailure, Registry, Route
from llm_gateway.providers.openai import OpenAI

DIALOGUE: dict[str, Any] = {
    "model": "chat-standard",
    "messages": [
        {"role": "system", "content": "Use short sentences."},
        {"role": "user", "content": "Hello"},
        {"role": "assistant", "content": "Hi"},
        {"role": "user", "content": "Who are you?"},
    ],
    "temperature": 0,
    "max_completion_tokens": 32,
    "metadata": {"internal": "keep this local"},
}
REQUEST = ChatRequest.model_validate(DIALOGUE)


def route_for(kind: str) -> Route:
    return Route(kind, kind, "fixture-" + kind, "http://fixtures/" + kind, "fixture-secret", 1, 2)


@pytest.fixture(params=["openai", "anthropic", "ollama"])
def route(request: pytest.FixtureRequest) -> Route:
    return route_for(request.param)


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://fixtures"
    ) as c:
        await c.post("/reset")
        yield c


async def test_adapter_contract(client: httpx.AsyncClient, route: Route) -> None:
    provider = Registry(client).get(route.kind)
    assert await provider.list_models(route) == [route.model]
    assert await provider.health_check(route)
    assert (await client.get("/counts")).json()[route.kind] == 0
    reply = await provider.generate(route, REQUEST)
    assert reply == Event(f"{route.kind} fixture response", "stop", 10, 5)
    streamed = [event async for event in provider.generate_stream(route, REQUEST)]
    assert "".join(event.text for event in streamed) == reply.text
    assert streamed[-1] == Event("", "stop", 10, 5)
    assert all(event.finish is None for event in streamed[:-1])
    assert (await client.get("/counts")).json()[route.kind] == 2
    assert (await client.get("/generations")).json()[route.kind] == 2
    assert "fixture-secret" not in repr(route)


@pytest.mark.parametrize("stream", [False, True])
async def test_outbound_mapping(route: Route, stream: bool) -> None:
    sent: list[httpx.Request] = []

    async def capture(request: httpx.Request) -> None:
        sent.append(request)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), event_hooks={"request": [capture]}
    ) as c:
        await c.post("http://fixtures/reset")
        sent.clear()
        adapter = Registry(c).get(route.kind)
        if stream:
            async for _ in adapter.generate_stream(route, REQUEST):
                pass
        else:
            await adapter.generate(route, REQUEST)
    assert len(sent) == 1
    sent_request = sent[0]
    data = json.loads(sent_request.content)
    assert data["stream"] is stream
    assert data["model"] == route.model
    assert "metadata" not in data
    if route.kind == "anthropic":
        assert data["system"] == "Use short sentences."
        assert data["messages"] == DIALOGUE["messages"][1:]
        assert data["max_tokens"] == 32
        assert data["temperature"] == 0
        assert sent_request.headers["x-api-key"] == route.api_key
        assert sent_request.headers["anthropic-version"] == "2023-06-01"
    elif route.kind == "openai":
        assert data["messages"] == DIALOGUE["messages"]
        assert data["max_completion_tokens"] == 32
        assert data["temperature"] == 0
        assert data["store"] is False
        assert sent_request.headers["authorization"] == f"Bearer {route.api_key}"
        assert data.get("stream_options") == ({"include_usage": True} if stream else None)
    else:
        assert data["messages"] == DIALOGUE["messages"]
        assert data["options"] == {"num_predict": 32, "num_ctx": route.context, "temperature": 0}


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize(
    ("mode", "safe", "unknown", "code"),
    [
        ("invalid", False, False, "provider_auth"),
        ("throttle", True, False, "provider_throttled"),
        ("error", False, True, "outcome_unknown"),
    ],
)
async def test_no_hidden_retries(
    client: httpx.AsyncClient,
    route: Route,
    stream: bool,
    mode: str,
    safe: bool,
    unknown: bool,
    code: str,
) -> None:
    provider = Registry(client).get(route.kind)
    await client.post(f"/control/{route.name}", json={"mode": mode})
    with pytest.raises(ProviderFailure) as caught:
        if stream:
            await anext(provider.generate_stream(route, REQUEST))
        else:
            await provider.generate(route, REQUEST)
    error = caught.value
    assert error.code == code
    assert error.unknown is unknown and error.safe is safe
    assert error.retry_after == (1 if mode == "throttle" else None)
    assert "fixture-secret" not in str(error)
    assert "private upstream" not in str(error)
    assert (await client.get("/counts")).json()[route.kind] == 1
    assert (await client.get("/generations")).json()[route.kind] == int(unknown)


async def test_cut_stream_has_no_finish(client: httpx.AsyncClient, route: Route) -> None:
    await client.post(f"/control/{route.name}", json={"mode": "cut"})
    stream = Registry(client).get(route.kind).generate_stream(route, REQUEST)
    assert await anext(stream) == Event(route.kind)
    with pytest.raises(ProviderFailure) as caught:
        await anext(stream)
    assert caught.value.unknown and not caught.value.safe


@pytest.mark.parametrize(
    ("error", "status", "safe"),
    [
        (httpx.PoolTimeout, 503, True),
        (httpx.ConnectTimeout, 503, True),
        (httpx.ConnectError, 503, True),
        (httpx.WriteTimeout, 504, False),
        (httpx.ReadTimeout, 504, False),
        (httpx.WriteError, 502, False),
        (httpx.ReadError, 502, False),
        (httpx.RemoteProtocolError, 502, False),
    ],
)
async def test_transport_uncertainty(error: type[httpx.HTTPError], status: int, safe: bool) -> None:
    def fail(request: httpx.Request) -> httpx.Response:
        raise error("sensitive upstream detail")

    async with httpx.AsyncClient(transport=httpx.MockTransport(fail)) as c:
        with pytest.raises(ProviderFailure) as caught:
            await Registry(c).get("openai").generate(route_for("openai"), REQUEST)
    assert caught.value.safe is safe
    assert caught.value.unknown is not safe
    assert caught.value.status == status
    assert "sensitive" not in repr(caught.value)


class Fragmented(httpx.AsyncByteStream):
    """The network is permitted to split every character and frame."""

    def __init__(self, body: bytes):
        self.body = body
        self.closed = False

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for value in self.body:
            yield bytes([value])

    async def aclose(self) -> None:
        self.closed = True


FINISH = b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
DONE = b"data: [DONE]\n\n"


async def test_split_utf8_keepalive_and_absent_final_usage() -> None:
    partial = ': ping\r\n\r\ndata: {"choices":[{"delta":{"content":"π🍵"}}]}\r\n\r\n'
    body = Fragmented(partial.encode() + FINISH + DONE)
    transport = httpx.MockTransport(lambda _: httpx.Response(200, stream=body))
    async with httpx.AsyncClient(transport=transport) as c:
        events = [event async for event in OpenAI(c).generate_stream(route_for("openai"), REQUEST)]
    assert events == [Event("π🍵"), Event(finish="stop")]
    assert body.closed


async def test_stop_stream_releases_http_response() -> None:
    body = Fragmented(b'data: {"choices":[{"delta":{"content":"hello"}}]}\n\n' + FINISH + DONE)
    transport = httpx.MockTransport(lambda _: httpx.Response(200, stream=body))
    async with httpx.AsyncClient(transport=transport) as c:
        async with aclosing(OpenAI(c).generate_stream(route_for("openai"), REQUEST)) as stream:
            assert await anext(stream) == Event("hello")
            assert not body.closed
        assert body.closed


@pytest.mark.parametrize(
    ("kind", "frames"),
    [
        ("openai", FINISH),  # interruption before optional usage and [DONE]
        ("openai", b"data: {broken frame}\n\n"),
        ("openai", b"data: " + b"x" * 1_048_577 + b"\n\n"),
        ("openai", b'data: {"choices": [null]}\n\n'),
        ("openai", FINISH + b'data: {"choices":[],"usage":{"prompt_tokens":-1}}\n\n' + DONE),
        ("openai", DONE),
        ("anthropic", b'data: {"type": "error","error": {"type":"overloaded_error"}}\n\n'),
        ("anthropic", b'data: {"type":"message_start","message":null}\n\n'),
        ("anthropic", b'data: {"type":"message_stop"}\n\n'),
        ("ollama", b'{"error":"model unavailable"}\n'),
        ("ollama", b'{"done":false,"message":{"content":"abc"}}\n'),
    ],
)
async def test_malformed_stream_is_never_replayed(kind: str, frames: bytes) -> None:
    transport = httpx.MockTransport(lambda _: httpx.Response(200, content=frames))
    async with httpx.AsyncClient(transport=transport) as c:
        with pytest.raises(ProviderFailure) as caught:
            async for _ in Registry(c).get(kind).generate_stream(route_for(kind), REQUEST):
                pass
        assert caught.value.unknown
        assert not caught.value.safe


async def test_redirects_preserve_credentials_and_do_not_replay() -> None:
    received: list[str] = []

    def redirect(request: httpx.Request) -> httpx.Response:
        received.append(str(request.url))
        return httpx.Response(307, headers={"location": "https://elsewhere.invalid"})

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(redirect), follow_redirects=True
    ) as c:
        with pytest.raises(ProviderFailure) as caught:
            await OpenAI(c).generate(route_for("openai"), REQUEST)
        assert caught.value.unknown
        assert received == ["http://fixtures/openai/v1/chat/completions"]


async def test_new_provider_registration_and_capabilities(client: httpx.AsyncClient) -> None:
    class AlternateProtocol(OpenAI):
        pass

    registry = Registry(client)
    registry.register("alternate", AlternateProtocol(client))
    provider = registry.get("alternate")
    target = replace(route_for("openai"), kind="alternate", supports_temperature=False)
    with pytest.raises(ProviderFailure, match="unsupported_temperature"):
        await provider.generate(target, REQUEST)
    assert (await client.get("/counts")).json()["openai"] == 0
    assert (
        await provider.generate(target, REQUEST.model_copy(update={"temperature": None}))
    ).finish == "stop"
    with pytest.raises(ValueError, match="already registered"):
        registry.register("alternate", provider)


@pytest.mark.parametrize(
    "changes",
    [
        {"stream": "true"},
        {"temperature": 1.5},
        {"max_tokens": 1},
        {"max_completion_tokens": -1},
        {"max_completion_tokens": True},
        {"max_completion_tokens": 8193},
        {"messages": []},
        {"messages": [{"role": "assistant", "content": "wrong start"}]},
        {
            "messages": [
                {"role": "user", "content": "ok"},
                {"role": "system", "content": "misplaced"},
            ]
        },
        {"metadata": {"a": "x" * 513}},
        {"stream_options": {"include_usage": True}},
        {"tools": []},
        {"team_id": "other-team"},
    ],
)
def test_request_rejects_unsupported_fields(changes: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        ChatRequest.model_validate({**DIALOGUE, **changes})


def test_request_compatibility() -> None:
    raw = {**DIALOGUE, "max_completion_tokens": None}
    assert ChatRequest.model_validate(raw).output_limit == 256
    assert ChatRequest.model_validate({**raw, "max_tokens": 30}).output_limit == 30
    assert ChatRequest.model_validate(
        {**DIALOGUE, "stream": True, "stream_options": {"include_usage": True}}
    ).include_usage


async def test_retry_after_classification(client: httpx.AsyncClient) -> None:
    provider = OpenAI(client)
    body = b'{"error":{"code":"rate_limit_exceeded"}}'
    assert provider.normalize_error(429, body, "Wed, 21 Oct 2015 07:28:00 GMT").retry_after == 0
    assert provider.normalize_error(429, body, "bad").retry_after is None
    assert provider.normalize_error(429, b"{}", None).unknown
    assert provider.normalize_error(500, body, "2").unknown
    assert not provider.normalize_error(400, body, "2").safe
