"""Anthropic Messages with a top-level system instruction and cumulative usage."""

from collections.abc import AsyncIterator

from .contracts import ChatRequest, Event, Route
from .transport import HTTPProvider, Json, as_object, count, decode_object, text, unknown


def _finish(reason: str) -> str:
    return {
        "end_turn": "stop",
        "stop_sequence": "stop",
        "max_tokens": "length",
        "model_context_window_exceeded": "length",
        "refusal": "content_filter",
    }[reason]


def _block(block: Json) -> str:
    if block["type"] != "text":
        raise unknown()
    return text(block["text"])


def _result(content: str, reason: str, usage: Json) -> Event:
    return Event(
        content,
        _finish(reason),
        count(usage.get("input_tokens")),
        count(usage.get("output_tokens")),
    )


class Anthropic(HTTPProvider):
    endpoint = "/v1/messages"
    throttle_codes = frozenset({"rate_limit_error"})

    def headers(self, route: Route) -> dict[str, str]:
        return {"x-api-key": route.api_key, "anthropic-version": "2023-06-01"}

    def payload(self, route: Route, request: ChatRequest, *, stream: bool) -> Json:
        data: Json = {
            "model": route.model,
            "messages": [
                message.model_dump() for message in request.messages if message.role != "system"
            ],
            "max_tokens": request.output_limit,
            "stream": stream,
        }
        if request.messages[0].role == "system":
            data["system"] = request.messages[0].content
        if request.temperature is not None:
            data["temperature"] = request.temperature
        return data

    def parse(self, body: Json) -> Event:
        content = "".join(_block(as_object(block)) for block in body["content"])
        return _result(content, body["stop_reason"], as_object(body.get("usage") or {}))

    async def events(self, frames: AsyncIterator[bytes]) -> AsyncIterator[Event]:
        usage: Json = {}
        reason: str | None = None
        started = False
        active: int | None = None
        async for frame in frames:
            body = decode_object(frame)
            kind = body["type"]
            if kind == "ping":
                continue
            if kind == "error":
                raise unknown()
            if kind == "message_start" and not started:
                started = True
                usage.update(as_object(as_object(body["message"]).get("usage") or {}))
            elif not started:
                raise unknown()
            elif kind == "content_block_start" and active is None and reason is None:
                active = count(body["index"])
                if active is None:
                    raise unknown()
                if fragment := _block(as_object(body["content_block"])):
                    yield Event(fragment)
            elif kind == "content_block_delta" and active is not None and active == body["index"]:
                delta = as_object(body["delta"])
                if delta["type"] != "text_delta":
                    raise unknown()
                if fragment := text(delta["text"]):
                    yield Event(fragment)
            elif kind == "content_block_stop" and active is not None and active == body["index"]:
                active = None
            elif kind == "message_delta" and active is None:
                # Cumulative totals replace prior fields, never add the snapshots.
                usage.update(as_object(body.get("usage") or {}))
                reason = as_object(body["delta"]).get("stop_reason") or reason
            elif kind == "message_stop" and reason and active is None:
                yield _result("", reason, usage)
                return
            else:
                raise unknown()
