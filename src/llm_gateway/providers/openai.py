"""OpenAI Chat Completions, including optional usage-only SSE chunks."""

from collections.abc import AsyncIterator

from .contracts import ChatRequest, Event, Route
from .transport import HTTPProvider, Json, as_object, count, decode_object, text, unknown


def _choice(choices: list[Json]) -> Json:
    if (
        not isinstance(choices, list)
        or len(choices) != 1
        or as_object(choices[0]).get("index", 0) != 0
    ):
        raise unknown()
    return as_object(choices[0])


def _finish(value: object) -> str:
    if not isinstance(value, str) or value not in {"stop", "length", "content_filter"}:
        raise unknown()
    return value


def _result(content: str, finish: str, usage: Json) -> Event:
    return Event(
        content, finish, count(usage.get("prompt_tokens")), count(usage.get("completion_tokens"))
    )


class OpenAI(HTTPProvider):
    endpoint = "/v1/chat/completions"
    throttle_codes = frozenset({"rate_limit_exceeded"})

    def payload(self, route: Route, request: ChatRequest, *, stream: bool) -> Json:
        data: Json = {
            "model": route.model,
            "messages": [message.model_dump() for message in request.messages],
            "max_completion_tokens": request.output_limit,
            "stream": stream,
            "store": False,
        }
        if request.temperature is not None:
            data["temperature"] = request.temperature
        if stream:
            # Accounting needs the final chunk even when the caller declines usage.
            data["stream_options"] = {"include_usage": True}
        return data

    def parse(self, body: Json) -> Event:
        choice = _choice(body["choices"])
        message = as_object(choice["message"])
        finish = _finish(choice["finish_reason"])
        if message.get("refusal"):
            return _result(
                text(message["refusal"]), "content_filter", as_object(body.get("usage") or {})
            )
        value = message.get("content")
        if value is None and finish == "content_filter":
            value = ""
        return _result(text(value), finish, as_object(body.get("usage") or {}))

    async def events(self, frames: AsyncIterator[bytes]) -> AsyncIterator[Event]:
        finish: str | None = None
        refused = False
        usage: Json = {}
        async for frame in frames:
            if frame == b"[DONE]":
                if finish is None:
                    raise unknown()
                yield _result("", "content_filter" if refused else finish, usage)
                return
            body = decode_object(frame)
            if "error" in body:
                raise unknown()
            if body.get("usage") is not None:
                usage = as_object(body["usage"])
            if body["choices"] == [] and usage:
                continue
            if finish is not None:
                raise unknown()
            choice = _choice(body["choices"])
            delta = as_object(choice["delta"])
            if delta.get("refusal"):
                refused = True
                yield Event(text(delta["refusal"]))
            elif delta.get("content") is not None:
                if fragment := text(delta["content"]):
                    yield Event(fragment)
            if choice.get("finish_reason") is not None:
                finish = _finish(choice["finish_reason"])
