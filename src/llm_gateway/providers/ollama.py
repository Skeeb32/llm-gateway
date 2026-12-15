"""Local Ollama chat over newline-delimited JSON."""

from collections.abc import AsyncIterator

from .contracts import ChatRequest, Event, Route
from .transport import HTTPProvider, Json, count, decode_object, text, unknown


class Ollama(HTTPProvider):
    endpoint = "/api/chat"
    sse = False
    models_endpoint = "/api/tags"
    throttle_codes = frozenset({"rejected_before_generation"})

    def payload(self, route: Route, request: ChatRequest, *, stream: bool) -> Json:
        options: Json = {"num_predict": request.output_limit, "num_ctx": route.context}
        if request.temperature is not None:
            options["temperature"] = request.temperature
        return {
            "model": route.model,
            "messages": [message.model_dump() for message in request.messages],
            "options": options,
            "stream": stream,
        }

    def parse_models(self, body: Json) -> list[str]:
        return [text(model["name"]) for model in body["models"]]

    def parse(self, body: Json) -> Event:
        if body["done"] is not True or "error" in body:
            raise unknown()
        reason = {"length": "length", "stop": "stop"}[body["done_reason"]]
        return Event(
            text(body["message"]["content"]),
            reason,
            count(body.get("prompt_eval_count")),
            count(body.get("eval_count")),
        )

    async def events(self, frames: AsyncIterator[bytes]) -> AsyncIterator[Event]:
        async for frame in frames:
            body = decode_object(frame)
            if "error" in body:
                raise unknown()
            if body["done"] is False:
                if fragment := text(body["message"]["content"]):
                    yield Event(fragment)
            else:
                result = self.parse(body)
                if result.text:
                    yield Event(result.text)
                yield Event("", result.finish, result.prompt_tokens, result.completion_tokens)
                return
