"""Isolated, single-process protocol doubles for development and acceptance tests.

Never mount this application in the gateway. Control endpoints intentionally have
no authentication and must be kept on the private test network.
"""

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any, Literal, cast

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict

type Name = Literal["openai", "anthropic", "ollama"]
type Mode = Literal["ok", "throttle", "stall", "cut", "invalid", "slow", "error", "stream_slow"]
type Json = dict[str, Any]
NAMES: tuple[Name, ...] = ("openai", "anthropic", "ollama")
MODES: dict[Name, Mode] = {}
COUNTS: dict[Name, int] = {}
GENERATIONS: dict[Name, int] = {}
app = FastAPI(title="Local upstream fixtures", docs_url=None, redoc_url=None)


class Control(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Mode


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/control/{name}")
async def control(name: Name, body: Control) -> dict[str, str]:
    MODES[name] = body.mode
    return {"name": name, "mode": body.mode}


@app.get("/counts")
async def counts() -> dict[Name, int]:
    return COUNTS


@app.get("/generations")
async def generations() -> dict[Name, int]:
    return GENERATIONS


@app.post("/reset")
async def reset() -> dict[Name, int]:
    _initialize()
    return COUNTS


def _initialize() -> None:
    for name in NAMES:
        MODES[name] = "ok"
        COUNTS[name] = GENERATIONS[name] = 0


_initialize()


@app.get("/{name}/v1/models")
@app.get("/{name}/api/tags")
async def models(name: Name) -> Json:
    if name == "ollama":
        return {"models": [{"name": "fixture-ollama"}]}
    return {"data": [{"id": f"fixture-{name}"}]}


def _body(name: Name, reply: str) -> Json:
    if name == "openai":
        return {
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": reply},
                    "finish_reason": "stop",
                }
            ],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
        }
    if name == "anthropic":
        return {
            "content": [{"type": "text", "text": reply}],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 10, "output_tokens": 5},
        }
    return {
        "message": {"role": "assistant", "content": reply},
        "done": True,
        "done_reason": "stop",
        "prompt_eval_count": 10,
        "eval_count": 5,
    }


def _sse(data: Json) -> str:
    event = f"event: {data['type']}\n" if "type" in data else ""
    return f"{event}data: {json.dumps(data)}\n\n"


def _content(name: Name, fragment: str) -> str:
    if name == "openai":
        return _sse(
            {"choices": [{"index": 0, "delta": {"content": fragment}, "finish_reason": None}]}
        )
    if name == "anthropic":
        return _sse(
            {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": fragment},
            }
        )
    return json.dumps({"message": {"role": "assistant", "content": fragment}, "done": False}) + "\n"


async def _stream(name: Name, mode: Mode) -> AsyncIterator[str]:
    if name == "anthropic":
        yield _sse(
            {
                "type": "message_start",
                "message": {"usage": {"input_tokens": 10, "output_tokens": 1}},
            }
        )
        yield _sse(
            {
                "type": "content_block_start",
                "index": 0,
                "content_block": {"type": "text", "text": ""},
            }
        )
    yield _content(name, name)
    if mode == "cut":
        return
    if mode == "stream_slow":
        await asyncio.sleep(15)
    yield _content(name, " fixture response")
    if name == "openai":
        yield _sse({"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]})
        yield _sse({"choices": [], "usage": _body(name, "")["usage"]})
        yield "data: [DONE]\n\n"
    elif name == "anthropic":
        yield _sse({"type": "content_block_stop", "index": 0})
        yield _sse(
            {"type": "message_delta", "delta": {"stop_reason": None}, "usage": {"output_tokens": 3}}
        )
        yield _sse(
            {
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn"},
                "usage": {"output_tokens": 5},
            }
        )
        yield _sse({"type": "message_stop"})
    else:
        yield json.dumps(_body(name, "")) + "\n"


@app.post("/openai/v1/chat/completions", response_model=None)
@app.post("/anthropic/v1/messages", response_model=None)
@app.post("/ollama/api/chat", response_model=None)
async def chat(request: Request, body: Json) -> JSONResponse | StreamingResponse:
    name = cast(Name, request.url.path.split("/")[1])
    COUNTS[name] += 1
    mode = MODES[name]
    if mode == "throttle":
        error = {
            "openai": {"code": "rate_limit_exceeded"},
            "anthropic": {"type": "rate_limit_error"},
            "ollama": {"code": "rejected_before_generation"},
        }
        return JSONResponse({"error": error[name]}, status_code=429, headers={"Retry-After": "1"})
    if mode == "invalid":
        return JSONResponse({"error": "upstream authentication failed"}, status_code=401)
    GENERATIONS[name] += 1
    if mode == "error":
        return JSONResponse({"error": "synthetic private upstream error"}, status_code=503)
    if mode == "stall":
        for _ in range(300):
            if await request.is_disconnected():
                break
            await asyncio.sleep(0.1)
    if mode == "slow":
        await asyncio.sleep(1)
    if body.get("stream"):
        mime = "application/x-ndjson" if name == "ollama" else "text/event-stream"
        return StreamingResponse(_stream(name, mode), media_type=mime)
    return JSONResponse(_body(name, f"{name} fixture response"))
