"""One pipeline for ordinary and streaming chat, with a single response commit point."""

import asyncio
import json
import random
import time
from collections.abc import AsyncIterator, MutableMapping
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from redis.exceptions import RedisError
from starlette.responses import JSONResponse, Response
from starlette.types import Receive, Scope, Send

from . import telemetry as obs
from .controls import Denied, rank
from .providers import ChatRequest, Event, ProviderFailure, Route
from .runtime import Failure, Runtime, Tenant, failure
from .storage import Refused


def charge(route: Route, prompt: int, output: int) -> int:
    return (route.input_rate * prompt + route.output_rate * output + 999_999) // 1_000_000


@dataclass
class Quote:
    tokens: int
    estimate: int
    hold: int


def usage(event: Event) -> dict[str, int] | None:
    if event.prompt_tokens is None or event.completion_tokens is None:
        return None
    return {
        "prompt_tokens": event.prompt_tokens,
        "completion_tokens": event.completion_tokens,
        "total_tokens": event.prompt_tokens + event.completion_tokens,
    }


class ChatResponse(Response):
    """Own the ASGI lifecycle so deadlines and admission leases include streaming."""

    def __init__(
        self, runtime: Runtime, tenant: Tenant, chat: ChatRequest, rid: str, key: str | None
    ):
        super().__init__()
        self.rt, self.tenant, self.chat, self.rid = runtime, tenant, chat, rid
        self.key = key
        self.sent = False
        self.count = 0
        self.started = time.monotonic()
        self.stop = self.started + runtime.settings.deadline
        self.selected = ""
        self.team = "team:" + tenant.id
        self.size = sum(len(m.content.encode()) for m in chat.messages)
        self.cohort = f"{chat.model}:{chat.stream}:{self.size.bit_length() // 3}:{chat.output_limit.bit_length() // 3}"
        self.envelope = {"id": "chatcmpl-" + rid, "created": int(time.time()), "model": chat.model}
        self.outcome = "cancelled"

    def quote(self, name: str) -> Quote:
        t = self.rt.targets[name]
        route = self.rt.routes[name]
        overhead = t.input_overhead + len(self.chat.messages) * t.per_message
        # Each UTF-8 byte is conservatively budgeted as a token for approved byte tokenizers.
        bound = self.size + overhead
        expected = (self.size + 2) // 3 + overhead
        output = self.chat.output_limit
        return Quote(
            bound + output, charge(route, expected, min(output, 128)), charge(route, bound, output)
        )

    async def candidates(self) -> list[str]:
        rt = self.rt
        policy = self.tenant.policy
        if self.chat.model not in policy.models:
            raise Failure("model_forbidden", 403)
        enabled = await rt.enabled()
        eligible = []
        incompatible = False
        for name in policy.routes:
            target = rt.targets[name]
            if self.chat.model not in target.aliases:
                continue
            reason = ""
            if name not in enabled:
                reason = "disabled"
            elif self.quote(name).tokens > target.context or (
                self.chat.temperature is not None and not target.supports_temperature
            ):
                incompatible = True
                reason = "incompatible"
            elif not await rt.limits.eligible(name):
                reason = "circuit_or_cooldown"
            if reason:
                obs.log("route_excluded", provider=name, request_id=self.rid, reason=reason)
            else:
                eligible.append(name)
        if not eligible:
            if incompatible:
                raise Failure("unsupported_request", 400)
            raise Failure("no_eligible_route")
        costs = {n: self.quote(n).estimate for n in eligible}
        p95 = {}
        if policy.mode == "lowest_latency":
            try:
                p95 = await rt.limits.latencies(eligible, self.cohort)
            except RedisError:
                if not rt.settings.redis_soft_fail_open:
                    raise
                obs.degraded.labels("ranking").inc()
        ordered = rank(policy.mode, eligible, costs, p95)
        obs.log(
            "ranked",
            request_id=self.rid,
            policy_version=self.tenant.version,
            mode=policy.mode,
            routes=ordered,
            estimated_costs=costs,
            p95=p95,
        )
        return ordered

    def response_headers(self) -> dict[str, str]:
        return {
            "X-Gateway-Provider": self.selected,
            "X-Gateway-Fallbacks": str(max(0, self.count - 1)),
            "Cache-Control": "no-store",
            "X-Accel-Buffering": "no",
        }

    async def sse(self, send: Send, event: dict[str, Any]) -> None:
        if not self.sent:
            headers = {**self.response_headers(), "Content-Type": "text/event-stream"}
            self.sent = True
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(k.lower().encode(), v.encode()) for k, v in headers.items()],
                }
            )
        await send(
            {
                "type": "http.response.body",
                "body": b"data: " + json.dumps(event).encode() + b"\n\n",
                "more_body": True,
            }
        )

    async def generate(self, route: Route, send: Send) -> Event:
        rt = self.rt
        adapter = rt.registry.get(route.kind)
        started = time.monotonic()
        if not self.chat.stream:
            async with asyncio.timeout(min(rt.settings.first_timeout, self.stop - started)):
                result = await adapter.generate(route, self.chat)
            elapsed = time.monotonic() - started
        else:
            stream = adapter.generate_stream(route, self.chat)
            elapsed = 0.0
            async with aclosing(stream):
                while True:
                    async with asyncio.timeout(
                        rt.settings.idle_timeout if self.sent else rt.settings.first_timeout
                    ):
                        result = await anext(stream)
                    if not self.sent:
                        elapsed = time.monotonic() - started
                        obs.first.labels(route.name).observe(elapsed)
                    if result.text:
                        delta = {"content": result.text}
                        if not self.sent:
                            delta["role"] = "assistant"
                        await self.sse(
                            send,
                            {
                                **self.envelope,
                                "object": "chat.completion.chunk",
                                "choices": [{"index": 0, "delta": delta, "finish_reason": None}],
                            },
                        )
                    if result.finish:
                        break
        try:
            await rt.limits.observe(route.name, self.cohort, elapsed)
        except RedisError:
            obs.degraded.labels("latency").inc()
        return result

    @asynccontextmanager
    async def resources(self, name: str, aid: str, quote: Quote) -> AsyncIterator[list[str]]:
        rt = self.rt
        target = rt.targets[name]
        provider = "provider:" + name
        subjects = []
        result = ["neutral"]
        retry_after: float | None = None
        unused = quote.tokens
        budgeted = False
        async with AsyncExitStack() as stack:
            if not await rt.limits.acquire(name, aid):
                raise Failure("circuit_open")
            try:
                if target.limits:
                    await stack.enter_async_context(rt.lease(provider, aid, target.limits))
                    await rt.limits.reserve_tokens(provider, aid, target.limits, quote.tokens)
                    subjects.append(provider)
                await rt.limits.reserve_tokens(self.team, aid, self.tenant.limits, quote.tokens)
                subjects.append(self.team)
                rate = {
                    "version": target.rate_version,
                    "input": target.input_rate,
                    "output": target.output_rate,
                    "currency": "USD",
                    "per": 1_000_000,
                }
                with obs.span(rt.tracer, "reserve"):
                    await rt.db.reserve(
                        self.tenant.id,
                        self.rid,
                        aid,
                        name,
                        target.model,
                        self.tenant.version,
                        rate,
                        quote.estimate,
                        quote.hold,
                        quote.tokens,
                    )
                    budgeted = True
                    await rt.db.dispatch(aid)
                unused = 0
                self.selected = name
                self.count += 1
                if self.count > 1:
                    obs.fallbacks.labels(name).inc()
                try:
                    yield result
                except ProviderFailure as exc:
                    retry_after = exc.retry_after
                    if not exc.unknown:
                        unused = quote.tokens
                    raise
                finally:
                    if len(result) > 1:
                        unused = max(0, quote.tokens - int(result[1]))
            except BaseException:
                if budgeted and unused == quote.tokens and self.selected != name:
                    await rt.db.settle(aid, 0, 0, 0, "not_dispatched", 0)
                raise
            finally:
                try:
                    await rt.limits.report(name, aid, result[0], retry_after)
                    for subject in subjects:
                        await rt.limits.refund(subject, aid, unused)
                except RedisError:
                    obs.degraded.labels("release").inc()

    async def attempt(self, name: str, send: Send) -> Event:
        rt = self.rt
        route = rt.routes[name]
        aid = uuid4().hex
        quote = self.quote(name)
        with obs.span(
            rt.tracer,
            "provider.attempt",
            provider=name,
            model=route.model,
            attempt_id=aid,
            number=self.count + 1,
        ) as span:
            async with self.resources(name, aid, quote) as result:
                started = time.monotonic()
                event = Event()
                cost = None
                outcome = "outcome_unknown"
                try:
                    try:
                        event = await self.generate(route, send)
                    except TimeoutError as exc:
                        raise ProviderFailure(
                            "outcome_unknown", unknown=True, status=504, unhealthy=True
                        ) from exc
                    result[0] = "success"
                    outcome = "success"
                    if event.prompt_tokens is not None and event.completion_tokens is not None:
                        result.append(str(event.prompt_tokens + event.completion_tokens))
                        cost = charge(route, event.prompt_tokens, event.completion_tokens)
                        obs.tokens.labels(name, "input").inc(event.prompt_tokens)
                        obs.tokens.labels(name, "output").inc(event.completion_tokens)
                        span.set_attribute("tokens", event.prompt_tokens + event.completion_tokens)
                    return event
                except ProviderFailure as exc:
                    outcome = exc.code
                    obs.errors.labels(name, outcome).inc()
                    result[0] = (
                        "failure"
                        if exc.unhealthy
                        else "throttle"
                        if exc.code == "provider_throttled"
                        else "neutral"
                    )
                    if not exc.unknown:
                        cost = 0
                        event = Event(prompt_tokens=0, completion_tokens=0)
                    raise
                finally:
                    duration = time.monotonic() - started
                    obs.latency.labels(name).observe(duration)
                    span.set_attribute("outcome", outcome)
                    obs.log(
                        "attempt",
                        request_id=self.rid,
                        attempt=aid,
                        provider=name,
                        model=route.model,
                        cost=cost,
                        usage=usage(event),
                        outcome=outcome,
                        duration_ms=int(duration * 1000),
                    )
                    with obs.span(rt.tracer, "settle"):
                        await rt.db.settle(
                            aid,
                            cost,
                            event.prompt_tokens,
                            event.completion_tokens,
                            outcome,
                            int(duration * 1000),
                        )

    async def route(self, send: Send) -> Event:
        rt = self.rt
        with obs.span(rt.tracer, "routing", policy_version=self.tenant.version):
            candidates = await self.candidates()
        last: Exception = Failure("no_eligible_route")
        for name in candidates:
            if self.count >= self.tenant.policy.attempts:
                break
            if self.count:
                with obs.span(
                    rt.tracer, "fallback", provider=name, reason=getattr(last, "code", "quota")
                ):
                    delay = random.uniform(0, 0.05 * 2 ** (self.count - 1))
                    if time.monotonic() + delay >= self.stop:
                        break
                    await asyncio.sleep(delay)
            try:
                return await self.attempt(name, send)
            except Refused as exc:
                if exc.code not in {
                    "budget_exceeded",
                    "token_budget_exceeded",
                    "provider_disabled",
                }:
                    raise
                last = exc
            except Denied as exc:
                last = exc
            except Failure as exc:
                if exc.code != "circuit_open":
                    raise
            except ProviderFailure as exc:
                if self.sent or not exc.safe:
                    raise
                last = exc
        raise last

    async def complete(self, scope: Scope, receive: Receive, send: Send) -> None:
        rt = self.rt
        canonical = json.dumps(
            self.chat.model_dump(exclude_none=True), sort_keys=True, separators=(",", ":")
        )
        digest = rt.settings.digest
        claimed = False
        try:
            async with asyncio.timeout(max(0, self.stop - time.monotonic())):
                with obs.span(rt.tracer, "admission"):
                    await rt.db.claim(
                        self.tenant.id,
                        self.rid,
                        digest("idem:" + self.key) if self.key else None,
                        digest("request:" + canonical),
                        key_id=self.tenant.key_id,
                    )
                    claimed = True
                async with rt.lease(self.team, self.rid, self.tenant.limits):
                    event = await self.route(send)
                    if self.chat.stream:
                        base = {**self.envelope, "object": "chat.completion.chunk"}
                        await self.sse(
                            send,
                            {
                                **base,
                                "choices": [
                                    {"index": 0, "delta": {}, "finish_reason": event.finish}
                                ],
                            },
                        )
                        if self.chat.include_usage:
                            await self.sse(send, {**base, "choices": [], "usage": usage(event)})
                        await send({"type": "http.response.body", "body": b"data: [DONE]\n\n"})
                    else:
                        data = {
                            **self.envelope,
                            "object": "chat.completion",
                            "choices": [
                                {
                                    "index": 0,
                                    "message": {"role": "assistant", "content": event.text},
                                    "finish_reason": event.finish,
                                }
                            ],
                            "usage": usage(event),
                        }
                        await JSONResponse(data, headers=self.response_headers())(
                            scope, receive, send
                        )
                    self.outcome = "success"
        except Exception as exc:
            response = failure(exc, self.rid)
            self.outcome = json.loads(bytes(response.body))["error"]["code"]
            if self.sent:
                await self.sse(
                    send,
                    {
                        "error": {"code": self.outcome, "message": "stream interrupted"},
                        "request_id": self.rid,
                    },
                )
                await send({"type": "http.response.body", "body": b""})
            else:
                await response(scope, receive, send)
        finally:
            if claimed:
                try:
                    await rt.db.finish(self.rid, self.outcome)
                except Exception as exc:
                    obs.degraded.labels("finish").inc()
                    obs.log("finish_pending", request_id=self.rid, exception=type(exc).__name__)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        async def watch() -> None:
            while True:
                if (await receive())["type"] == "http.disconnect":
                    return

        obs.active.inc()
        # Stop watching on final response body, before the server signals response completion.
        watcher = asyncio.create_task(watch())

        async def deliver(message: MutableMapping[str, Any]) -> None:
            if message["type"] == "http.response.body" and not message.get("more_body"):
                watcher.cancel()
            await send(message)

        work = asyncio.create_task(self.complete(scope, receive, deliver))
        try:
            done, _ = await asyncio.wait({work, watcher}, return_when=asyncio.FIRST_COMPLETED)
            if watcher in done and not watcher.cancelled():
                work.cancel()
            await asyncio.gather(work, return_exceptions=False)
        except asyncio.CancelledError:
            if not work.cancelled():
                raise
        finally:
            watcher.cancel()
            if not work.done():
                work.cancel()
            await asyncio.gather(work, watcher, return_exceptions=True)
            obs.active.dec()
            elapsed = time.monotonic() - self.started
            obs.duration.observe(elapsed)
            obs.requests.labels(self.outcome).inc()
            obs.log(
                "request",
                request_id=self.rid,
                tenant=self.rt.settings.digest(self.tenant.id)[:16],
                duration_ms=int(elapsed * 1000),
                provider=self.selected,
                attempts=self.count,
                outcome=self.outcome,
            )
