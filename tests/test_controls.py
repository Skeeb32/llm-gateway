"""Use isolated Redis namespaces and two independently pooled clients per integration test."""

import asyncio
import os
from collections.abc import AsyncIterator, Awaitable
from typing import cast
from uuid import uuid4

import pytest
from pydantic import ValidationError
from redis.asyncio import Redis

from llm_gateway.controls import Controls, Denied, Limit, rank

Routes = ["openai", "anthropic"]
Costs = {"openai": 900, "anthropic": 500, "ollama": 0}
Latencies = {"openai": 0.180, "anthropic": 0.420, "ollama": 0.01}


@pytest.mark.parametrize(
    ("policy", "expected"),
    [
        ("lowest_cost", ["anthropic", "openai"]),
        ("lowest_latency", ["openai", "anthropic"]),
        ("required_provider", ["openai"]),
        ("ordered", ["openai", "anthropic"]),
    ],
)
def test_filtered_routes_only(policy: str, expected: list[str]) -> None:
    assert rank(policy, Routes, Costs, Latencies) == expected
    assert rank(policy, [], Costs, Latencies) == []


def test_ranking_stability_and_missing_data() -> None:
    assert rank("lowest_latency", Routes, Costs, {"anthropic": 0.1}) == Routes
    priority = ["openai", "anthropic"]
    tied = dict.fromkeys(priority, 22)
    assert rank("lowest_cost", priority, tied, {}) == priority
    with pytest.raises(ValueError):
        rank("unknown", Routes, Costs, Latencies)


@pytest.mark.parametrize("field", ["rpm", "rph", "tpm", "concurrency", "burst_tpm", "unknown"])
def test_invalid_limit(field: str) -> None:
    with pytest.raises(ValidationError):
        Limit.model_validate({field: 0})


type Pair = tuple[Controls, Controls, Redis]


@pytest.fixture
async def pair() -> AsyncIterator[Pair]:
    url = os.getenv("TEST_REDIS_URL")
    if not url:
        pytest.skip("TEST_REDIS_URL required")
    ns = "test-" + uuid4().hex
    async with (
        Redis.from_url(url, decode_responses=True) as a,
        Redis.from_url(url, decode_responses=True) as b,
    ):
        try:
            yield Controls(a, ns), Controls(b, ns), a
        finally:
            # Each test only owns its randomized namespace.
            async for key in a.scan_iter(match=ns + ":*"):
                await a.delete(key)


@pytest.mark.integration
@pytest.mark.parametrize("dimension", ["rpm", "rph", "concurrency", "tpm"])
async def test_one_winner(pair: Pair, dimension: str) -> None:
    a, b, _ = pair
    limits = Limit.model_validate({dimension: 1})
    gate = asyncio.Barrier(2)

    async def contender(controls: Controls, attempt: str) -> str:
        await gate.wait()
        try:
            if dimension == "tpm":
                await controls.reserve_tokens("team", attempt, limits, 1)
            else:
                await controls.admit("team", attempt, limits)
        except Denied as exc:
            assert exc.headers["RateLimit-Remaining"] == "0"
            assert exc.headers["RateLimit-Limit"] == "1"
            assert int(exc.headers["Retry-After"]) > 0
            return exc.reason
        return "accepted"

    results = await asyncio.gather(contender(a, "a"), contender(b, "b"))
    assert sorted(results) == ["accepted", dimension]
    await a.admit("other", "a", limits)
    await b.reserve_tokens("other", "b", limits, 1)


@pytest.mark.integration
async def test_renew_expiry_late_release_and_atomic_denial(pair: Pair) -> None:
    a, b, redis = pair
    limits = Limit(concurrency=1, rpm=2, rph=2)
    await a.admit("team", "winner", limits)
    await a.admit("team", "winner", limits)
    assert await a.renew("team", "winner")
    with pytest.raises(Denied, match="concurrency"):
        await b.admit("team", "other", limits)
    # Backdate the exact lease under test. No real sleeps or clock patching.
    await redis.zadd(a._prefix("limit", "team") + "leases", {"winner": 1})
    assert not await a.renew("team", "winner")
    await b.admit("team", "new", limits)
    await a.release("team", "winner")
    assert await b.renew("team", "new")
    await b.release("team", "new")
    assert not await b.renew("team", "new")
    with pytest.raises(Denied, match="rpm"):
        await b.admit("team", "third", limits)


@pytest.mark.integration
async def test_elapsed_refill_and_stable_burst(pair: Pair) -> None:
    a, b, redis = pair
    limits = Limit(rpm=2, burst_rpm=1)
    await a.admit("team", "1", limits)
    with pytest.raises(Denied, match="rpm"):
        await b.admit("team", "2", limits)
    await cast(
        Awaitable[int], redis.hincrby(a._prefix("limit", "team") + "minute", "time", -30_000)
    )
    await b.admit("team", "3", limits)
    with pytest.raises(Denied, match="rpm"):
        await a.admit("team", "4", limits)


@pytest.mark.integration
async def test_retry_and_refund_are_idempotent(pair: Pair) -> None:
    a, b, _ = pair
    limits = Limit(tpm=10)
    await a.reserve_tokens("team", "id", limits, 7)
    await b.reserve_tokens("team", "id", limits, 7)
    await a.reserve_tokens("team", "paid", limits, 3)
    await asyncio.gather(a.refund("team", "id", 2), b.refund("team", "id", 2))
    with pytest.raises(Denied, match="tpm"):
        await a.reserve_tokens("team", "too-many", limits, 3)
    await b.reserve_tokens("team", "ok", limits, 2)
    await a.refund("team", "ok", 1000)
    with pytest.raises(Denied, match="tpm"):
        await a.reserve_tokens("team", "still-too-many", limits, 3)
    with pytest.raises(Denied) as exc:
        await a.reserve_tokens("team", "oversized", limits, 11)
    assert "Retry-After" not in exc.value.headers


@pytest.mark.integration
async def test_recovery_race_and_stale_results(pair: Pair) -> None:
    a, b, redis = pair
    k = a._prefix("breaker", "route") + "state"
    assert await b.acquire("route", "in-flight")
    for i in range(3):
        assert await a.acquire("route", str(i))
        await a.report("route", str(i), "failure")
        await a.report("route", str(i), "failure")
    assert not await b.eligible("route")
    assert not await b.acquire("route", "blocked")
    assert await b.state("route") == "OPEN"
    await cast(Awaitable[int], redis.hset(k, "open_until", "1"))
    assert await b.eligible("route")
    assert await a.state("route") == "HALF_OPEN"
    probes = await asyncio.gather(a.acquire("route", "left"), b.acquire("route", "right"))
    assert sum(probes) == 1
    owner = "left" if probes[0] else "right"
    assert not await a.eligible("route")
    await cast(Awaitable[int], redis.hset(k, "lease", "1"))
    assert await a.acquire("route", "replacement")
    await b.report("route", owner, "success")
    assert await b.state("route") == "HALF_OPEN"
    await a.report("route", "replacement", "failure")
    assert await a.state("route") == "OPEN"
    await cast(Awaitable[int], redis.hset(k, "open_until", "1"))
    assert await a.acquire("route", "healthy")
    await a.report("route", "healthy", "success")
    await b.report("route", "in-flight", "failure")
    assert await b.state("route") == "CLOSED"
    assert await a.eligible("route")


@pytest.mark.integration
async def test_throttle_is_separate_from_failures(pair: Pair) -> None:
    a, b, redis = pair
    assert await a.acquire("route", "one")
    assert await b.acquire("route", "two")
    await b.report("route", "two", "neutral")
    await a.report("route", "one", "throttle", 15)
    assert not await b.eligible("route")
    assert await b.eligible("different")
    await cast(Awaitable[int], redis.hset(a._prefix("breaker", "route") + "state", "throttle", "1"))
    assert await b.state("route") == "CLOSED"
    for i in range(2):
        assert await a.acquire("route", str(i))
        await a.report("route", str(i), "failure")
    assert await b.state("route") == "CLOSED"


@pytest.mark.integration
async def test_cohort_p95_cold_start_ties_and_stale_data(pair: Pair) -> None:
    a, b, redis = pair
    for _ in range(4):
        await a.observe("openai", "small-stream", 0.18)
    assert not await b.latencies(Routes, "small-stream")
    for _ in range(15):
        await b.observe("openai", "small-stream", 0.18)
    await b.observe("openai", "small-stream", 3.5)
    assert await a.latencies(Routes, "small-stream") == {"openai": 0.18}
    assert not await a.latencies(Routes, "large-json")
    key = a._sample_key("openai", "small-stream")
    for member in await redis.zrange(key, 0, -1):
        await redis.zadd(key, {member: 1})
    assert not await b.latencies(Routes, "small-stream")
