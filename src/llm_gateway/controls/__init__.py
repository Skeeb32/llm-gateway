"""Distributed admission, provider health and routing over an already-filtered route set."""

import asyncio
import math
from hashlib import sha256
from importlib.resources import files
from typing import Annotated
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field
from redis.asyncio import Redis


def rank(
    policy: str, routes: list[str], costs: dict[str, int], latencies: dict[str, float]
) -> list[str]:
    """Preserve configured priority on equal scores and cold starts."""
    if policy == "lowest_cost":
        return sorted(routes, key=costs.__getitem__)
    if policy == "lowest_latency":
        if all(route in latencies for route in routes):
            return sorted(routes, key=latencies.__getitem__)
        return routes.copy()
    if policy == "required_provider":
        # The caller must apply the pin before passing candidates to rank.
        return routes[:1]
    if policy == "ordered":
        return routes.copy()
    raise ValueError("unknown routing policy")


Rate = Annotated[int, Field(strict=True, ge=1, le=100_000_000)]


class Limit(BaseModel):
    """Each optional burst defaults to the corresponding refill allowance."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    rpm: Rate = 60
    rph: Rate = 1_000
    tpm: Rate = 100_000
    concurrency: Annotated[int, Field(strict=True, ge=1, le=10_000)] = 8
    burst_rpm: Rate | None = None
    burst_rph: Rate | None = None
    burst_tpm: Rate | None = None


class Denied(Exception):
    def __init__(self, reason: str, limit: int, remaining: int, wait_ms: int, full_ms: int):
        self.reason = reason
        self.headers = {
            "RateLimit-Limit": str(limit),
            "RateLimit-Remaining": str(remaining),
            "RateLimit-Reset": str(math.ceil(full_ms / 1000)),
        }
        if wait_ms >= 0:
            self.headers["Retry-After"] = str(max(1, math.ceil(wait_ms / 1000)))
        super().__init__(reason)


def _script(name: str) -> str:
    return files(__package__).joinpath(name + ".lua").read_text(encoding="utf-8")


_LIMITS = _script("limits")
_BREAKER = _script("breaker")
_LATENCY = _script("latency")


def _digest(value: str) -> str:
    return sha256(value.encode()).hexdigest()


def _ms(seconds: float) -> int:
    if not 0 < seconds <= 86_400:
        raise ValueError("expected a positive duration up to one day")
    return math.ceil(seconds * 1_000)


class Controls:
    """Each instance shares an isolated namespace with its peer replicas.

    Use Redis(decode_responses=True). Redis exceptions intentionally propagate so
    the caller can reject a dispatch if required state cannot be verified.
    """

    def __init__(
        self,
        redis: Redis,
        namespace: str = "gw",
        *,
        threshold: int = 3,
        cooldown: float = 30,
        lease_seconds: float = 30,
        window_seconds: float = 60,
        breaker_min_samples: int = 1,
        min_samples: int = 5,
        sample_ttl: float = 300,
    ) -> None:
        if not namespace or "{" in namespace or "}" in namespace:
            raise ValueError("invalid controls namespace")
        if not (1 <= threshold <= 10_000 and 1 <= breaker_min_samples <= 10_000):
            raise ValueError("invalid circuit thresholds")
        if not (1 <= min_samples <= 256):
            raise ValueError("invalid latency sample minimum")
        if lease_seconds > 3_600:
            raise ValueError("lease exceeds one hour")
        self._namespace = namespace
        self._lease = _ms(lease_seconds)
        self._config = (
            _ms(window_seconds),
            _ms(cooldown),
            self._lease,
            threshold,
            breaker_min_samples,
        )
        self._samples = min_samples
        self._ttl = _ms(sample_ttl)
        self._limits = redis.register_script(_LIMITS)
        self._circuit = redis.register_script(_BREAKER)
        self._latency = redis.register_script(_LATENCY)

    def _prefix(self, domain: str, subject: str) -> str:
        # A hash tag co-locates every key used by a script in one Redis slot.
        return f"{self._namespace}:{{{domain}:{_digest(subject)}}}:"

    async def admit(self, team: str, request_id: str, limits: Limit) -> None:
        """Acquire all request buckets and an owned lease in one operation."""
        prefix = self._prefix("limit", team)
        denial = await self._limits(
            keys=[prefix + key for key in ("leases", "minute", "hour")],
            args=[
                "admit",
                request_id,
                self._lease,
                limits.concurrency,
                limits.rpm,
                limits.burst_rpm or limits.rpm,
                limits.rph,
                limits.burst_rph or limits.rph,
            ],
        )
        if denial:
            raise Denied(*denial)

    async def renew(self, team: str, request_id: str) -> bool:
        key = self._prefix("limit", team) + "leases"
        return bool(await self._limits(keys=[key], args=["renew", request_id, self._lease]))

    async def release(self, team: str, request_id: str) -> None:
        key = self._prefix("limit", team) + "leases"
        await self._limits(keys=[key], args=["release", request_id])

    def _token_keys(self, team: str, attempt_id: str) -> list[str]:
        prefix = self._prefix("limit", team)
        return [prefix + "tokens", prefix + "debit:" + _digest(attempt_id)]

    async def reserve_tokens(self, team: str, attempt_id: str, limits: Limit, tokens: int) -> None:
        if tokens <= 0:
            raise ValueError("expected a positive token reservation")
        denial = await self._limits(
            keys=self._token_keys(team, attempt_id),
            args=[
                "reserve",
                attempt_id,
                limits.tpm,
                limits.burst_tpm or limits.tpm,
                tokens,
                3_600_000,
            ],
        )
        if denial:
            raise Denied(*denial)

    async def refund(self, team: str, attempt_id: str, unused: int) -> None:
        if unused < 0:
            raise ValueError("unused capacity cannot be negative")
        await self._limits(
            keys=self._token_keys(team, attempt_id), args=["refund", attempt_id, unused]
        )

    def _circuit_keys(self, route: str, attempt_id: str) -> list[str]:
        prefix = self._prefix("breaker", route)
        return [
            prefix + suffix
            for suffix in ("state", "failures", "samples", "ticket:" + _digest(attempt_id))
        ]

    async def eligible(self, route: str) -> bool:
        """An advisory read. Acquire a ticket just before actual dispatch."""
        return bool(await self._circuit(keys=self._circuit_keys(route, ""), args=["eligible"]))

    async def state(self, route: str) -> str:
        return str(await self._circuit(keys=self._circuit_keys(route, ""), args=["state"]))

    async def acquire(self, route: str, attempt_id: str) -> bool:
        return bool(
            await self._circuit(
                keys=self._circuit_keys(route, attempt_id),
                args=["acquire", attempt_id, *self._config],
            )
        )

    async def report(
        self, route: str, attempt_id: str, result: str, retry_after: float | None = None
    ) -> None:
        if result not in {"success", "failure", "neutral", "throttle"}:
            raise ValueError("invalid circuit outcome")
        pause = self._config[1] if retry_after is None else max(1, math.ceil(retry_after * 1000))
        await self._circuit(
            keys=self._circuit_keys(route, attempt_id),
            args=["report", attempt_id, *self._config, result, pause],
        )

    def _sample_key(self, route: str, cohort: str) -> str:
        return self._prefix("latency", route) + _digest(cohort)

    async def observe(self, route: str, cohort: str, seconds: float) -> None:
        if not math.isfinite(seconds) or seconds < 0:
            raise ValueError("invalid latency")
        await self._latency(
            keys=[self._sample_key(route, cohort)], args=[self._ttl, f"{uuid4().hex}|{seconds}"]
        )

    async def _p95(self, route: str, cohort: str) -> float | None:
        rows: list[str] = await self._latency(
            keys=[self._sample_key(route, cohort)], args=[self._ttl]
        )
        if len(rows) < self._samples:
            return None
        values = sorted(float(row.split("|", 1)[1]) for row in rows)
        return values[math.ceil(len(values) * 0.95) - 1]

    async def latencies(self, routes: list[str], cohort: str) -> dict[str, float]:
        values = await asyncio.gather(*(self._p95(route, cohort) for route in routes))
        return {
            route: value for route, value in zip(routes, values, strict=True) if value is not None
        }
