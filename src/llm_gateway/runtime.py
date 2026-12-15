import asyncio
import hmac
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import httpx
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from starlette.responses import JSONResponse

from . import telemetry as obs
from .config import Policy, Settings
from .controls import Controls, Denied, Limit
from .providers import ProviderFailure, Registry
from .storage import Key, Ledger, Provider, Refused, Team


class Failure(Exception):
    def __init__(self, code: str, status: int = 503):
        self.code, self.status = code, status
        super().__init__(code)


def failure(exc: Exception, rid: str) -> JSONResponse:
    headers = {}
    if isinstance(exc, Denied):
        code, status = "rate_limit_" + exc.reason, 429
        headers = exc.headers
        obs.limits.labels(exc.reason).inc()
    elif isinstance(exc, (Failure, ProviderFailure, Refused)):
        code, status = exc.code, exc.status
        if isinstance(exc, Refused) and exc.request_id:
            rid = exc.request_id
    elif isinstance(exc, (RedisError, SQLAlchemyError)):
        code, status = "state_unavailable", 503
    elif isinstance(exc, TimeoutError):
        code, status = "deadline_exceeded", 504
    else:
        code, status = "gateway_error", 500
        obs.log("unexpected_error", request_id=rid, exception=type(exc).__name__)
    headers["X-Request-ID"] = rid
    return JSONResponse(
        {
            "error": {"type": "gateway_error", "message": code.replace("_", " "), "code": code},
            "request_id": rid,
        },
        status,
        headers,
    )


@dataclass(frozen=True)
class Tenant:
    id: str
    key_id: str
    version: int
    policy: Policy
    limits: Limit


class Runtime:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.engine = create_async_engine(
            settings.database_url,
            pool_pre_ping=True,
            pool_size=8,
            max_overflow=8,
            pool_timeout=3,
            hide_parameters=True,
            connect_args={
                "connect_timeout": 3,
                "options": "-c statement_timeout=5000 -c lock_timeout=2500",
            },
        )
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self.db = Ledger(self.sessions)
        self.redis = Redis.from_url(
            settings.redis_url, decode_responses=True, socket_connect_timeout=1, socket_timeout=1
        )
        self.limits = Controls(
            self.redis,
            threshold=settings.breaker_threshold,
            cooldown=settings.breaker_cooldown,
            lease_seconds=settings.deadline + 15,
        )
        self.client = httpx.AsyncClient(
            timeout=httpx.Timeout(settings.idle_timeout, connect=3, write=5, pool=3),
            follow_redirects=False,
            trust_env=False,
        )
        self.registry = Registry(self.client)
        self.targets = {t.name: t for t in settings.targets}
        self.routes = {n: t.route(settings.demo) for n, t in self.targets.items()}
        for route in self.routes.values():
            self.registry.get(route.kind)
        self.traces = obs.configure(settings.otel_exporter_otlp_endpoint)
        self.tracer = self.traces.get_tracer("gateway")

    async def close(self) -> None:
        await self.client.aclose()
        await self.redis.aclose()
        await self.engine.dispose()
        await asyncio.to_thread(self.traces.shutdown)

    async def tenant(self, key: str) -> Tenant:
        kid, sep, _ = key.partition(".")
        if not sep or len(key) > 256:
            raise Failure("invalid_credentials", 401)
        async with self.sessions() as session:
            row = (
                await session.execute(
                    select(Key, Team)
                    .join(Team, Key.team_id == Team.id)
                    .where(Key.id == kid, Key.enabled, Team.enabled)
                )
            ).one_or_none()
            expected = row[0].digest if row else "0" * 64
            if not hmac.compare_digest(self.settings.digest("key:" + key), expected) or row is None:
                raise Failure("invalid_credentials", 401)
            team = row[1]
            policy = Policy.model_validate(team.policy)
            try:
                self.settings.validate_policy(policy)
            except ValueError as e:
                raise Failure("policy_unavailable") from e
            return Tenant(team.id, kid, team.version, policy, Limit.model_validate(team.limits))

    async def enabled(self) -> set[str]:
        async with self.sessions() as session:
            return set(await session.scalars(select(Provider.name).where(Provider.enabled)))

    async def aliases(self, tenant: Tenant) -> list[str]:
        enabled = await self.enabled()
        return sorted(
            set(tenant.policy.models)
            & {m for n in tenant.policy.routes if n in enabled for m in self.targets[n].aliases}
        )

    @asynccontextmanager
    async def lease(self, subject: str, owner: str, limits: Limit) -> AsyncIterator[None]:
        await self.limits.admit(subject, owner, limits)
        parent = asyncio.current_task()
        lost = False

        async def heartbeat() -> None:
            nonlocal lost
            while True:
                await asyncio.sleep(min(10, (self.settings.deadline + 15) / 3))
                try:
                    if await self.limits.renew(subject, owner):
                        continue
                except RedisError:
                    obs.degraded.labels("renew").inc()
                lost = True
                if parent:
                    parent.cancel()
                return

        renewal = asyncio.create_task(heartbeat())
        try:
            yield
        except asyncio.CancelledError as exc:
            if lost:
                raise Failure("lease_lost") from exc
            raise
        finally:
            renewal.cancel()
            await asyncio.gather(renewal, return_exceptions=True)
            try:
                await self.limits.release(subject, owner)
            except RedisError:
                obs.degraded.labels("release").inc()

    async def health_report(self, name: str) -> dict[str, Any]:
        route = self.routes[name]
        started = time.monotonic()
        try:
            async with asyncio.timeout(3):
                reachable = await self.registry.get(route.kind).health_check(route)
        except (ProviderFailure, TimeoutError, httpx.HTTPError):
            reachable = False
        return {
            "name": name,
            "reachable": reachable,
            "latency_ms": int((time.monotonic() - started) * 1000),
            "circuit": await self.limits.state(name),
            "enabled": name in await self.enabled(),
        }
