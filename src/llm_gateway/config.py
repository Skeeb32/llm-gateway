"""Operator configuration, policy validation, and secret derivation."""

import hashlib
import hmac
import os
import re
from typing import Literal, Self
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from .controls import Limit
from .providers import Route


class Policy(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["ordered", "lowest_cost", "lowest_latency", "required_provider"] = "ordered"
    routes: list[str] = Field(min_length=1, max_length=16)
    models: list[str] = Field(
        default_factory=lambda: ["chat-standard"], min_length=1, max_length=32
    )
    allow_local: bool = False
    attempts: int = Field(default=3, ge=1, le=3)
    locations: list[str] = Field(default_factory=list, max_length=32)

    @model_validator(mode="after")
    def valid(self) -> Self:
        if len(set(self.routes)) != len(self.routes) or (
            self.mode == "required_provider" and len(self.routes) != 1
        ):
            raise ValueError("ambiguous provider selection")
        if not all(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", n) for n in self.routes):
            raise ValueError("invalid route")
        return self


class Target(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$")
    kind: str
    base_url: str
    model: str = Field(min_length=1, max_length=128)
    aliases: list[str] = Field(default_factory=lambda: ["chat-standard"], min_length=1)
    location: str
    credential_env: str | None = None
    supports_temperature: bool = True
    input_rate: int = Field(ge=0, le=10**12)
    output_rate: int = Field(ge=0, le=10**12)
    context: int = Field(ge=32, le=10**7)
    rate_version: str = Field(min_length=1, max_length=64)
    # Upper bounds must include all template overhead and other billable units.
    input_overhead: int = Field(ge=0, le=10**6)
    per_message: int = Field(ge=0, le=10**6)
    bounded: bool = False
    limits: Limit | None = None

    def route(self, demo: bool) -> Route:
        parsed = urlsplit(self.base_url)
        if (
            not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.fragment
            or parsed.query
            or parsed.scheme not in ("https", "http")
        ):
            raise ValueError("invalid upstream URL")
        if demo and parsed.hostname not in {"localhost", "127.0.0.1", "fixtures"}:
            raise ValueError("demo is restricted to protocol fixtures")
        if not demo and self.kind != "ollama" and parsed.scheme != "https":
            raise ValueError("cloud endpoints require https")
        key = os.getenv(self.credential_env, "") if self.credential_env else ""
        if not demo and self.kind != "ollama" and not key:
            raise ValueError("missing provider credential")
        if not self.bounded or (
            self.kind != "ollama" and min(self.input_rate, self.output_rate) == 0
        ):
            raise ValueError("missing verified price or cost bound")
        return Route(
            self.name,
            self.kind,
            self.model,
            self.base_url.rstrip("/"),
            "fixture" if demo else key,
            self.input_rate,
            self.output_rate,
            self.context,
            self.supports_temperature,
        )


class Settings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore", hide_input_in_errors=True)
    database_url: str = Field(repr=False)
    redis_url: str = Field(repr=False)
    gateway_secret: SecretStr
    admin_key: SecretStr | None = None
    metrics_key: SecretStr | None = None
    demo: bool = False
    fixture_url: str = "http://127.0.0.1:8091"
    targets: list[Target] = Field(default_factory=list)
    cors_origins: list[str] = Field(default_factory=list)
    deadline: float = Field(default=60, gt=0, le=600)
    first_timeout: float = Field(default=20, gt=0, le=120)
    idle_timeout: float = Field(default=20, gt=0, le=120)
    breaker_threshold: int = Field(default=3, ge=1)
    breaker_cooldown: int = Field(default=30, ge=1)
    redis_soft_fail_open: bool = False
    max_body: int = Field(default=262144, ge=1024, le=4194304)
    otel_exporter_otlp_endpoint: str | None = None

    def digest(self, value: str) -> str:
        return hmac.new(
            self.gateway_secret.get_secret_value().encode(), value.encode(), hashlib.sha256
        ).hexdigest()

    def demo_key(self, team: str) -> str:
        if not self.demo:
            raise ValueError("fixture keys disabled")
        return f"demo-{team}." + self.digest("demo:" + team)

    @model_validator(mode="after")
    def validate_config(self) -> Self:
        if self.demo:
            if self.targets:
                raise ValueError("demo cannot use configured upstreams")
            self.admin_key = SecretStr(self.digest("fixture-admin"))
            self.metrics_key = SecretStr(self.digest("fixture-metrics"))
            self.targets = [
                Target(
                    name=name,
                    kind=name,
                    model="fixture-" + name,
                    base_url=self.fixture_url.rstrip("/") + "/" + name,
                    location="local" if name == "ollama" else "cloud",
                    input_rate=price,
                    output_rate=price,
                    context=8192,
                    rate_version="synthetic-v1",
                    input_overhead=16,
                    per_message=8,
                    bounded=True,
                )
                for name, price in [("openai", 1_000_000), ("anthropic", 500_000), ("ollama", 0)]
            ]
        secrets = [
            s.get_secret_value()
            for s in (self.gateway_secret, self.admin_key, self.metrics_key)
            if s
        ]
        if len(set(secrets)) != 3 or any(len(k) < 32 or not k.isascii() for k in secrets):
            raise ValueError("configure three distinct, strong credentials")
        if (
            "*" in self.cors_origins
            or not self.targets
            or len({x.name for x in self.targets}) != len(self.targets)
        ):
            raise ValueError("invalid targets or CORS")
        for t in self.targets:
            t.route(self.demo)
        return self

    def validate_policy(self, p: Policy) -> None:
        allowed = {t.name: t for t in self.targets}
        if any(n not in allowed for n in p.routes):
            raise ValueError("unknown provider")
        for name in p.routes:
            t = allowed[name]
            if (t.kind == "ollama" and not p.allow_local) or (
                p.locations and t.location not in p.locations
            ):
                raise ValueError("disallowed location")
        if not set(p.models) <= {m for n in p.routes for m in allowed[n].aliases}:
            raise ValueError("unmapped model")
