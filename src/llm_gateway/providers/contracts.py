"""Public text-chat subset and typed boundary to upstream implementations."""

from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from typing import Annotated, Literal, Protocol, Self

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator


class _Input(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)


class Message(_Input):
    role: Literal["system", "user", "assistant"]
    content: str = Field(min_length=1, max_length=65_536)


class StreamOptions(_Input):
    include_usage: bool = False


type MetadataKey = Annotated[str, StringConstraints(min_length=1, max_length=64)]
type MetadataValue = Annotated[str, StringConstraints(max_length=512)]


class ChatRequest(_Input):
    """Only features shared by every configured text-chat implementation."""

    model: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$")
    messages: list[Message] = Field(min_length=1, max_length=128)
    max_completion_tokens: int | None = Field(default=None, ge=1, le=8192)
    max_tokens: int | None = Field(default=None, ge=1, le=8192)
    temperature: float | None = Field(default=None, ge=0, le=1)
    stream: bool = False
    stream_options: StreamOptions | None = None
    metadata: dict[MetadataKey, MetadataValue] = Field(default_factory=dict, max_length=16)

    @property
    def output_limit(self) -> int:
        return self.max_completion_tokens or self.max_tokens or 256

    @property
    def include_usage(self) -> bool:
        return bool(self.stream_options and self.stream_options.include_usage)

    @model_validator(mode="after")
    def validate_dialogue(self) -> Self:
        if (
            self.max_completion_tokens
            and self.max_tokens
            and self.max_completion_tokens != self.max_tokens
        ):
            raise ValueError("output limits disagree")
        if self.stream_options is not None and not self.stream:
            raise ValueError("stream_options requires stream")
        turns = self.messages[1:] if self.messages[0].role == "system" else self.messages
        if not turns or turns[0].role != "user" or turns[-1].role != "user":
            raise ValueError("dialogue must begin and end with a user message")
        if any(turn.role == "system" for turn in turns):
            raise ValueError("system message must be first")
        return self


@dataclass(frozen=True, slots=True)
class Route:
    name: str
    kind: str
    model: str
    base_url: str
    api_key: str = field(repr=False)
    input_rate: int
    output_rate: int
    context: int = 8192
    supports_temperature: bool = True


@dataclass(frozen=True, slots=True)
class Event:
    """One output fragment or a terminal record with cumulative usage."""

    text: str = ""
    finish: str | None = None
    prompt_tokens: int | None = None
    completion_tokens: int | None = None


class ProviderFailure(Exception):
    """A sanitized classification. Only safe failures permit a fresh attempt."""

    def __init__(
        self,
        code: str,
        *,
        safe: bool = False,
        unknown: bool = False,
        retry_after: float | None = None,
        status: int = 502,
        unhealthy: bool = False,
    ) -> None:
        if safe and unknown:
            raise ValueError("unknown outcomes cannot be replayed")
        super().__init__(code)
        self.code = code
        self.safe = safe
        self.unknown = unknown
        self.retry_after = retry_after
        self.status = status
        self.unhealthy = unhealthy


class Provider(Protocol):
    async def generate(self, route: Route, request: ChatRequest) -> Event: ...
    def generate_stream(
        self, route: Route, request: ChatRequest
    ) -> AsyncGenerator[Event, None]: ...
    async def list_models(self, route: Route) -> list[str]: ...
    async def health_check(self, route: Route) -> bool: ...
    def normalize_error(
        self, status: int, body: bytes, retry_after: str | None
    ) -> ProviderFailure: ...
