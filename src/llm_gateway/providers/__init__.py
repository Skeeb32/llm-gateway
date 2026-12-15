"""Registry of transport-independent chat implementations."""

import httpx

from .anthropic import Anthropic
from .contracts import ChatRequest, Event, Message, Provider, ProviderFailure, Route, StreamOptions
from .ollama import Ollama
from .openai import OpenAI

__all__ = [
    "ChatRequest",
    "Event",
    "Message",
    "Provider",
    "ProviderFailure",
    "Registry",
    "Route",
    "StreamOptions",
]


class Registry:
    def __init__(self, client: httpx.AsyncClient) -> None:
        self._providers: dict[str, Provider] = {
            "openai": OpenAI(client),
            "anthropic": Anthropic(client),
            "ollama": Ollama(client),
        }

    def register(self, kind: str, provider: Provider) -> None:
        if kind in self._providers:
            raise ValueError("provider kind already registered")
        self._providers[kind] = provider

    def get(self, kind: str) -> Provider:
        return self._providers[kind]
