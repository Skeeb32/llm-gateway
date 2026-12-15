![LLM Gateway — one chat endpoint, a budget for every team](docs/assets/gateway.svg)

<div align="center">

[![Gateway CI](https://github.com/Skeeb32/llm-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/Skeeb32/llm-gateway/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.12%E2%80%933.14-3776AB?logo=python&logoColor=white)](pyproject.toml)
[![FastAPI](https://img.shields.io/badge/FastAPI-009688?logo=fastapi&logoColor=white)](src/llm_gateway/api.py)
[![Stars](https://img.shields.io/github/stars/Skeeb32/llm-gateway?style=flat&color=16a085)](https://github.com/Skeeb32/llm-gateway/stargazers)
[![Forks](https://img.shields.io/github/forks/Skeeb32/llm-gateway?style=flat)](https://github.com/Skeeb32/llm-gateway/forks)
[![Latest commit](https://img.shields.io/github/last-commit/Skeeb32/llm-gateway)](https://github.com/Skeeb32/llm-gateway/commits/main/)

**[Quick start](#quick-start) · [Failure demo](#watch-a-failure) · [Architecture](#architecture) · [Operations](docs/OPERATIONS.md) · [Contribute](#contributing)**

</div>

# Should a timeout trigger a second generation?

A provider accepts a prompt. Three seconds later the connection is silent. Sending the same prompt to another model could produce a second bill, even if the client sees only one answer.

**LLM Gateway** gives internal applications a shared FastAPI endpoint for OpenAI, Anthropic and Ollama. It distinguishes a rejected request from an uncertain one, enforces each team's spending limits and records what happened on each attempt.

## Watch a failure

Run `make demo` to reproduce these outcomes on two gateway processes with real Redis and PostgreSQL. Local HTTP fixtures speak the providers’ wire protocols. No paid keys or model downloads are needed.

| Injected event | What the client sees | What the gateway records |
| --- | --- | --- |
| OpenAI explicitly throttles before generation | **200** from Anthropic | Two attempts, one billable result |
| Two requests compete for 100 microdollars, each needing 70 | **200** and **403** | One admitted generation |
| Primary accepts and stalls | **504** · `outcome_unknown` | One attempt, funds held for reconciliation |
| Stream breaks after its first delta | Terminal error, no `[DONE]` | No second provider receives the prompt |

The demo prints request IDs and trace links. The [HTTP tests](tests/test_http.py) also replay a timed-out key against the other replica and check the exact upstream call count.

## Quick start

Install Git, Docker with the Compose v2 plugin and Make. Use a POSIX shell. Ports 8000, 8001, 3000 and 9090 must be available locally.

```sh
git clone https://github.com/Skeeb32/llm-gateway.git
cd llm-gateway
make up
curl -fsS http://localhost:8000/health/ready
make smoke
make demo
```

### Send your own prompt

`make key` creates a local test team and prints a fresh bearer key. Keep the value out of logs.

```sh
KEY="$(make -s key)"
curl -N http://localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer $KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "chat-standard",
    "messages": [{"role":"user","content":"Explain a circuit breaker."}],
    "max_completion_tokens": 128,
    "stream": true
  }'
```

Expect a scripted reply naming the fixture provider. Set `stream` to `false` to receive JSON. Check `X-Gateway-Provider`, `X-Gateway-Fallbacks`, `X-Request-ID` and `X-Trace-ID`. Explore the [local OpenAPI UI](http://localhost:8000/docs) or [configure real providers](docs/PROVIDER_INTEGRATION.md).

### Inspect a request

1. Open [Grafana](http://localhost:3000/d/gw-overview) as `admin`. Retrieve the local password using `docker compose exec -T grafana cat /run/dashboard/admin`.
2. Use **Explore → Tempo** with the trace ID. Follow admission, routing, reservation, provider calls and settlement.
3. Compare the six [dashboard definitions](deploy/grafana/dashboards) with the [Prometheus targets](http://localhost:9090/targets). Run `make down` to stop the stack and retain the data volumes.

> [!IMPORTANT]
> Compose is an isolated development lab. Its database trusts the internal Docker network and the fixture server accepts fault injection. For a live deployment, follow [security](docs/SECURITY.md) and [operations](docs/OPERATIONS.md).

## Architecture

```mermaid
flowchart LR
    C[Apps and agents] --> A[FastAPI replicas]
    A --> R{Policy router}
    A <--> P[(PostgreSQL<br/>teams and spending)]
    R <--> D[(Redis<br/>quotas and circuits)]
    R --> O[OpenAI]
    R --> H[Anthropic]
    R --> L[Ollama]
    A --> T[OpenTelemetry] --> E[Tempo]
    M[Prometheus] -->|scrapes| A
    G[Grafana] --> E
    G --> M
    G -->|aggregate views| P
```

| Team policy | How the gateway chooses |
| --- | --- |
| A · Lowest cost | Estimates the price of eligible routes from their rate cards |
| B · Lowest latency | Uses recent comparable p95 measurements, with configured order for cold starts |
| C · Required provider | Stops if the pinned provider cannot serve the request |
| D · Ordered failover | Permits local Ollama only after explicit opt-in |

### Engineering highlights

| Challenge | Implementation | Read the code |
| --- | --- | --- |
| Prevent concurrent overspending | Reserve daily and monthly balances in one transaction, then settle using an immutable posting | [Ledger](src/llm_gateway/storage/ledger.py) · [Race tests](tests/test_storage.py) |
| Coordinate independent replicas | Atomic token buckets, expiring leases and a single half-open recovery probe | [Redis scripts](src/llm_gateway/controls) · [Tests](tests/test_controls.py) |
| Preserve stream integrity | Parse SSE and NDJSON incrementally and commit the HTTP response once | [Pipeline](src/llm_gateway/pipeline.py) · [Adapters](src/llm_gateway/providers) |
| Explain failures without logging prompts | Correlate trace IDs, attempts, outcomes and charge provenance | [Telemetry](src/llm_gateway/telemetry.py) · [Alert rules](deploy/prometheus/alerts.yml) |

[Architecture notes](docs/ARCHITECTURE.md) · [Routing](docs/ROUTING.md) · [Failure rules](docs/FALLBACK_POLICIES.md) · [Rate limits](docs/RATE_LIMITING.md) · [Budget accounting](docs/BUDGET_MANAGEMENT.md) · [Observability](docs/OBSERVABILITY.md)

## Development and verification

Install [uv](https://docs.astral.sh/uv/) and run these from the checkout. Start Compose before the integration and HTTP suites. Run the demo, load and HTTP suites sequentially because they share fixture controls.

```sh
uv sync --frozen
make check              # Ruff, strict mypy, unit and protocol tests
make test-integration   # PostgreSQL and Redis
make test-e2e           # two live HTTP replicas
make load               # fixture latency and errors at concurrency four
docker build -t llm-gateway:local .
```

The [workflow](.github/workflows/ci.yml) runs checks on pushes and pull requests. The badge above reflects the latest run. Fixture timings measure this environment only. No cloud throughput or availability claims are implied.

## Roadmap

- [x] Three adapters, distributed admission and persistent accounting
- [x] Streaming failure tests and a reproducible two-replica demo
- [ ] Validate each live model's billing bounds against provider records
- [ ] Automate reconciliation with provider billing exports
- [ ] Expand beyond the current text-only chat subset with capability-gated tool calls

## Contributing

[Open an issue](https://github.com/Skeeb32/llm-gateway/issues) with a minimal sanitized reproduction, or [fork the repository](https://github.com/Skeeb32/llm-gateway/fork) and create a branch. Add a failing test first. For routing changes, include the expected provider call count, client outcome and ledger effect. Run the checks above and describe any unverified behavior in your pull request.

**Try breaking the demo.** If it helps you reason about inference failures, star the repository and share the scenario you want covered next.
