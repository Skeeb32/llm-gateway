# Operator dashboard guide

## Missing signals

Open Prometheus targets on port 9090. Both replicas should be up. Check the metrics token mount and the collector, Tempo and Grafana service logs. Generate fresh traffic with `make smoke`. Search Tempo by the response trace ID. The six provisioned dashboards include overview, providers, fallback, budgets, limits and usage. Local storage is disposable. The provided alert rules require an external notification destination for paging.

## Provider recovery

Inspect admin provider health, count errors by reason and compare first-token p95 with completed call latency. A responsive model-list endpoint only confirms reachability. Respect cooldown and allow a controlled probe. Disable a broken deployment globally through the admin API when needed.

## Spending and unresolved work

Check pending age and the read-only gateway_budget and gateway_usage views. Look up request ID in the team's recent attempts. Follow [reconciliation](BUDGET_MANAGEMENT.md) before releasing money.

## State and rate limits

Group denials by reason. Check Redis connectivity before changing quotas. Verify timeouts, lease renewal and database pool saturation. Never sum the replicated global budget gauges.
