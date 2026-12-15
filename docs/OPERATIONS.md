# Operating the gateway

## Deploy

1. Build the Dockerfile and scan the image. Use a private network and external authenticated PostgreSQL and Redis with persistence. Inject settings from [.env.example](../.env.example) and the [route catalog](PROVIDER_INTEGRATION.md). Never use the demo bootstrap in production.
2. Take and test a database backup. Run `alembic upgrade head` as a migration job. Verify `alembic current`. Use a separate application role. Start one worker per container and size the database for up to 16 connections per replica plus operational headroom.
3. Start the image behind TLS with request buffering disabled for SSE, upstream retries disabled and proxy timeouts longer than the configured deadline. Check `/health/ready` before admitting traffic. Use `/health/live` for liveness.
4. Restrict admin endpoints and metrics at ingress. Use the admin bearer to create a team, then issue its key. Test a low-budget canary before increasing concurrency. Drain old replicas for at least the generation deadline plus cleanup time.
5. On regression, stop new traffic and roll back the image when schema-compatible. Restore backups into a separate database for investigation. Never downgrade a live ledger without preserving recent postings. Run recovery and reconcile uncertain attempts before restoring service.

## Team administration

Use `/docs` for request schemas. POST to `/admin/v1/teams` with the following body after configuring a route named primary.

```json
{"name":"Platform","daily":500000,"monthly":5000000,"policy":{"mode":"required_provider","routes":["primary"]},"limits":{"rpm":30,"rph":500,"tpm":20000,"concurrency":4}}
```

Use the returned ID in `POST /admin/v1/teams/{id}/keys`. Copy the key once into the client's secret manager. Rotate by issuing a replacement, switching clients and deleting the old key at `/admin/v1/teams/{id}/keys/{key_id}`. GET the team list for versions and PUT a full team configuration with `?version=N`. Set enabled to false to suspend a team.

GET `/admin/v1/teams/{id}/usage` for balances and the latest 100 attempts. Group by request ID to investigate fallback. GET `/admin/v1/providers` for reachability and circuits. PUT `/admin/v1/providers/{name}?enabled=false` to isolate a deployment.

See [budget recovery](BUDGET_MANAGEMENT.md) and [alert runbooks](OBSERVABILITY.md).
