# Trust boundaries

Never expose the Compose stack, fixtures, trusted database, OTLP receivers or Grafana directly to the internet. Use separate service identities, private authenticated connections, managed secrets, TLS, egress restrictions and explicit ingress origins. Cross-origin access is denied by default. Disable access logs containing query strings at the proxy. Treat demo keys as disposable.

Generate independent 32-byte random values for GATEWAY_SECRET, ADMIN_KEY and METRICS_KEY. Rotate service credentials through controlled restarts. GATEWAY_SECRET protects both key digests and idempotency claims. Changing it invalidates prior keys and deduplication lookups. Drain, reconcile and migrate before changing it.

Only administrators can view all teams. Protect that bearer with a separate administrative perimeter. The audit actor denotes the shared role. Use an authenticated management proxy to attribute actions to individual people. Restrict dashboard and trace access to operators. Keep prompt contents and credentials out of tickets, labels and logs.

Test backups, provider data residency, price limits, availability, telemetry retention and redaction before permitting sensitive workloads.
