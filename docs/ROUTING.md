# Routing policy

A policy selects ordered route names and allowed aliases. A route identifies one configured model deployment. Locations restrict approved targets and Ollama also requires `allow_local`. Team updates require the current version. A stale policy blocks new dispatches. Provider disablement applies even to calls already admitted but awaiting dispatch.

`lowest_cost` ranks estimated charges using approximately three UTF-8 bytes per input token, template overhead and up to 128 expected output tokens. Reservations use a separate upper bound. `lowest_latency` uses successful observations by alias, streaming mode and approximate input and output size. Five samples per candidate in five minutes are required. Cold routes fall back to configured priority. `required_provider` accepts exactly one route. Equal scores preserve configuration order.

A provider health check tests model listing. The dispatch circuit is driven by actual calls. After three qualifying failures in a minute, the default cooldown is 30 seconds (five in Compose). The first eligible admitted request owns a recovery lease. Other replicas skip the route until its outcome or lease expiry.
