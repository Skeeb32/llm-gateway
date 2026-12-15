# Configuring an upstream

Run the application outside the demo Compose configuration. Inject settings from a secret store. See [.env.example](../.env.example). Set DEMO=false and supply TARGETS as a JSON array. The example below describes an intentionally disabled rate card. Replace the placeholder model, location, verified bounds and pricing, then set bounded to true only after verification.

```json
[{"name":"primary","kind":"openai","base_url":"https://api.openai.com","credential_env":"OPENAI_API_KEY","model":"approved-model","aliases":["chat-standard"],"location":"approved-region","context":8192,"input_rate":0,"output_rate":0,"rate_version":"replace-before-use","input_overhead":0,"per_message":0,"bounded":false}]
```

| Kind | Base URL | Contract |
| --- | --- | --- |
| openai | https://api.openai.com | [Chat Completions](https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create/) with SSE and optional terminal usage |
| anthropic | https://api.anthropic.com | [Messages](https://platform.claude.com/docs/en/api/messages/create) with system instructions translated and cumulative stream usage |
| ollama | http://ollama:11434 | [Chat](https://docs.ollama.com/api/chat) with NDJSON and final evaluation counts |

Use distinct route names. Set credential_env to the secret variable name. Ollama may omit it. Disable supports_temperature on models without that parameter. Limits can include provider-specific RPM, RPH, TPM and concurrency. Validate the model context against the configured cap and disable server-side truncation.

For another adapter implement the Provider protocol, register it in Registry, map capabilities and add protocol fixtures. Test ambiguous timeouts, partial usage, refusal, malformed frames and unsupported inputs before approving a mapping.
