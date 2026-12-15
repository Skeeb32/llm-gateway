# Spending and reconciliation

Rate cards use integer USD microdollars per million tokens. Charges round upward to the next microdollar. A potential attempt must fit both UTC periods including outstanding holds. Each rate snapshot remains on the attempt. A day and a month describe the same charge. Never sum them.

For a byte-bounded tokenizer, the input upper bound is UTF-8 bytes plus approved per-request and per-message overhead. Set the output cap to cover all billable generated tokens. Reject deployments that add unbounded tools, transformations, thinking or other charges. The gateway cannot cap an external invoice when these assumptions fail.

Run `python -m llm_gateway.cli recover` against configured storage to recover abandoned requests older than 900 seconds. Investigate the provider record before resolving unknown work. For a verified ten-input, five-output generation costing 15 microdollars, use the following command with its actual attempt ID.

```sh
python -m llm_gateway.cli resolve --attempt "$ATTEMPT" --cost 15 --prompt 10 --completion 5
```

Preserve billing evidence with the incident record. Repeating the operation must not generate another posting. Review budget_alerts, immutable ledger_entries and audit_events. Do not delete attempts or reset holds by age.
