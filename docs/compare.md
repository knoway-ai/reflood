# Measure a proxy

`reflood compare A B` shows what a proxy, for example an LLM gateway, adds to a direct run. Run A measures the target directly, run B through the proxy. Each side is a `report.json` file or a run output directory.

Write a template file `chat.jsonl`, one request per line. This body asks for a stream with usage, so the run gets the token metrics.

```jsonl
{"method":"POST","uri":"/v1/chat/completions","body":{"model":"demo","messages":[{"role":"user","content":"hello"}],"stream":true,"stream_options":{"include_usage":true}}}
```

Generate two minutes of load, measure the API directly and through the gateway, then compare:

```sh
reflood gen --template chat.jsonl --rate 10 --duration 120 \
  --arrival poisson --clients 4 --out load.jsonl.zst

reflood run --corpus load.jsonl.zst \
  --base http://127.0.0.1:8080 \
  --label direct \
  --metrics llm-openai --control-passes 0

reflood run --corpus load.jsonl.zst \
  --base http://127.0.0.1:8180 \
  --label gateway \
  --metrics llm-openai --control-passes 0

reflood compare reflood-out/direct reflood-out/gateway \
  --max-added 'total:p99=5'
```

The comparison fails when the gateway adds more than 5 ms to `total` p99.

## The table

For each shared metric and statistic, the table shows A, B, B − A and B / A. A metric or statistic in one report only says "only in A" or "only in B". A metric with a different kind or unit is "not comparable". A run that did not PASS gets a warning line. A run with a p99 send lag over 100 ms gets a `TOOL-LAGGED` line: it measured reflood, not the target.

| flag | meaning |
|---|---|
| `--max-added METRIC:STAT=VALUE` | a limit on B − A for that metric and statistic, in the metric's unit; repeatable |
| `--json` | one JSON document instead of the Markdown table |

A broken limit, or one that cannot be checked, exits 1. A metric or statistic in neither report is a usage error (exit 2).
