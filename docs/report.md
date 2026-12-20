# The report

Each run writes five files into `--out` (default `./reflood-out/<label>`), or four with `--no-requests-csv`. A run that ends in the control phase (TARGET-DOWN) writes only the header of `requests.csv`:

| file | what it holds |
|---|---|
| `report.md` | the whole run, for a person |
| `report.json` | the same, typed, for a machine |
| `requests.csv` | one row per replayed request, in schedule order, written during the run; `sent_ts` is the real send time, unix seconds |
| `probe.csv` | one row per probe request |
| `guard.csv` | one row per guard window |

`report.md` starts with the verdict and the reason:

```
# reflood before-fix — PASS
reason: every rule held

window: 2026-01-01 00:00–01:00 UTC (peak-hour) at 1.0×
duration: 64m03s (control 5m00s + replay 59m03s)
requests: 3 871 corpus lines → 4 102 calls, 0 dropped, max in-flight 21
probe: 13/13 routes PASS (worst ratio 1.8× on /products?id=42)
slow path /search?: p50 210 ms, max 1840 ms (limits 1000 / 10000)
scheduler: p99 send lag 12 ms
```

The sections follow: `## Run` (the manifest), `## Metrics`, `## By user-agent class`, `## Probe`, `## Guard` and `## Rules`.

`calls` (`physical_calls` in `report.json`) is a lower bound: the HTTP client retries a request on a fresh connection by itself when a pooled connection was closed, and reflood does not see that retry.

[The pass rules](pass-rules.md) give the verdict, and [the exit codes](exit-codes.md) map it to a code.
