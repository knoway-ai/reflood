# reflood run

`reflood run` sends a [corpus](corpus.md) to a target, judges the run and writes [the report](report.md).

```sh
reflood run \
  --corpus incident.jsonl.zst \
  --base http://127.0.0.1:8080 \
  --window peak-hour \
  --label before-fix \
  --source-range 192.0.2.0/24 \
  --probe-routes routes.tsv \
  --slow-path-prefix '/search?' \
  --guard-url http://127.0.0.1:9100/metrics \
  --guard-metric work_done_total \
  --guard-min-per-window 400
```

`--corpus`, `--base` and `--label` are required.

| flag | default | meaning |
|---|---|---|
| `--window full \| peak-hour` | `full` | which slice to replay; not with `--from` / `--to` |
| `--from` / `--to` | — | an explicit half-open window, RFC 3339 **with** an offset |
| `--speed` | `1.0` | `2.0` replays the hour in half an hour |
| `--ramp-secs N` | `0` | a linear ramp to the full rate in the first N seconds; 0 turns it off |
| `--out` | `./reflood-out/<label>` | output directory |
| `--control-passes` | `30` | probe passes before the replay starts |
| `--probe-every-secs` | `10` | seconds between probe passes |
| `--probe-routes` | `/` | route list; first whitespace column of each non-comment line |
| `--probe-timeout-secs` | `10` | per-request timeout for probe requests |
| `--guard-url` | — | a `/metrics` endpoint to watch; repeatable |
| `--guard-metric` | — | a counter to read on every guard URL; repeatable; needed with `--guard-url`, unless `--no-guard` |
| `--guard-min-per-window` | — | the floor the counters must keep clearing; required with `--guard-url` |
| `--guard-window-secs` | `300` | length of a guard window |
| `--no-guard` | off | watch nothing even if guard URLs are given |
| `--request-timeout-secs` | `30` | timeout of a replayed request, from the send to the end of the answer; raise it for long streams |
| `--pool-max-idle-per-host` | `1` | idle connections that each replay client keeps per host; raise it for a high rate; 0 is refused |
| `--warm-connections N` | `0` | connections to open in each replay client pool before the replay starts; at most `--pool-max-idle-per-host`; 0 turns the warm-up off |
| `--max-in-flight N` | no cap | at most N requests in flight, over all the clients; at least 1 |
| `--no-requests-csv` | off | do not write `requests.csv`, and remove the one of an earlier run in `--out`; the report does not change |
| `--source-range` | — | IPv4 range to hand out, e.g. `192.0.2.0/24`; see [source addresses](source-addresses.md) |
| `--ua CLASS=STRING` | — | user agent for a `ua_class`; repeatable |
| `--header K:V` | — | extra header on every replayed request; repeatable |
| `--slow-path-prefix` | — | URI prefix of the expensive routes, checked separately |
| `--probe-ratio` | `3.0` | a route may reach this multiple of its control median |
| `--probe-floor-ms` | `100` | below this, a route always passes |
| `--slow-p50-ms` / `--slow-max-ms` | `1000` / `10000` | slow-path limits |
| `--metrics FILE_OR_MODE` | `http` | [metric set](metrics.md) to measure; repeatable |
| `--max METRIC:STAT=VALUE` | — | a statistic a run may not exceed, in the metric's unit; repeatable |
| `--min METRIC:STAT=VALUE` | — | a statistic a run may not fall below, in the metric's unit; repeatable |
| `--dry-run` | off | print the plan and exit; sends nothing |
| `--no-live` | off | do not draw the [live view](#live-view) |

The ramp, the warm-up and the cap have [their own page](load-shape.md). The probe, the guard and the verdict are in [the pass rules](pass-rules.md).

## Live view

On a terminal, `reflood run` draws a live view on stderr and redraws it four times a second. The view shows:

- the phase (control, warm-up, ramp, replay or drain) and its progress
- the sends: done, planned, behind the plan, the rate and the requests in flight
- the answers by status class, the errors and the latency, without the ramp
- at most three metrics of the `--metrics` set, except `gaps` and the `http` mode
- the p99 latency and the highest in-flight count over the replay, as curves with a scale to 3 times the median; a slow slice turns yellow, then red
- the pass rules so far, except the metric limits, and the guard state

The view is on when stderr is a terminal of at least 80 columns and 11 rows, and `TERM` is not `dumb`. A `NO_COLOR` that is not empty turns the colors off. `--no-live` turns the view off. Without the view, the run prints one progress line on stderr every 60 seconds. At the end, the view goes away and the run prints its summary.

## Metric limits

A `--max` or `--min` limit names one statistic of one metric of the set, for example `--max ttft:p99=500` with `--metrics llm-openai`. An unknown metric or statistic is a usage error, in a dry run too. A broken limit, or one the run could not measure, fails the run.

## The requests

reflood speaks HTTP/1.1. Every replayed request carries `X-Reflood-Run: <label>` and a user agent chosen from its `ua_class` (default `Mozilla/5.0 (compatible; reflood/<version>)`). [The corpus](corpus.md#the-request-headers) gives the order of all the headers. reflood follows a redirect at most twice, and only to the same origin; any other redirect is a replay error.

## The host

On Linux, `reflood run` warns when more than half of the local port range is in TIME_WAIT. Then wait about 60 s before the next run. It also grows its fd table once at the start, to the soft `RLIMIT_NOFILE` (at most 65536). reflood changes no system setting.
