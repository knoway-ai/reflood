# Pass rules

## The probe

A second client, the human probe, times a short list of pages (`--probe-routes`, default `/`). It first runs a control phase on the quiet target (`--control-passes`), then probes during the replay. The rules compare the two phases. A probe is a plain `GET`: it carries no `--header` value.

## The pass rule

A run passes when all of these hold:

- every probe route: `p99_replay ≤ max(--probe-ratio × median_control, --probe-floor-ms)`; a route with fewer than 5 replay samples, or with no control sample, warns instead of failing;
- zero probe errors: no answer, or a status of 500 or above;
- the `--slow-path-prefix` subset: p50 below `--slow-p50-ms`, max below `--slow-max-ms` (an empty subset passes, with a note);
- the replay produced no more 5xx than the corpus recorded in the window;
- zero replay errors: no connect error, timeout, cut answer, refused redirect or SSE line above 16 MiB;
- the p99 send lag stayed at or below 100 ms (else TOOL-LAGGED: reflood was the bottleneck);
- every `--max` and `--min` [metric limit](run.md#metric-limits) held.

## The guard

The guard is optional and read-only. Every guard window (`--guard-window-secs`), it reads each `--guard-metric` from each `--guard-url` (ending in `/metrics`). Two guard windows in a row below `--guard-min-per-window`, or three failed scrapes in a row, stop the run. A counter that goes back skips that guard window and the next. `--guard-url` needs `--guard-metric` and `--guard-min-per-window`, or `--no-guard`.

## TARGET-DOWN

TARGET-DOWN means that the probe could not connect three passes in a row. A target that only answers late fails through the probe-error rule.

See [the exit codes](exit-codes.md) for each verdict.
