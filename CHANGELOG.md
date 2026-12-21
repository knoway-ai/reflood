# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

- `reflood run`: a live view on the terminal, with the progress, the
  latency curves and the pass rules; `--no-live` turns it off.

## [0.1.0] - 2026-12-20

First public release.

- `reflood run`: open-loop replay of a corpus at its recorded speed, a
  human probe, a read-only throughput guard, a pass rule and a report
  (`report.md`, `report.json`, CSV files).
- `reflood run` options: one source address per recorded client, a send
  ramp, a connection warm-up, an in-flight cap, limits on any metric
  statistic, and the metric modes `http`, `llm-openai` and
  `llm-anthropic`.
- `reflood gen`: a synthetic corpus from request templates.
- `reflood compare`: what a proxy adds between two runs, with limits.
- `reflood metrics show | check`, `reflood peak` and
  `reflood convert caddy`.
- Exit codes: 0 PASS, 1 FAIL, 2 usage or I/O, 3 ABORTED, 4 TARGET-DOWN.

[Unreleased]: https://github.com/knoway-ai/reflood/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/knoway-ai/reflood/releases/tag/v0.1.0
