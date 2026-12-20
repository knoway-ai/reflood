# reflood

reflood is an open-loop load tester for HTTP and LLM APIs:

- **Replay**: it replays an access log at its original speed or faster.
- **Open loop**: the load keeps its schedule when the target stalls, so the slow answers show in the percentiles.
- **LLM metrics**: time to first token, inter-token latency, tokens per second.
- **Proxy overhead**: `reflood compare` shows the latency a proxy adds to a direct run.

## Getting started

### Install

This needs Rust 1.99.1 or newer and a C compiler.

```sh
cargo install --locked --git https://github.com/knoway-ai/reflood --tag v0.1.0
```

### Try it on a local server

```sh
python3 -m http.server 8080 &
echo '{"method":"GET","uri":"/"}' > get.jsonl
reflood gen --template get.jsonl --rate 10 --duration 10 --arrival poisson --out load.jsonl.zst
reflood run --corpus load.jsonl.zst --base http://127.0.0.1:8080 --label try --control-passes 0
```

Each run writes `reflood-out/<label>/report.md` and exits 0 on [PASS](docs/pass-rules.md). `--control-passes 0` skips the control phase, which takes 5 minutes.

### Replay an access log

Replay the busiest hour of a Caddy access log:

```sh
reflood convert caddy access.log --out incident.jsonl
reflood run --corpus incident.jsonl --base http://127.0.0.1:8080 --window peak-hour --label before-fix
```

The run takes 65 minutes: the control phase, then the hour. `--speed 4` replays the hour in 15 minutes.

### Load an LLM API

Write one request in `chat.jsonl`. Set `model` to a model of your endpoint.

```jsonl
{"method":"POST","uri":"/v1/chat/completions","body":{"model":"demo","messages":[{"role":"user","content":"hello"}],"stream":true,"stream_options":{"include_usage":true}}}
```

```sh
reflood gen --template chat.jsonl --rate 10 --duration 120 --arrival poisson --out load.jsonl.zst
reflood run --corpus load.jsonl.zst --base http://127.0.0.1:8080 --label first \
  --metrics llm-openai --header "Authorization: Bearer $API_KEY" --control-passes 0
```

## Documentation

- [Documentation](docs/SUMMARY.md)
  - [Why open loop](docs/why-open-loop.md)
  - [Guides](docs/SUMMARY.md#guides)
  - [Reference](docs/SUMMARY.md#reference)
- [Development](docs/development.md)
- [Changelog](CHANGELOG.md)

## License

[Apache-2.0](LICENSE)
