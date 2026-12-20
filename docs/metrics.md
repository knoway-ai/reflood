# Metrics

`reflood run --metrics <FILE or MODE>` measures a metric set. The flag is repeatable, and a name can be in one input only. The default is the `http` mode.

## The three modes

| mode | what it measures |
|---|---|
| `http` | `total`, `headers`, `first_byte` timers between the fixed events |
| `llm-openai` | the `http` timers, plus `ttft`, `itl`, `decode`, `output_tokens` and `tokens_per_s`, matching OpenAI SSE deltas; a stream has usage only with `"stream_options": {"include_usage": true}` |
| `llm-anthropic` | the same as `llm-openai`, matching Anthropic's `content_block_delta` and `message_delta` events |

Ask for a stream in the request body to get `ttft`, `itl`, `decode` and `tokens_per_s`.

## The metric file

A metric file is a TOML file. It declares **events** (points in the life of a request) and **metrics** (what the report measures). The built-in modes use the same format: start your own file from `reflood metrics show <MODE>`.

```sh
reflood metrics show llm-openai   # print a built-in mode
reflood metrics check run.toml    # parse, merge and validate
```

`check` reports every problem, and exits 2 on a problem.

## Events

Each event lives under `[events.<name>]` and matches points in a response stream. A name uses lowercase letters, digits and `_`, and starts with a letter.

| key | matches |
|---|---|
| `sse_event = "type"` | an SSE event whose `event:` field equals `type` |
| `sse_json = "/pointer"` | an SSE `data:` whose JSON pointer is present and not null |
| `non_empty = true` | adds: the value at the pointer is not `""`, `[]` or `{}` |
| `chunk = true` | any body chunk |

Give at least one matcher. `chunk` cannot go with the `sse_*` keys, and `non_empty` needs `sse_json`. `sse_event` and `sse_json` together means that both must hold. A JSON pointer is empty or starts with `/`.

Four events need no declaration: `sent`, `headers`, `first_byte`, `end`. No file may declare those names.

An SSE event is timed at the arrival of the body chunk that completes it.

## Metric kinds

Each metric lives under `[metrics.<name>]` and carries exactly one kind:

| kind | measures | example |
|---|---|---|
| `timer = ["from", "to"]` | milliseconds between two single points | `ttft = { timer = ["sent", "first:token"] }` |
| `gaps = "event"` | milliseconds between consecutive occurrences | `itl = { gaps = "token" }` |
| `count = "event"` | occurrences | `errors = { count = "bad" }` |
| `value = src` or an array of them | a number: a header, a pointer in the body, or a pointer in an event's JSON | `output_tokens` |
| `ratio = ["a", "b"]` | per request, `a` divided by `b` | `tokens_per_s = { ratio = ["output_tokens", "decode"] }` |

A point in a `timer` is a fixed event, `first:<event>`, `last:<event>` or a bare name. Write a fixed event bare: it happens once, and `first:sent` is an error. A bare name of a *declared* event means every occurrence, so in a `timer` you must write `first:` or `last:` there. A `value` source takes a declared event in the three forms, and a bare name sums over every occurrence. `gaps` and `count` take one bare event name.

A `value` source is one of:

```toml
{ header = "x-ratelimit-remaining" }
{ body_json = "/usage/completion_tokens" }
{ event = "last:usage", json = "/usage/completion_tokens" }
```

In a list of sources, the first one that yields a number wins. A `ratio` needs two per-request metrics (never `gaps`) and no cycles. Inside a ratio, a timer counts in seconds. `tokens_per_s` divides all output tokens by the time from the first token to the end, so it reads n/(n-1) high for n tokens.

A `body_json` source buffers at most 16 MiB of the response body for each request in flight. A larger body yields nothing. reflood never parses a `text/event-stream` body as JSON. A value is a sample only when the response completed.

## Optional keys

- `report = ["p50", "p95", "sum"]` with any of `min`, `p50`, `p90`, `p95`, `p99`, `max`, `mean`, `sum`, `rate`. `rate` is `sum` per second of replay, without the ramp. Defaults: timers and `gaps` → `p50, p95, p99, max`; `count` and `value` → `p50, p99, sum`; `ratio` → `p50, p99, mean`.
- `unit = "ms"`: a label for the report. Defaults to `ms` for `timer` and `gaps`, and to nothing for the rest.

## Precision

The statistics come from a histogram. `samples`, `missing`, `min` and `max` are exact. A percentile `p` is the sample at index ⌊p × n⌋ of the n sorted samples, counted from 0. It reads less than 0.025 % toward zero (an integer up to 8192 is exact). `sum`, `mean` and `rate` come from a compensated sum. A `gaps` metric keeps three significant digits, and its percentile `p` is the sample of rank ⌈p × n⌉.

To put a limit on a statistic, see [metric limits](run.md#metric-limits).
