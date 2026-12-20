# Synthetic load

`reflood gen` writes a synthetic [corpus](corpus.md) from a template file.

```sh
reflood gen \
  --template api.jsonl \
  --rate 50 \
  --duration 120 \
  --arrival poisson \
  --clients 8 \
  --out synthetic.jsonl.zst
```

The template file holds one request template per line. `method` and `uri` are required. `body` (`POST` only), `headers`, `ua_class` (default `other`) and `weight` (default 1) are optional. A malformed line is a usage error.

```jsonl
{"method":"GET","uri":"/v1/models"}
{"method":"POST","uri":"/v1/chat/completions","ua_class":"openai-other","weight":2,"body":{"model":"gpt-4o","messages":[{"role":"user","content":"hello"}]}}
```

| flag | default | meaning |
|---|---|---|
| `--rate` | — | requests per second |
| `--duration` | — | length of the file, seconds |
| `--out` | — | corpus file to write; `.zst` is written compressed |
| `--arrival uniform \| poisson` | `uniform` | even spacing, or exponential gaps with mean `1 / rate` |
| `--seed` | `1` | seed of every draw: the same seed writes the same bytes |
| `--clients` | `1` | count of distinct clients, `c-1` to `c-N`, taken in turn |
| `--start-ts` | `1767225600` | unix time of offset 0 |

Generated records carry `duration` 0 and no `status` or `size`. `gen` writes the file as a stream, so any rate and duration fit in memory.
