# The corpus

A corpus is a JSONL file: one JSON object per line. It can be compressed with zstd: reflood reads a `.jsonl.zst` file by its extension.

| field | type | meaning |
|---|---|---|
| `ts` | number | unix time of the arrival of the request, seconds, fractional |
| `duration` | number | how long the original server took, in seconds |
| `method` | string | `GET`, `HEAD`, `POST` or `OPTIONS`; anything else is skipped and counted |
| `uri` | string | path plus query string, starting with `/` |
| `status` | number | status the original server returned (optional) |
| `size` | number | response body size in bytes (optional) |
| `client` | string | opaque client identity; one source address is mapped per distinct value |
| `ua_class` | string | coarse user-agent class, used to pick the replay user agent (optional, default `other`) |
| `body` | JSON value | exact request body, sent as the JSON text written here, byte for byte; POST only — a body on GET, HEAD or OPTIONS is malformed and counted (optional) |
| `headers` | object | string-to-string request headers; each is sent after the built-in ones (optional) |

```json
{"ts":1767225600.0,"duration":0.013,"method":"GET","uri":"/index.html","status":200,"size":121,"client":"c-2b3c4d5e6f70","ua_class":"browser"}
{"ts":1767225600.5,"duration":0.240,"method":"POST","uri":"/v1/chat","status":200,"size":89,"client":"c-2b3c4d5e6f70","ua_class":"gptbot","headers":{"X-Flag":"yes"},"body":{"model":"gpt","prompt":"hello"}}
```

Malformed lines are skipped and counted, never fatal. `examples/small.jsonl` is a small synthetic corpus.

To make a corpus, [convert an access log](replay-a-log.md#reflood-convert-caddy) or [generate synthetic load](gen.md).

## The request headers

reflood sets the headers in this order. A later value replaces an earlier one.

1. The `ua_class` user agent.
2. `Content-Type: application/json`, when the record has a `body`.
3. The record `headers`.
4. The `--header` flags.
5. `X-Reflood-Run: <label>`.

So a secret, such as an API key, can stay out of the corpus.
