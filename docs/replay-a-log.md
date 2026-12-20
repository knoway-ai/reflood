# Replay an access log

reflood replays a recorded HTTP access log at its original speed. Turn the log into a [corpus](corpus.md), find the busiest hour, and replay it:

```sh
reflood convert caddy access.log --out incident.jsonl
reflood peak --corpus incident.jsonl
reflood run --corpus incident.jsonl \
  --base http://127.0.0.1:8080 \
  --window peak-hour \
  --label before-fix
```

The verdict is in `./reflood-out/before-fix/report.md`. See [`reflood run`](run.md) for every flag.

## reflood peak

`peak` prints the clock hour with the largest **sum of `duration`**: the hour that cost the server the most.

## reflood convert caddy

```sh
reflood convert caddy access.log \
  --out incident.jsonl \
  --name 203.0.113.9=gptbot-1 \
  --ua-class internal=our-monitor
```

`convert caddy` reads the JSON access log of Caddy:

- The corpus `ts` is the log `ts` minus the `duration`: Caddy logs a request at its end.
- The client is the `client_ip` of the line, or its `remote_ip`.
- Client addresses never reach the corpus: each address becomes `c-<hex of blake2b-48(salt || ip)>`, with a random salt that is never written. `--name <ip>=<label>` gives an address a fixed label.
- An `--out` name that ends in `.zst` is written compressed.

`--ua-class <class>=<substring>` adds a rule. The first lower-case substring match wins. Your rules come before the built-in ones:

| substring | class |
|---|---|
| `gptbot` | `gptbot` |
| `claudebot` | `claudebot` |
| `oai-searchbot`, `chatgpt-user` | `openai-other` |
| `bot`, `crawler`, `spider`, `scan` | `other-bot` |
| `mozilla` | `browser` |
| anything else | `other` |
