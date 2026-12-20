# Ramp, warm-up and cap

These three `reflood run` flags are off by default.

## The ramp

`--ramp-secs N` raises the send rate linearly from 0 to the full rate in the first N seconds, so the connection pools fill first. reflood still sends every request; the replay takes N/2 seconds longer.

- The ramp requests show on a `ramp:` line and in the `ramp` block of `report.json`.
- The other statistics and the probe rules leave them out.
- `probe.csv` gives the probes of the ramp the phase `ramp`.
- The send lag, the in-flight peak, the header request counts and the TARGET-DOWN stop still cover the whole replay.
- The `in_ramp` column of `requests.csv` marks the ramp requests.

N is at most 86400. A ramp that holds every request of the window is a usage error.

## The warm-up

`--warm-connections N` sends N `HEAD` requests to `--base` in each replay client pool, all at once, after the control phase. Each request carries `X-Reflood-Warm: 1` and waits at most 5 s. Any HTTP answer counts as an opened connection.

- The warm-up is not part of the replay time or of any statistic. The run prints a `warm-up:` line, and `report.json` gets a `warm` block.
- N above `--pool-max-idle-per-host` is a usage error.
- With `--source-range`, each client pool warms up, so the burst opens N times the client count of sockets. Check the open file limit (`ulimit -n`) first.

## The cap

`--max-in-flight N` closes the loop at N requests in flight over all clients. A due request then waits for a free slot, in plan order. This wait is the **cap wait**. The send lag counts after it, so the 100 ms rule stays about the tool.

For a capacity test, set N well above the steady in-flight count: in the open loop, a short stall of the target can use up the local ports of the host. Without `--source-range`, give `--pool-max-idle-per-host N --warm-connections N` with the same N. With `--source-range`, these flags apply to each client pool.

The report header gets two lines, and `report.json` a `cap` block (`[p50, p99, max]` in ms):

```
cap: at most 64 in flight, peak 64; cap wait p50 0 ms, p99 41 ms, max 230 ms
latency: p50 12 ms, p99 180 ms, max 950 ms; from the planned time to the end of the answer p50 12 ms, p99 210 ms, max 1180 ms
```

The last number is the cap wait plus the send lag plus the latency: the cap hides a stall of the target from the latency.
