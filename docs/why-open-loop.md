# Why open loop

reflood is open loop. Each request leaves at its planned time, whether or not the earlier requests have answered. A slow target cannot slow down the load, so its slow answers show in the results.

## Coordinated omission

Most load tools are closed loop: a virtual user waits for an answer before it sends its next request. When the target stalls, the tool sends less and records few of the slow requests. This error is coordinated omission. The percentiles then look better than what real users see. Real users do not wait for each other.

## An example

This example comes from a simple model, not from a run. The target answers in 10 ms and stalls once for 10 s in a 100 s test.

| tool | requests | requests that meet the stall | p99 |
|---|---|---|---|
| one closed-loop user | 9,001 | 1 | 10 ms |
| reflood at 100 requests per second | 10,000 | 1,000 | about 9 s |

## A check that the open loop held

A p99 send lag above 100 ms fails the run (TOOL-LAGGED): the tool was the bottleneck, not the target.

`reflood run --max-in-flight N` closes the loop on purpose. See [the cap](load-shape.md#the-cap).
