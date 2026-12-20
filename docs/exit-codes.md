# Exit codes

| code | meaning |
|---|---|
| 0 | PASS — every rule held |
| 1 | FAIL — a rule broke |
| 2 | usage or I/O error |
| 3 | ABORTED — the guard stopped the run, or three scrapes in a row failed |
| 4 | TARGET-DOWN — three probe passes in a row could not reach the target |
