# Source addresses on Linux

`reflood run --source-range` gives each recorded client its own source address, from the third address of the range on. Rate limiters and per-peer limits then see the recorded clients. The last address is for the probe. Without the flag, all clients share one address.

Many rate limiters trust a loopback peer, so use a non-loopback range. On Linux, a *local route* serves a whole range on the loopback device:

```sh
# TEST-NET-1 (RFC 5737): never routed on the internet.
sudo ip route add local 192.0.2.0/24 dev lo
```

The route disappears on reboot.
