#!/usr/bin/env python3
"""Ukur RTT dan offset jam lokal terhadap server Binance lewat /api/v3/time."""
import http.client
import json
import statistics
import time

HOST = "data-api.binance.vision"
N = 30

conn = http.client.HTTPSConnection(HOST, timeout=10)
rtts, offsets = [], []
for i in range(N):
    t0 = time.time()
    conn.request("GET", "/api/v3/time", headers={"User-Agent": "vega-clock-probe"})
    body = conn.getresponse().read()
    t1 = time.time()
    server_ms = json.loads(body)["serverTime"]
    if i > 0:  # sampel pertama memuat handshake TCP dan TLS
        rtts.append((t1 - t0) * 1000)
        offsets.append(server_ms - (t0 + t1) / 2 * 1000)  # > 0: jam lokal tertinggal
    time.sleep(0.5)

print(f"RTT    : median={statistics.median(rtts):.0f} ms  min={min(rtts):.0f}  maks={max(rtts):.0f}")
print(f"Offset : median={statistics.median(offsets):+.0f} ms  min={min(offsets):+.0f}  maks={max(offsets):+.0f}")
print("Offset > 0 berarti jam lokal tertinggal. Ketelitian offset sekitar setengah RTT.")