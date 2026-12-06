#!/usr/bin/env python3
"""Perkiraan selisih jam lokal terhadap Binance.

Offset diambil dari sampel dengan RTT terkecil, karena galat perkiraan
sebanding dengan RTT/2 dan sampel RTT kecil paling mendekati simetris.
Offset > 0 berarti jam lokal tertinggal.
"""
import http.client
import json
import ssl
import statistics
import sys
import time

HOST = "data-api.binance.vision"
PATH = "/api/v3/time"
SAMPLES = 40
BEST = 8
SPACING_S = 0.15


def connect():
    return http.client.HTTPSConnection(
        HOST, timeout=5, context=ssl.create_default_context())


def main():
    conn = connect()
    rtts = []
    pairs = []  # (rtt_ms, offset_ms)
    for _ in range(SAMPLES):
        try:
            t0 = time.time()
            conn.request("GET", PATH)
            resp = conn.getresponse()
            body = resp.read()
            t1 = time.time()
            server_ms = json.loads(body)["serverTime"]
        except Exception:
            conn.close()
            conn = connect()
            time.sleep(SPACING_S)
            continue
        rtt_ms = (t1 - t0) * 1000.0
        offset_ms = server_ms - ((t0 + t1) / 2.0) * 1000.0
        rtts.append(rtt_ms)
        pairs.append((rtt_ms, offset_ms))
        time.sleep(SPACING_S)
    conn.close()

    if len(pairs) < BEST:
        print("clock_probe: sampel tidak cukup (%d)" % len(pairs), file=sys.stderr)
        return 1

    best = sorted(pairs)[:BEST]
    offsets = [o for _, o in best]
    print("RTT    : median=%d ms  min=%d  maks=%d" % (
        statistics.median(rtts), min(rtts), max(rtts)))
    print("Offset : median=%+d ms  min=%+d  maks=%+d" % (
        statistics.median(offsets), min(offsets), max(offsets)))
    print("Offset > 0 berarti jam lokal tertinggal. "
          "Ketelitian offset sekitar setengah RTT.")
    return 0


if __name__ == "__main__":
    sys.exit(main())