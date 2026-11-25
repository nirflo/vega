#!/usr/bin/env python3
"""Tes skala bestBidAsk: subscribe banyak simbol, ukur exponent, laju pesan, simbol diam."""
import argparse
import asyncio
import collections
import json
import os
import statistics
import struct
import sys
import time
import urllib.request

import probe  # tools/probe.py: load_env, connect, konstanta schema

INFO_URL = "https://data-api.binance.vision/api/v3/exchangeInfo"


def pick_symbols(n):
    req = urllib.request.Request(INFO_URL, headers={"User-Agent": "vega-scale-probe"})
    with urllib.request.urlopen(req, timeout=30) as r:
        d = json.load(r)
    syms = sorted(x["symbol"] for x in d["symbols"] if x["status"] == "TRADING")
    step = max(1, len(syms) // n)          # sebar merata supaya campuran quote asset
    return syms[::step][:n], len(syms)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("-n", "--num", type=int, default=300, help="jumlah simbol (maks 1024)")
    ap.add_argument("-t", "--seconds", type=int, default=30, help="lama mendengarkan")
    ap.add_argument("--batch", type=int, default=100, help="stream per pesan SUBSCRIBE")
    args = ap.parse_args()
    if not 1 <= args.num <= 1024:
        sys.exit("--num harus 1..1024 (batas per koneksi)")

    probe.load_env(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".env"))
    key = os.environ.get(probe.ENV_API_KEY)
    if not key:
        sys.exit(f"{probe.ENV_API_KEY} tidak ada di .env")

    syms, total = pick_symbols(args.num)
    streams = [f"{s.lower()}@bestBidAsk" for s in syms]
    print(f"universe TRADING: {total} | dipilih: {len(syms)} | batch={args.batch}, durasi={args.seconds}s")

    msgs = collections.Counter()
    exps = collections.defaultdict(set)   # (priceExp, qtyExp) -> {simbol}
    lags, odd, text_frames, nbytes = [], 0, [], 0

    async with probe.connect("/ws", key) as ws:
        t_sub = time.monotonic()
        for i in range(0, len(streams), args.batch):
            await ws.send(json.dumps({"method": "SUBSCRIBE", "params": streams[i:i + args.batch], "id": i // args.batch + 1}))
            await asyncio.sleep(0.25)     # <= 4 pesan/detik, di bawah batas 5
        print(f"subscribe selesai dalam {time.monotonic() - t_sub:.1f}s")

        end = time.monotonic() + args.seconds
        count_i = 0
        while (left := end - time.monotonic()) > 0:
            try:
                m = await asyncio.wait_for(ws.recv(), left)
            except asyncio.TimeoutError:
                break
            if isinstance(m, str):
                text_frames.append(m[:160])
                continue
            nbytes += len(m)
            if len(m) < probe.HDR_LEN + 1:
                odd += 1
                continue
            blk, tid, sid, ver = struct.unpack_from("<HHHH", m, 0)
            if tid != probe.BBA_TEMPLATE or sid != probe.SCHEMA_ID or blk < probe.BBA_BLOCK:
                odd += 1
                continue
            ev, _upd, pe, qe = struct.unpack_from("<qqbb", m, probe.HDR_LEN)
            n = m[probe.HDR_LEN + blk]
            sym = m[probe.HDR_LEN + blk + 1: probe.HDR_LEN + blk + 1 + n].decode("utf-8", "replace")
            msgs[sym] += 1
            exps[(pe, qe)].add(sym)
            count_i += 1
            if count_i % 20 == 0:
                lags.append((time.time_ns() // 1000 - ev) / 1000)

    total_msgs = sum(msgs.values())
    secs = args.seconds
    print(f"\n=== Hasil ({secs}s)")
    print(f"pesan biner: {total_msgs} ({total_msgs / secs:.0f}/s), {nbytes / secs / 1024:.1f} KiB/s, di luar schema: {odd}")
    print(f"frame teks: {len(text_frames)} -> {text_frames[:3]}")
    print(f"simbol bersuara: {len(msgs)}/{len(syms)}  |  DIAM selama {secs}s: {len(syms) - len(msgs)}")
    silent = [s for s in syms if s not in msgs]
    print("  contoh diam:", silent[:12])
    if msgs:
        rates = sorted(msgs.values())
        print(f"pesan per simbol: median={statistics.median(rates):.0f}, "
              f"p90={rates[int(len(rates) * 0.9) - 1]}, maks={rates[-1]} ({msgs.most_common(1)[0][0]})")
    print("\nexponent (priceExp, qtyExp) -> jumlah simbol:")
    for k, v in sorted(exps.items()):
        print(f"  {k}: {len(v)} simbol, contoh {sorted(v)[:5]}")
    if lags:
        print(f"\nselisih lokal - server: median={statistics.median(lags):+.0f} ms, "
              f"min={min(lags):+.0f}, maks={max(lags):+.0f}")


asyncio.run(main())
