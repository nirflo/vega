#!/usr/bin/env python3
"""Rekam bobot dan harga resmi index Binance tiap --interval detik (JSONL gzip per hari, UTC).

Satu baris per index: recv_us, symbol, index_price, funding, components [[base, quote, bobot], ...].
Hanya memakai pustaka bawaan Python.
"""
import argparse
import gzip
import json
import os
import time
import urllib.request

API = "https://fapi.binance.com"


def get(path):
    with urllib.request.urlopen(API + path, timeout=15) as r:
        return json.load(r)


def snapshot(symbols):
    out = []
    for x in get("/fapi/v1/indexInfo"):
        if x["symbol"] not in symbols:
            continue
        p = get("/fapi/v1/premiumIndex?symbol=" + x["symbol"])
        out.append({
            "recv_us": time.time_ns() // 1000, "symbol": x["symbol"],
            "index_price": float(p["indexPrice"]), "funding": float(p["lastFundingRate"] or 0),
            "components": [[c["baseAsset"], c["quoteAsset"], float(c["weightInPercentage"])]
                           for c in x["baseAssetList"]],
        })
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--symbols", default="BTCDOMUSDT")
    ap.add_argument("--interval", type=int, default=60)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    while True:
        try:
            rows = snapshot(set(a.symbols.split(",")))
            if not rows:
                print("WARN index tidak ditemukan", flush=True)
            name = "indexinfo-%s.jsonl.gz" % time.strftime("%Y%m%d", time.gmtime())
            with gzip.open(os.path.join(a.out, name), "at") as f:
                for r in rows:
                    f.write(json.dumps(r, separators=(",", ":")) + "\n")
        except Exception as e:  # jaringan putus: coba lagi di putaran berikutnya
            print("WARN", type(e).__name__, e, flush=True)
        time.sleep(a.interval - time.time() % a.interval)


if __name__ == "__main__":
    main()
