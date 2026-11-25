#!/usr/bin/env python3
"""Probe Binance SBE bestBidAsk: akses, framing, layout biner, exponent.

Kredensial dibaca dari ../.env (atau environment):
  BINANCE_API_KEY              -> header X-MBX-APIKEY (wajib)
  BINANCE_SBE_PRIVATE_KEY_B64  -> tidak dipakai SBE; hanya dicek bentuknya
Isi kredensial tidak pernah dicetak.
"""
import argparse
import asyncio
import base64
import binascii
import json
import os
import struct
import sys
import time

import websockets

HOST = "wss://stream-sbe.binance.com"
ENV_API_KEY = "BINANCE_API_KEY"
ENV_PRIV = "BINANCE_SBE_PRIVATE_KEY_B64"
HDR_LEN = 8            # messageHeader: blockLength, templateId, schemaId, version (uint16 x4)
BBA_BLOCK = 50         # 8 + 8 + 1 + 1 + 4*8
BBA_TEMPLATE = 10001   # BestBidAskStreamEvent
SCHEMA_ID = 1
WS_MAJOR = int(websockets.__version__.split(".")[0])


def load_env(path):
    try:
        f = open(path)
    except FileNotFoundError:
        return
    with f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            if line.startswith("export "):
                line = line[7:]
            k, v = line.split("=", 1)
            v = v.strip()
            if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
                v = v[1:-1]
            os.environ.setdefault(k.strip(), v)


def check_private_key():
    raw = os.environ.get(ENV_PRIV)
    if not raw:
        print(f"[env] {ENV_PRIV}: tidak ada (tidak dibutuhkan untuk SBE)")
        return
    try:
        blob = base64.b64decode(raw + "=" * (-len(raw) % 4), validate=True)
    except (binascii.Error, ValueError):
        print(f"[env] {ENV_PRIV}: BUKAN base64 yang valid")
        return
    if blob.lstrip().startswith(b"-----BEGIN"):
        kind = "PEM"
    elif blob[:1] == b"\x30":
        kind = "DER"
    else:
        kind = "format tidak dikenali"
    print(f"[env] {ENV_PRIV}: base64 valid, {len(blob)} byte, {kind} "
          f"(tidak dipakai untuk SBE; isi tidak ditampilkan)")


def to_fixed_1e8(mantissa, exponent):
    """mantissa * 10^exponent dalam skala tetap 1e-8 (int), seperti Tick kita."""
    s = exponent + 8
    return mantissa * 10 ** s if s >= 0 else mantissa // 10 ** (-s)


def decode(m: bytes) -> str:
    if m[:1] in (b"{", b"["):
        return "JSON dalam frame biner (kemungkinan pembungkus): " + m[:300].decode(errors="replace")
    if len(m) < HDR_LEN:
        return f"frame terlalu pendek ({len(m)} B) hex={m.hex()}"
    blk, tid, sid, ver = struct.unpack_from("<HHHH", m, 0)
    head = f"len={len(m)} blockLength={blk} templateId={tid} schemaId={sid} version={ver}"
    if tid != BBA_TEMPLATE or sid != SCHEMA_ID:
        return head + " -> BUKAN BestBidAsk/schema 1; hex=" + m[:32].hex()
    if blk < BBA_BLOCK or len(m) < HDR_LEN + blk + 1:
        return head + " -> blockLength/ukuran tidak sesuai schema"
    ev, upd, pe, qe, bp, bq, ap, aq = struct.unpack_from("<qqbbqqqq", m, HDR_LEN)
    n = m[HDR_LEN + blk]
    sym = m[HDR_LEN + blk + 1: HDR_LEN + blk + 1 + n].decode("utf-8", "replace")
    lag_ms = (time.time() * 1e6 - ev) / 1e3
    return (
        f"{head}\n"
        f"    {sym}  ev_us={ev}  bookUpdateId={upd}  priceExp={pe}  qtyExp={qe}  (lag lokal ~{lag_ms:.0f} ms)\n"
        f"    bid={bp * 10.0 ** pe:.8f} x {bq * 10.0 ** qe:.8f} | ask={ap * 10.0 ** pe:.8f} x {aq * 10.0 ** qe:.8f}\n"
        f"    skala 1e-8 -> bid_px={to_fixed_1e8(bp, pe)} ask_px={to_fixed_1e8(ap, pe)} "
        f"bid_qty={to_fixed_1e8(bq, qe)} ask_qty={to_fixed_1e8(aq, qe)}\n"
        f"    hex[:24]={m[:24].hex()}"
    )


def connect(path, key):
    hdr = {"X-MBX-APIKEY": key}
    kw = {"additional_headers": hdr} if WS_MAJOR >= 14 else {"extra_headers": hdr}
    return websockets.connect(HOST + path, open_timeout=15, ping_interval=None, **kw)


def describe_error(e):
    resp = getattr(e, "response", None)
    code = getattr(resp, "status_code", None) or getattr(e, "status_code", None)
    body = getattr(resp, "body", None)
    snippet = body[:200].decode(errors="replace") if body else ""
    return f"{type(e).__name__} status={code} {snippet or e}"


async def run(title, path, key, count, subscribe=None):
    print(f"\n=== {title}  ({path})")
    got_bin = 0
    try:
        async with connect(path, key) as ws:
            if subscribe:
                await ws.send(json.dumps({"method": "SUBSCRIBE", "params": subscribe, "id": 1}))
            while got_bin < count:
                m = await asyncio.wait_for(ws.recv(), 15)
                if isinstance(m, str):
                    print("  TEXT:", m[:300])
                else:
                    got_bin += 1
                    print("  BIN :", decode(m))
        return "OK"
    except Exception as e:  # noqa: BLE001 - probe: tampilkan apa pun yang terjadi
        msg = describe_error(e)
        print("  GAGAL:", msg)
        if "status=403" in msg:
            print("  petunjuk: 403 = ditolak. Cek: getent hosts stream-sbe.binance.com "
                  "(harus IP Binance, bukan Cloudflare/ISP).")
        elif "status=401" in msg:
            print("  petunjuk: 401 = key salah, bukan Ed25519, atau IP tidak ada di whitelist key.")
        return "GAGAL"


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbols", default="btcusdt,ethusdt", help="huruf kecil, dipisah koma")
    ap.add_argument("--count", type=int, default=3, help="jumlah pesan biner per mode")
    ap.add_argument("--only", choices=["A", "B", "C"], help="jalankan satu mode saja")
    args = ap.parse_args()

    load_env(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".env"))
    check_private_key()
    key = os.environ.get(ENV_API_KEY)
    if not key:
        sys.exit(f"\n{ENV_API_KEY} tidak ada di .env. Header X-MBX-APIKEY butuh string API key dari "
                 f"Binance (API Management), bukan private key.")
    print(f"[env] {ENV_API_KEY}: ada ({len(key)} karakter), websockets {websockets.__version__}")

    syms = [s.strip().lower() for s in args.symbols.split(",") if s.strip()]
    streams = [f"{s}@bestBidAsk" for s in syms]
    modes = {
        "A": ("A. raw stream", f"/ws/{streams[0]}", None),
        "B": ("B. combined stream", "/stream?streams=" + "/".join(streams), None),
        "C": ("C. live SUBSCRIBE", "/ws", streams),
    }
    results = {}
    for k, (title, path, sub) in modes.items():
        if args.only and args.only != k:
            continue
        results[k] = await run(title, path, key, args.count, sub)

    print("\n=== Ringkasan:", ", ".join(f"{k}={v}" for k, v in results.items()))


if __name__ == "__main__":
    asyncio.run(main())
