#!/usr/bin/env python3
"""Baca log event biner Vega (src/event_log.hpp) dari Python.

Log berisi event jam yang belum diekspor ke Parquet (jam berjalan, ditambah jam yang menunggu exporter).
Format ditentukan oleh event_log.hpp; modul ini hanya pembaca tipis. Untuk validasi sumber kebenarannya
pakai `evlog check`. Butuh numpy; pandas hanya untuk read_tail dan attach_tail.

  from tail import read_tail, attach_tail
  df = read_tail("/home/rocky/vega/data/bybit/log", since_us=...)      # DataFrame, kolom seperti Parquet
  con = attach_tail(duckdb.connect(), "/home/rocky/vega/data/bybit")   # view `events` = Parquet + ekor

Kolom: recv_us, ev_us, symbol, bid_px, ask_px, bid_qty, ask_qty, flags (harga dan qty berskala 1e-8).
Urutan baris: recv_us naik (urutan di log untuk nilai yang sama). Baris kontrol memakai symbol '_conn'.
Blok yang rusak atau terpotong (crc, magic, panjang) dibuang mulai dari blok itu sampai akhir berkas,
sama dengan pembaca C++. Blok di ujung berkas yang sedang ditulis boleh belum lengkap.
"""
import mmap
import os
import re
import struct
import zlib

import numpy as np

EVENT_DTYPE = np.dtype([
    ("ev_us", "<i8"), ("recv_us", "<i8"), ("sym", "<i4"), ("flags", "<i4"),
    ("bid_px", "<i8"), ("ask_px", "<i8"), ("bid_qty", "<i8"), ("ask_qty", "<i8"),
])
assert EVENT_DTYPE.itemsize == 56

_FILE_HDR = struct.Struct("<8sIIqII")       # magic, versi, ukuran record, awal jam, bagian, cadangan
_BLK_HDR = struct.Struct("<IIIIII")         # magic, jenis, jumlah, panjang, crc, cadangan
_FILE_MAGIC = b"VEGAEVL1"
_BLOCK_MAGIC = 0x314B4C42
_KIND_SYMBOLS, _KIND_EVENTS = 1, 2
_HOUR_US = 3_600_000_000
_NAME_RE = re.compile(r"^ev-(\d{10})-(\d{3})\.evl$")


def list_files(log_dir):
    """[(path, hour_us, part)] urut (jam, bagian)."""
    import calendar
    import time
    out = []
    for name in os.listdir(log_dir):
        m = _NAME_RE.match(name)
        if not m:
            continue
        t = time.strptime(m.group(1), "%Y%m%d%H")
        out.append((os.path.join(log_dir, name), calendar.timegm(t) * 1_000_000, int(m.group(2))))
    out.sort(key=lambda x: (x[1], x[2]))
    return out


def _decode_symbols(buf, count):
    out, off = {}, 0
    for _ in range(count):
        sid, ln = struct.unpack_from("<iH", buf, off)
        off += 6
        out[sid] = bytes(buf[off:off + ln]).decode("utf-8", "replace")
        off += ln
    if off != len(buf):
        raise ValueError("tabel simbol rusak")
    return out


def read_file(path, verify=True):
    """Baca satu berkas. Mengembalikan (info, events, symbols):
    info    dict: hour_us, part, blocks, events, file_bytes, valid_bytes, error ('' bila bersih)
    events  numpy structured array (EVENT_DTYPE), salinan (aman setelah berkas ditutup)
    symbols dict id -> nama
    """
    info = {"hour_us": 0, "part": 0, "blocks": 0, "events": 0, "file_bytes": 0, "valid_bytes": 0, "error": ""}
    symbols, chunks = {}, []
    size = os.path.getsize(path)
    info["file_bytes"] = size
    if size < _FILE_HDR.size:
        info["error"] = "berkas lebih pendek dari header"
        return info, np.empty(0, EVENT_DTYPE), symbols
    with open(path, "rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as mm:
        magic, ver, rec, hour_us, part, _ = _FILE_HDR.unpack_from(mm, 0)
        if magic != _FILE_MAGIC or ver != 1 or rec != EVENT_DTYPE.itemsize:
            info["error"] = "header tidak dikenal (magic, versi, atau ukuran record)"
            return info, np.empty(0, EVENT_DTYPE), symbols
        info["hour_us"], info["part"] = hour_us, part
        off = _FILE_HDR.size
        while off + _BLK_HDR.size <= size:
            bmagic, kind, count, nbytes, crc, _ = _BLK_HDR.unpack_from(mm, off)
            if bmagic != _BLOCK_MAGIC:
                info["error"] = "magic blok tidak cocok"
                break
            if kind not in (_KIND_SYMBOLS, _KIND_EVENTS):
                info["error"] = "jenis blok tidak dikenal"
                break
            pad = (nbytes + 7) & ~7
            start = off + _BLK_HDR.size
            if start + pad > size:
                info["error"] = "blok terpotong"
                break
            if verify:
                want = zlib.crc32(mm[start:start + nbytes], zlib.crc32(mm[off + 4:off + 16]))
                if want != crc:
                    info["error"] = "crc blok tidak cocok"
                    break
            if kind == _KIND_SYMBOLS:
                try:
                    symbols = _decode_symbols(mm[start:start + nbytes], count)
                except (ValueError, struct.error):
                    info["error"] = "tabel simbol rusak"
                    break
            else:
                if count * EVENT_DTYPE.itemsize != nbytes:
                    info["error"] = "ukuran blok event salah"
                    break
                chunks.append(np.frombuffer(mm, dtype=EVENT_DTYPE, count=count, offset=start).copy())
                info["events"] += count
            info["blocks"] += 1
            off = start + pad
        if not info["error"] and off < size:
            info["error"] = "sisa byte lebih pendek dari header blok"
        info["valid_bytes"] = off
        if info["error"] and off < size:
            info["error"] += " (%d byte dibuang)" % (size - off)
    ev = np.concatenate(chunks) if chunks else np.empty(0, EVENT_DTYPE)
    return info, ev, symbols


def read_tail(log_dir, since_us=None, until_us=None, verify=True, warn=True):
    """Semua event di log_dir sebagai DataFrame (kolom seperti Parquet), diurutkan menurut recv_us.
    since_us / until_us (mikrodetik epoch, [since, until)) memilih berkas jam yang relevan dan memotong baris."""
    import pandas as pd
    frames = []
    for path, hour_us, _part in list_files(log_dir):
        if since_us is not None and hour_us + _HOUR_US <= since_us:
            continue
        if until_us is not None and hour_us >= until_us:
            continue
        info, ev, symbols = read_file(path, verify=verify)
        if warn and info["error"]:
            print("WARN %s: %s" % (path, info["error"]))
        if len(ev) == 0:
            continue
        if since_us is not None:
            ev = ev[ev["recv_us"] >= since_us]
        if until_us is not None:
            ev = ev[ev["recv_us"] < until_us]
        sym = ev["sym"]
        top = int(sym.max()) + 1 if len(sym) else 0
        lookup = np.full(max(top, 1), "_unknown", dtype=object)
        for sid, name in symbols.items():
            if 0 <= sid < len(lookup):
                lookup[sid] = name
        names = np.where(sym >= 0, lookup[np.clip(sym, 0, None)], "_conn")
        frames.append(pd.DataFrame({
            "recv_us": ev["recv_us"], "ev_us": ev["ev_us"], "symbol": names,
            "bid_px": ev["bid_px"], "ask_px": ev["ask_px"], "bid_qty": ev["bid_qty"], "ask_qty": ev["ask_qty"],
            "flags": ev["flags"],
        }))
    cols = ["recv_us", "ev_us", "symbol", "bid_px", "ask_px", "bid_qty", "ask_qty", "flags"]
    if not frames:
        return pd.DataFrame({c: [] for c in cols})
    df = pd.concat(frames, ignore_index=True)
    return df.sort_values("recv_us", kind="stable", ignore_index=True)


def attach_tail(con, exchange_dir, since_us=None):
    """Buat view `events` di koneksi DuckDB: Parquet (exchange_dir/events) untuk jam yang sudah diekspor,
    digabung dengan ekor dari exchange_dir/log. Jam yang masih punya berkas log diambil dari log saja,
    sehingga tidak ada baris ganda bila exporter baru saja selesai. Juga membuat view `quotes`."""
    log_dir = os.path.join(exchange_dir, "log")
    tail = read_tail(log_dir, since_us=since_us) if os.path.isdir(log_dir) else None
    con.register("events_tail", tail) if tail is not None else None
    files = list_files(log_dir) if os.path.isdir(log_dir) else []
    boundary = min((h for _, h, _ in files), default=None)
    pq = os.path.join(exchange_dir, "events", "date=*", "hour=*", "*.parquet")
    parts = []
    import glob
    if glob.glob(pq):
        where = "" if boundary is None else " WHERE recv_us < %d" % boundary
        parts.append("SELECT recv_us, ev_us, symbol, bid_px, ask_px, bid_qty, ask_qty, flags FROM "
                     "read_parquet('%s', union_by_name = true)%s" % (pq.replace("'", "''"), where))
    if tail is not None:
        parts.append("SELECT recv_us, ev_us, symbol, bid_px, ask_px, bid_qty, ask_qty, flags FROM events_tail")
    if not parts:
        raise FileNotFoundError("tidak ada Parquet maupun log di " + exchange_dir)
    con.execute("CREATE OR REPLACE VIEW events AS " + " UNION ALL ".join(parts))
    con.execute("CREATE OR REPLACE VIEW quotes AS SELECT recv_us, ev_us, symbol, bid_px, ask_px, bid_qty, ask_qty "
                "FROM events WHERE flags & 255 IN (0, 4)")
    return con


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(description="Ringkasan log event biner")
    ap.add_argument("log_dir")
    ap.add_argument("--no-verify", action="store_true", help="lewati pemeriksaan crc")
    a = ap.parse_args()
    for p, h, part in list_files(a.log_dir):
        i, ev, sy = read_file(p, verify=not a.no_verify)
        print("%s: bagian=%d blok=%d event=%d simbol=%d byte=%d/%d %s" % (
            os.path.basename(p), part, i["blocks"], i["events"], len(sy), i["valid_bytes"], i["file_bytes"],
            i["error"] or "bersih"))
