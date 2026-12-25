# Vega

Low-latency multi-exchange best bid/ask collector, written in C++20.

Last updated: 2026-12-25

## Contents

1. [Overview](#1-overview)
2. [Architecture](#2-architecture)
3. [Data model](#3-data-model)
4. [Live interface](#4-live-interface)
5. [Storage](#5-storage)
6. [Data quality rules for models](#6-data-quality-rules-for-models)
7. [Build and install](#7-build-and-install)
8. [Operations](#8-operations)
9. [Measured performance](#9-measured-performance)
10. [Known limitations and open items](#10-known-limitations-and-open-items)
11. [Change history](#11-change-history)

## 1. Overview

Vega records every change of the best bid and ask from four spot exchanges and serves it to local models.

| Exchange | Feed (`--feed`) | Protocol | Live port |
|---|---|---|---|
| Binance | `binance` | SBE (API key required) | 9510 |
| Bybit | `bybit` | JSON | 9511 |
| OKX | `okx` | JSON | 9512 |
| Bitget | `bitget` | SBE | 9513 |

`bitget-v2` (JSON) is available but not used, see section 10.

The collector is written in C++20 and runs as native systemd services on an Oracle Cloud VPS in Osaka (Rocky Linux 9, arm64, 2 cores, 11.7 GB RAM).

## 2. Architecture

    Exchange WebSocket
      -> one queue per connection
      -> pump thread
           |-> RAM cache and TCP broadcast (127.0.0.1)    real-time models
           |-> log thread -> binary log, one file per hour
                               -> hourly exporter -> Parquet

| Layer | Contents | Retention | Use |
|---|---|---|---|
| RAM cache | Recent events and last quote per symbol | 300 s by default | Model start and live data |
| Binary log | Hours not yet exported | Until exported | Durability |
| Parquet | Exported hours | 7 days | Research and backtests |

The RAM cache is a copy of recent data. It is not an additional record.

## 3. Data model

One row is one change of the best bid or ask, or one control marker.

| Column | Type | Description |
|---|---|---|
| `recv_us` | int64 | Arrival time at the collector, microseconds since epoch |
| `ev_us` | int64 | Exchange event time in microseconds, 0 if not available |
| `symbol` | text | Market symbol, `_conn` for control rows |
| `bid_px`, `ask_px` | int64 | Price, scaled by 1e-8 |
| `bid_qty`, `ask_qty` | int64 | Quantity, scaled by 1e-8 |
| `flags` | int32 | Low byte: row type. Remaining bits: connection number |

| `flags & 255` | Meaning |
|---|---|
| 0 | Quote |
| 1 | Connection up |
| 2 | Connection down, changes during the outage are not recorded |
| 3 | Events dropped, `bid_px` holds the count |
| 4 | Keyframe, a repeat of the last known quote |

Hourly keyframes cover only symbols that have received an update since the collector started.

## 4. Live interface

Connect to `127.0.0.1:<port>`. Every frame is `u32 type`, `u32 length`, payload, little-endian.

| Type | Payload |
|---|---|
| 1 | Symbol table as JSON: `{"names": [...], "ids": [...]}`, sent once on connect |
| 3 | Events, 56 bytes each: `ev_us, recv_us, sym (i32), flags (i32), bid_px, ask_px, bid_qty, ask_qty` |
| 4 | End of history, empty |

To receive history, send the 4 bytes `HIST` within 200 ms of connecting. The collector then sends:

1. The last quote of each symbol that left the cache window, marked as keyframe.
2. The cached events.
3. A type 4 frame.
4. Live events, with no gap.

Without `HIST`, a client receives live events only.

Client rules:

- A client that cannot keep up is disconnected. Reconnect and send `HIST` again.
- The cache is empty after a collector restart.
- A symbol appears only after its first update since the restart.

## 5. Storage

| Item | Location |
|---|---|
| Binary log | `~/vega/data/<exchange>/log/ev-YYYYMMDDHH-NNN.evl` |
| Parquet | `~/vega/data/<exchange>/events/date=YYYY-MM-DD/hour=HH/part-N.parquet` |
| Binaries | `/opt/vega/bin` |
| Configuration | `/etc/vega/<exchange>.env` |

All partition names and file names use UTC.

The log is flushed in batches about every 50 ms and synced to disk once per second. A log file is deleted only after its Parquet output is written and the row count matches.

## 6. Data quality rules for models

- Discard rows with `bid_px <= 0`, `ask_px <= 0`, or `ask_px < bid_px`.
- Use `recv_us` for live decisions and for backtests that imitate live trading.
- Treat a quote as stale if the symbol has had no update within the limit the model allows.
- Use keyframes and quotes (`flags & 255` in 0, 4) to rebuild state.

## 7. Build and install

Requirements: CMake 3.20 or later, a C++20 compiler, OpenSSL, Boost (Asio, Beast, JSON). The exporter also needs DuckDB (`libduckdb.so` and `duckdb.hpp`) in `third_party/duckdb` or a system path, and is skipped if DuckDB is not found.

    cmake -S . -B build
    cmake --build build -j2

First installation on a Rocky 9 server:

    sudo bash tools/install-native.sh

The script installs the binaries and systemd units and keeps existing `/etc/vega/*.env` files. It rewrites the unit files, so local changes belong in drop-in files.

| Program | Purpose |
|---|---|
| `collector` | Receives, broadcasts and logs quotes |
| `exporter` | Converts closed log hours to Parquet and applies retention |
| `evlog` | Inspects binary log files |
| `live_reader` | Measures the TCP broadcast |
| `lat_probe` | Measures how fast events appear in the log |
| `tools/tail.py` | Reads the binary log from Python |

## 8. Operations

Services: `vega-collector@<exchange>`, `vega-export@<exchange>` and its timer.

Deploy (develop in WSL, push to branch `native`, then on the server):

    cd ~/vega && git pull --ff-only
    cmake -S . -B build && cmake --build build -j2 --target collector
    sudo install -m 0755 build/collector /opt/vega/bin/collector
    sudo systemctl restart vega-collector@<exchange>

A restart interrupts that exchange for a few seconds.

Health checks:

    systemctl is-active vega-collector@{binance,bybit,okx,bitget}
    systemctl list-timers 'vega-export@*'
    journalctl -u vega-collector@<exchange> --since "-5min" --no-pager

Status line fields: `lag_med`, `lag_p99` (exchange time to collector), `parse_med`, `parse_p99` (parse time per message), `reconnect` (count since start). Bitget also reports `bursa` (time inside Bitget) and `jaringan` (network to the collector).

Switch Bitget back to SBE:

    sudo sed -i '/^VEGA_ARGS=/ s/--feed [a-z0-9-]*/--feed bitget/' /etc/vega/bitget.env
    sudo systemctl restart vega-collector@bitget

The cache length is set with `--cache-sec` in `VEGA_ARGS`. The cache holds at least 65,536 events and at most 2,000,000 per exchange.

### Security

- `/etc/vega/*.env` contains the Binance API key. Do not print, copy, or commit these files.
- Never commit `.env` or private key files. Stage files by name, not with `git add -A`.
- The server copy of the repository stays clean and read-only.

## 9. Measured performance

Measured on the production server. Values change with market activity.

Model start, Bitget, 240 s of history (388,362 rows), 2026-12-25:

| Source | Median time |
|---|---|
| RAM cache | 255 ms |
| Binary log, reading only the window | 492 ms |
| Binary log, full scan | 1,729 ms |

New event visibility, Bitget, 20 s sample:

| Path | Median | p99 |
|---|---|---|
| TCP broadcast | 0.31 ms | 0.68 ms |
| Binary log | 25.70 ms | 50.53 ms |

Data density, average of exported hours:

| Exchange | Rows per second | Parquet bytes per row |
|---|---|---|
| Binance | 1,741 | 10.3 |
| Bybit | 633 | 11.1 |
| OKX | 1,475 | 10.6 |
| Bitget | 1,444 | 9.1 |

The binary log uses about 56 bytes per row. Parquet grows by roughly 4.4 GB per day for all four exchanges.

Each collector uses 6 to 8 percent of one CPU core.

## 10. Known limitations and open items

- Bitget SBE has a long latency tail (p99 about 400 to 500 ms, measured 2026-12-23) that originates inside Bitget.
- `bitget-v2` lowered that tail to about 50 ms but delivered only about 550 symbols per hour, so it is not used. The cause is unknown.
- The server exporter has been observed with a 1.5 GB memory limit while DuckDB is allowed 2 GB. Check with `systemctl show vega-export@<exchange> -p MemoryMax`.
- The RAM cache on OKX has not been confirmed yet.
- The Bitget exporter runs at minute 40 on the current server, which differs from the installer default of minute 5.
- `pairs_scan.py` has not been adapted to event data.
- There is no copy of the data outside the VPS.

## 11. Change history

| Date | Change |
|---|---|
| 2026-12-22 | Binary event log replaces SQLite and per-second snapshots |
| 2026-12-23 | Parse timing and Bitget latency split added, `lat_probe` corrected |
| 2026-12-24 | `bitget-v2` tried, then reverted to SBE because of missing symbols |
| 2026-12-24 | RAM cache and `HIST` replay added |
