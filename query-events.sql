-- Query untuk data event (satu baris per perubahan best bid/ask). Jalankan dari dalam folder data/<bursa>/.
-- Harga dan qty berskala 1e-8. Waktu dalam mikrodetik sejak epoch (recv_us = waktu tiba di collector,
-- ev_us = waktu kejadian di bursa; ev_us = 0 bila tidak tersedia). Urutkan lintas bursa dengan recv_us.
--
-- flags & 255: 0 = quote, 1 = koneksi naik, 2 = koneksi turun, 3 = event terbuang, 4 = keyframe.
-- Baris kontrol (1, 2, 3) memakai symbol '_conn'; nomor koneksi ada di flags >> 8.
INSTALL sqlite; LOAD sqlite;
ATTACH 'hot.db' AS hot (TYPE sqlite, READ_ONLY);

-- Jam yang sudah diekspor (Parquet) digabung dengan jam yang masih di hot DB. Watermark wm_ev dalam ns.
CREATE OR REPLACE VIEW events AS
SELECT recv_us, ev_us, symbol, bid_px, ask_px, bid_qty, ask_qty, flags
FROM read_parquet('events/date=*/hour=*/*.parquet', union_by_name = true)
WHERE recv_us < (SELECT v / 1000 FROM hot.meta WHERE k = 'wm_ev')
UNION ALL
SELECT e.recv_us, e.ev_us, COALESCE(s.name, '_conn'), e.bid_px, e.ask_px, e.bid_qty, e.ask_qty, e.flags
FROM hot.events e LEFT JOIN hot.symbols s ON s.id = e.sym
WHERE e.recv_us >= (SELECT v / 1000 FROM hot.meta WHERE k = 'wm_ev');

-- Hanya quote (perubahan dan keyframe). Keyframe sama bentuknya dengan quote.
CREATE OR REPLACE VIEW quotes AS
SELECT recv_us, ev_us, symbol, bid_px, ask_px, bid_qty, ask_qty
FROM events WHERE flags & 255 IN (0, 4);

-- Panel pada grid waktu: quote terakhir yang tiba pada atau sebelum tiap titik grid, per simbol.
-- umur_us = titik grid dikurangi waktu tiba quote itu. Baris NULL = belum ada quote sampai titik itu.
-- Pakai rentang waktu yang sempit; grid dan simbol dikalikan.
--   SELECT * FROM panel(epoch_us(TIMESTAMP '2026-12-20 05:00:00'), epoch_us(TIMESTAMP '2026-12-20 05:05:00'), 1000000);
CREATE OR REPLACE MACRO panel(t0_us, t1_us, step_us) AS TABLE
  SELECT g.t_us, s.symbol, q.bid_px, q.ask_px, q.bid_qty, q.ask_qty, g.t_us - q.recv_us AS umur_us
  FROM (SELECT unnest(range(t0_us, t1_us, step_us)) AS t_us) g
  CROSS JOIN (SELECT DISTINCT symbol FROM quotes) s
  ASOF LEFT JOIN quotes q ON q.symbol = s.symbol AND g.t_us >= q.recv_us;
