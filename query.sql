-- Jalankan dari dalam folder data/ (di container sudah otomatis: workdir /data).
INSTALL sqlite; LOAD sqlite;
ATTACH 'hot.db' AS hot (TYPE sqlite, READ_ONLY);

CREATE OR REPLACE VIEW ticks AS
SELECT ts, symbol, bid_px, ask_px, bid_qty, ask_qty, age_ms
FROM read_parquet('parquet/date=*/**/*.parquet', union_by_name = true)
WHERE ts < (SELECT v FROM hot.meta WHERE k='wm')
UNION ALL
SELECT t.ts, s.name, t.bid_px, t.ask_px, t.bid_qty, t.ask_qty, t.age_ms
FROM hot.ticks t JOIN hot.symbols s ON s.id = t.sym
WHERE t.ts >= (SELECT v FROM hot.meta WHERE k='wm');

-- contoh: harga mid terakhir per symbol
-- SELECT symbol, arg_max((bid_px+ask_px)/2e8, ts) AS mid FROM ticks GROUP BY symbol;
