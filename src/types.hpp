#pragma once
#include <cstdint>

// Harga/qty disimpan sebagai int64 skala tetap 1e-8 (bukan double).
struct Tick {
  int64_t ts;       // epoch nanodetik, dibulatkan ke detik
  int32_t sym;      // id dari tabel symbols
  int64_t bid_px, ask_px, bid_qty, ask_qty;
};
