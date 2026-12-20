#pragma once
#include <cstdint>

// Harga/qty disimpan sebagai int64 skala tetap 1e-8 (bukan double).
//
// Satu baris Event = satu perubahan best bid/ask (atau satu penanda kontrol), tanpa pembulatan detik.
// Dikirim ke model (frame tipe 3) dan disimpan di tabel events. Ukuran tetap 56 byte (dipakai langsung
// di protokol siaran).
//
// flags: byte rendah = jenis, sisanya = nomor koneksi (flags >> 8; hanya berarti untuk baris kontrol).
//   kEvQuote    quote baru (sym = id simbol)
//   kEvConnUp   koneksi WebSocket tersambung dan subscribe terkirim (sym = -1)
//   kEvConnDown koneksi putus; perubahan selama putus tidak tercatat (sym = -1)
//   kEvDropped  antrean event koneksi penuh, bid_px = jumlah event yang terbuang (sym = -1)
//   kEvKeyframe keadaan terakhir sebuah simbol, ditulis berkala (default tiap jam). Isinya sama dengan
//               kEvQuote; model memperlakukannya sebagai quote. ev_us = waktu kejadian quote itu,
//               recv_us = waktu keyframe ditulis. Hanya simbol yang pernah menerima update dari
//               WebSocket pada proses ini yang dibuatkan keyframe.
// Baris kontrol (sym = -1) diekspor ke Parquet dengan symbol '_conn'.
inline constexpr int32_t kEvQuote = 0, kEvConnUp = 1, kEvConnDown = 2, kEvDropped = 3, kEvKeyframe = 4;
inline constexpr int32_t ev_flags(int32_t type, int conn) { return type | (conn << 8); }
inline constexpr int32_t ev_type(int32_t flags) { return flags & 0xFF; }

struct Event {
  int64_t ev_us;    // waktu kejadian di bursa (mikrodetik); 0 = tidak tersedia
  int64_t recv_us;  // waktu tiba di collector (mikrodetik, jam sistem)
  int32_t sym;      // id dari tabel symbols; -1 = baris kontrol
  int32_t flags;    // lihat di atas
  int64_t bid_px, ask_px, bid_qty, ask_qty;
};
static_assert(sizeof(Event) == 56, "layout Event harus 56 byte (dipakai klien)");
