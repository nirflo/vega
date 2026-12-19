#pragma once
#include <cstdint>

// Nilai age_ms bila waktu kejadian quote tidak diketahui (quote awal dari REST, atau bursa tanpa stempel waktu).
inline constexpr int32_t kAgeUnknown = INT32_MIN;

// Harga/qty disimpan sebagai int64 skala tetap 1e-8 (bukan double).
struct Tick {
  int64_t ts;       // epoch nanodetik, dibulatkan ke detik
  int32_t sym;      // id dari tabel symbols
  // Umur quote terhadap label baris: ts (ms) dikurangi waktu kejadian quote di bursa (ms).
  // Positif = quote terjadi sebelum ts; negatif = quote terjadi setelah ts (snapshot diambil kSampleDelay
  // setelah batas detik). kAgeUnknown = tidak diketahui. Mengisi celah padding, jadi sizeof(Tick) tetap 48.
  int32_t age_ms;
  int64_t bid_px, ask_px, bid_qty, ask_qty;
};

// Umur quote untuk baris berlabel ts_ns. ev_us <= 0 berarti waktu kejadian tidak diketahui.
inline int32_t quote_age_ms(int64_t ts_ns, int64_t ev_us) {
  if (ev_us <= 0) return kAgeUnknown;
  const int64_t d = (ts_ns / 1000 - ev_us) / 1000;
  if (d >= INT32_MAX) return INT32_MAX;
  if (d <= (int64_t)INT32_MIN + 1) return INT32_MIN + 1;  // INT32_MIN dipakai sebagai penanda "tidak diketahui"
  return (int32_t)d;
}
