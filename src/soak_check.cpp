// soak_check: ukur kesehatan data event di log biner selama jendela waktu tetap (read-only).
// Tidak menyentuh collector; dijalankan paralel dengan collector yang sedang berjalan.
//
//   --log-dir DIR      direktori log biner (wajib)
//   --warmup-min M     default 3   (M menit pertama tidak diukur)
//   --duration-min N   default 30  (lebar jendela ukur)
//   --min-symbols K    jumlah simbol berbeda minimum yang harus punya quote di jendela (default 1)
// Kode keluar: 0 lulus, 2 gagal, 1 error.
//
// LULUS bila: ada event quote, tidak ada penanda koneksi turun, tidak ada event terbuang, tidak ada menit
// tanpa quote sama sekali, dan jumlah simbol berbeda >= --min-symbols.
//
// Catatan: exporter menghapus berkas log jam yang sudah diekspor. Jendela yang menjangkau jam yang sudah
// dihapus dipotong dan ditandai WARN. Untuk uji bersih, jalankan tanpa exporter.
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <set>
#include <string>
#include <thread>
#include <unordered_set>
#include "event_log.hpp"

static constexpr int64_t US_SEC = 1'000'000LL;
static constexpr int64_t US_MIN = 60 * US_SEC;

static int64_t now_us() {
  return std::chrono::duration_cast<std::chrono::microseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

int main(int argc, char** argv) {
  std::string log_dir;
  int warm = 3, dur = 30;
  int64_t min_symbols = 1;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--log-dir") && i + 1 < argc) log_dir = argv[++i];
    else if (!strcmp(argv[i], "--warmup-min") && i + 1 < argc) warm = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--duration-min") && i + 1 < argc) dur = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--min-symbols") && i + 1 < argc) min_symbols = atoll(argv[++i]);
  }
  if (log_dir.empty()) {
    fprintf(stderr, "fatal: --log-dir wajib\n");
    return 1;
  }

  // Jendela ukur [win_start, win_end) dalam menit penuh (epoch mikrodetik).
  int64_t win_start = now_us() + (int64_t)warm * US_MIN;
  win_start -= win_start % US_MIN;
  const int64_t win_end = win_start + (int64_t)dur * US_MIN;
  fprintf(stderr, "soak_check: warm-up %d menit, ukur %d menit\n", warm, dur);

  // Tunggu sampai jendela selesai + 5 detik (flush terakhir collector).
  while (now_us() < win_end + 5 * US_SEC) std::this_thread::sleep_for(std::chrono::seconds(1));

  int64_t quotes = 0, keyframes = 0, ups = 0, downs = 0, drops = 0;
  std::unordered_set<std::string> syms;
  std::set<int64_t> active_minutes;
  int64_t first_seen_us = INT64_MAX;
  uint64_t bad_files = 0;

  for (const auto& f : evlog::list_files(log_dir)) {
    if (f.hour_us + evlog::kHourUs <= win_start || f.hour_us >= win_end) continue;
    auto info = evlog::read_file(f.path, [&](const evlog::FileInfo& fi, const Event* e, size_t n) {
      // id -> nama hanya untuk menghitung simbol berbeda
      for (size_t i = 0; i < n; ++i) {
        if (e[i].recv_us < win_start || e[i].recv_us >= win_end) continue;
        first_seen_us = std::min(first_seen_us, e[i].recv_us);
        switch (ev_type(e[i].flags)) {
          case kEvQuote:
            ++quotes;
            active_minutes.insert(e[i].recv_us / US_MIN);
            for (const auto& s : fi.symbols)
              if (s.first == e[i].sym) { syms.insert(s.second); break; }
            break;
          case kEvKeyframe: ++keyframes; break;
          case kEvConnUp: ++ups; break;
          case kEvConnDown: ++downs; break;
          case kEvDropped: ++drops; break;
          default: break;
        }
      }
    });
    // Berkas yang sedang ditulis boleh berakhir di tengah blok; hanya header rusak yang dianggap masalah.
    if (!info.header_ok) { ++bad_files; fprintf(stderr, "soak WARN %s: %s\n", f.path.c_str(), info.error.c_str()); }
  }

  if (first_seen_us != INT64_MAX && first_seen_us > win_start + US_MIN)
    fprintf(stderr, "soak WARN: event pertama di jendela baru tiba %lld detik setelah awal jendela (berkas jam lama mungkin sudah diekspor)\n",
            (long long)((first_seen_us - win_start) / US_SEC));

  const int64_t win_min = (win_end - win_start) / US_MIN;
  const int64_t silent_min = win_min - (int64_t)active_minutes.size();
  const int64_t n_sym = (int64_t)syms.size();
  const bool pass = quotes > 0 && downs == 0 && drops == 0 && silent_min == 0 && n_sym >= min_symbols && bad_files == 0;
  printf("soak window_sec=%lld window_min=%lld silent_min=%lld\n", (long long)((win_end - win_start) / US_SEC),
         (long long)win_min, (long long)silent_min);
  printf("soak events quote=%lld keyframe=%lld conn_up=%lld conn_down=%lld dropped=%lld simbol=%lld\n",
         (long long)quotes, (long long)keyframes, (long long)ups, (long long)downs, (long long)drops,
         (long long)n_sym);
  printf("soak result=%s\n", pass ? "PASS" : "FAIL");
  return pass ? 0 : 2;
}
