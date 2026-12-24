// collector: Feed -> antrean event per koneksi -> pompa event -> (a) siaran TCP ke model, (b) thread log
//                                                  thread log -> log biner per jam (event_log.hpp)
// Setiap perubahan best bid/ask dicatat satu per satu dengan waktu kejadian di bursa dan waktu tiba.
// Penanda koneksi (naik/turun) dan event yang terbuang karena antrean penuh ikut tercatat, jadi lubang
// data selalu dapat dikenali dari datanya sendiri.
// Siaran ke model tidak pernah menunggu disk: hambatan disk hanya menambah antrean di thread log.
//
// Thread log hanya menambah ke ujung file jam berjalan. Exporter membaca file jam yang sudah tertutup,
// jadi keduanya tidak pernah berebut berkas yang sama. Kegagalan menulis (disk penuh, I/O error) menghentikan
// proses; systemd menyalakannya lagi dan bagian file baru dibuat.
//
//   --feed sim|binance|bybit|okx|bitget|bitget-v2   (default sim)
//   --symbols N          sim: jumlah simbol (default 2500); bursa: ambil N simbol merata (default: semua aktif)
//   --conns N            jumlah koneksi WebSocket minimum (default 3); ditambah bila simbol melebihi batas per koneksi
//   --rest-host H        binance: data-api.binance.vision; bursa lain: host REST bawaan bursa
//   --sbe-host H         binance: stream-sbe.binance.com; bursa lain: host WebSocket bawaan bursa
//   --log-dir DIR        direktori log event biner (wajib); berkas ev-YYYYMMDDHH-NNN.evl dan symbols.tsv
//   --event-port P       siaran event ke model (127.0.0.1:P, frame tipe 3); 0 = mati (default)
//   --cache-sec N        lama event disimpan di RAM untuk klien yang meminta riwayat (default 300)
//   --keyframe-sec N     interval keyframe: keadaan terakhir tiap simbol ditulis ulang tiap N detik, selaras
//                        dengan kelipatan N sejak epoch (default 3600 = tiap awal jam); 0 = mati
//   --okx-channel C      okx: bbo-tbt (default, 10 ms, otomatis turun ke tickers bila ditolak) atau tickers (100 ms)
//   env BINANCE_API_KEY  wajib untuk --feed binance (bybit, okx, bitget memakai data publik tanpa kunci)
//
// Flag lama --live-port, --events, --sample-delay-ms (versi snapshot per detik) dan --db (hot DB SQLite)
// diabaikan dengan peringatan.
//
// Satu proses collector = satu bursa. Untuk beberapa bursa jalankan beberapa proses, masing-masing
// dengan --log-dir dan --event-port sendiri.
#include <boost/json/src.hpp>  // Boost.JSON header-only: cukup di SATU translation unit

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <filesystem>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include "binance_feed.hpp"
#include "event_log.hpp"
#include "exch_feed.hpp"
#include "feed.hpp"
#include "live_server.hpp"

// Pompa event: siaran live dikirim tiap putaran kuras (tanpa menunggu); batch ke thread log tiap kEvFlushMs
// atau kEvBatch baris.
static constexpr int kEvFlushMs = 50;
static constexpr size_t kEvBatch = 2048;
static constexpr int kEvIdleUs = 500;
// Peringatan bila thread log tertinggal sebanyak ini (kelipatannya) potongan.
static constexpr size_t kBacklogWarn = 20;
// Ringkasan event di log tiap kEvLogSec detik (tiap batch tidak dicatat satu per satu).
static constexpr int kEvLogSec = 30;
// Tulis lebih lama dari ini dicatat sebagai peringatan (biasanya disk sedang macet).
static constexpr double kSlowWriteMs = 500.0;

static std::atomic<bool> g_stop{false};
static void on_sig(int) { g_stop = true; }

static int64_t wall_us_now() { return vega::wall_us(); }

int main(int argc, char** argv) {
  std::string log_dir;
  std::string feed_kind = "sim";
  int n_sym = -1;  // -1 = default per jenis feed
  int event_port = 0;
  int cache_sec = 300;
  int keyframe_sec = kDefaultKeyframeSec;
  vega::BinanceConfig bcfg;
  vega::ExchOpts xopts;  // host yang diatur eksplisit untuk bursa selain Binance
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--log-dir") && i + 1 < argc) log_dir = argv[++i];
    else if (!strcmp(argv[i], "--symbols") && i + 1 < argc) n_sym = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--feed") && i + 1 < argc) feed_kind = argv[++i];
    else if (!strcmp(argv[i], "--conns") && i + 1 < argc) bcfg.connections = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--rest-host") && i + 1 < argc) { bcfg.rest_host = argv[++i]; xopts.rest_host = bcfg.rest_host; }
    else if (!strcmp(argv[i], "--sbe-host") && i + 1 < argc) { bcfg.sbe_host = argv[++i]; xopts.ws_host = bcfg.sbe_host; }
    else if (!strcmp(argv[i], "--event-port") && i + 1 < argc) event_port = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--cache-sec") && i + 1 < argc) cache_sec = std::max(0, atoi(argv[++i]));
    else if (!strcmp(argv[i], "--keyframe-sec") && i + 1 < argc) keyframe_sec = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--okx-channel") && i + 1 < argc) xopts.okx_channel = argv[++i];
    else if (!strcmp(argv[i], "--events")) { /* sekarang selalu aktif */ }
    else if ((!strcmp(argv[i], "--live-port") || !strcmp(argv[i], "--sample-delay-ms") || !strcmp(argv[i], "--db")) && i + 1 < argc) {
      fprintf(stderr, "WARN flag %s sudah tidak dipakai dan diabaikan\n", argv[i]);
      ++i;
    }
  }
  if (xopts.okx_channel != "bbo-tbt" && xopts.okx_channel != "tickers") {
    fprintf(stderr, "fatal: --okx-channel harus bbo-tbt atau tickers\n");
    return 1;
  }
  if (log_dir.empty()) {
    fprintf(stderr, "fatal: --log-dir wajib\n");
    return 1;
  }
  if (keyframe_sec < 0) {
    fprintf(stderr, "fatal: --keyframe-sec tidak boleh negatif\n");
    return 1;
  }
  bcfg.keyframe_sec = keyframe_sec;
  std::signal(SIGINT, on_sig);
  std::signal(SIGTERM, on_sig);

  int exit_code = 0;
  try {
    std::filesystem::create_directories(log_dir);
    evlog::SymbolRegistry registry((std::filesystem::path(log_dir) / "symbols.tsv").string());
    evlog::Symbols log_symbols;  // id -> nama untuk tabel simbol di tiap berkas log
    auto remember = [&](const std::vector<std::string>& names, const std::vector<int32_t>& ids) {
      log_symbols.clear();
      for (size_t i = 0; i < names.size(); ++i) log_symbols.emplace_back(ids[i], names[i]);
    };
    std::unique_ptr<Feed> feed;
    std::string symbols_json;

    if (feed_kind == "sim") {
      int n = n_sym > 0 ? n_sym : 2500;
      std::vector<std::string> names;
      std::vector<int32_t> sim_ids;
      for (int i = 0; i < n; ++i) {
        char b[32];
        snprintf(b, sizeof b, "SYM%04dUSDT", i);
        names.emplace_back(b);
        sim_ids.push_back(i);
      }
      remember(names, sim_ids);
      symbols_json = make_symbols_json(names, sim_ids);
      feed = std::make_unique<SimFeed>(n, keyframe_sec);
    } else if (feed_kind == "binance") {
      const char* key = getenv("BINANCE_API_KEY");
      if (!key || !*key) {
        fprintf(stderr, "fatal: env BINANCE_API_KEY belum di-set\n");
        return 1;
      }
      bcfg.api_key = key;  // tidak pernah dicetak
      auto names = vega::fetch_universe(bcfg.rest_host);
      if (names.empty()) throw std::runtime_error("universe kosong");
      if (n_sym > 0 && (size_t)n_sym < names.size()) names = vega::pick_evenly(names, (size_t)n_sym);
      auto ids = registry.resolve(names);
      remember(names, ids);
      fprintf(stderr, "universe: %zu symbols\n", names.size());
      symbols_json = make_symbols_json(names, ids);
      feed = std::make_unique<vega::BinanceSbeFeed>(bcfg, names, ids);
    } else if (auto adapter = vega::make_adapter(feed_kind, xopts)) {
      // Bursa selain Binance: simbol spot yang sedang aktif diperdagangkan (buku kosong dibuang).
      auto insts = adapter->universe();
      if (insts.empty()) throw std::runtime_error("universe kosong");
      if (n_sym > 0 && (size_t)n_sym < insts.size()) insts = vega::pick_evenly_inst(insts, (size_t)n_sym);
      std::vector<std::string> names;
      names.reserve(insts.size());
      for (const auto& x : insts) names.push_back(x.name);
      auto ids = registry.resolve(names);
      remember(names, ids);
      fprintf(stderr, "universe: %zu symbols (%s)\n", names.size(), adapter->tag());
      symbols_json = make_symbols_json(names, ids);
      feed = std::make_unique<vega::ExchFeed>(adapter, insts, ids, bcfg.connections, keyframe_sec);
    } else {
      fprintf(stderr, "fatal: --feed harus sim, binance, bybit, okx, bitget, atau bitget-v2\n");
      return 1;
    }
    if (keyframe_sec > 0) fprintf(stderr, "keyframe: tiap %d detik\n", keyframe_sec);
    else fprintf(stderr, "keyframe: mati\n");

    // Siaran ke model. Gagal bind tidak menghentikan collector.
    std::unique_ptr<LiveServer> live;
    if (event_port > 0) {
      try {
        live = std::make_unique<LiveServer>(event_port, symbols_json, cache_sec);
      } catch (const std::exception& e) {
        fprintf(stderr, "[live] siaran event dimatikan: %s\n", e.what());
      }
    }

    // Thread log: menerima potongan event, lalu menulisnya ke log biner.
    // Dari titik ini hanya thread ini yang menyentuh `writer`.
    evlog::Writer writer(log_dir, std::move(log_symbols));
    std::mutex job_mu;
    std::condition_variable job_cv;
    std::deque<std::vector<Event>> jobs;
    bool pump_done = false;
    std::atomic<bool> log_failed{false};

    std::thread log_th([&] {
      try {
        uint64_t ev_rows = 0, ev_batches = 0;
        double ev_max_ms = 0;
        auto ev_log_at = std::chrono::steady_clock::now();
        for (;;) {
          std::vector<Event> evs;
          {
            std::unique_lock<std::mutex> lk(job_mu);
            job_cv.wait(lk, [&] { return !jobs.empty() || pump_done; });
            if (jobs.empty()) break;  // pompa selesai dan antrean habis
            evs = std::move(jobs.front());
            jobs.pop_front();
          }
          auto e0 = std::chrono::steady_clock::now();
          writer.append(evs.data(), evs.size());
          auto ems = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - e0).count();
          ev_rows += evs.size();
          ++ev_batches;
          if (ems > ev_max_ms) ev_max_ms = ems;
          if (ems > kSlowWriteMs) fprintf(stderr, "WARN tulis log lambat: %zu baris %.0f ms\n", evs.size(), ems);
          auto en = std::chrono::steady_clock::now();
          if (en - ev_log_at >= std::chrono::seconds(kEvLogSec)) {
            double secs = std::chrono::duration<double>(en - ev_log_at).count();
            fprintf(stderr, "events: %llu baris, %.0f baris/s, %llu batch, tulis maks %.1f ms\n",
                    (unsigned long long)ev_rows, (double)ev_rows / secs, (unsigned long long)ev_batches,
                    ev_max_ms);
            ev_rows = 0; ev_batches = 0; ev_max_ms = 0; ev_log_at = en;
          }
        }
      } catch (const std::exception& e) {
        fprintf(stderr, "fatal (log): %s\n", e.what());
        log_failed = true;
        g_stop = true;
      }
    });

    std::thread feed_th([&] {
      try {
        feed->run(g_stop);
      } catch (const std::exception& e) {
        fprintf(stderr, "fatal (feed): %s\n", e.what());
        g_stop = true;
      }
    });

    // Pompa event: menguras antrean event tiap koneksi (producer tunggal per antrean), menyiarkan ke model
    // di akhir tiap putaran, lalu menyerahkan ke thread log per batch. Berhenti setelah feed selesai dan
    // semua antrean terkuras.
    std::atomic<bool> feed_done{false};
    std::thread ev_th([&] {
      const std::vector<EventSource> src = feed->event_sources();
      std::vector<uint64_t> last_drop(src.size(), 0);
      std::vector<Event> eb;
      eb.reserve(kEvBatch + 64);
      std::vector<Event> lv;  // jalur live: dikirim di akhir tiap putaran kuras
      lv.reserve(1024);
      auto last_flush = std::chrono::steady_clock::now();
      auto flush = [&] {
        if (eb.empty()) return;
        size_t depth;
        {
          std::lock_guard<std::mutex> lk(job_mu);
          jobs.push_back(std::move(eb));
          depth = jobs.size();
        }
        job_cv.notify_one();
        if (depth >= kBacklogWarn && depth % kBacklogWarn == 0)
          fprintf(stderr, "WARN log backlog %zu potongan menunggu penulisan\n", depth);
        eb = std::vector<Event>();
        eb.reserve(kEvBatch + 64);
        last_flush = std::chrono::steady_clock::now();
      };
      for (;;) {
        const bool done = feed_done.load();  // dibaca SEBELUM menguras: kuras terakhir mencakup semuanya
        bool got = false;
        for (size_t i = 0; i < src.size(); ++i) {
          if (!src[i].q) continue;
          Event e;
          while (src[i].q->pop(e)) {
            eb.push_back(e);
            if (live) lv.push_back(e);
            got = true;
            if (eb.size() >= kEvBatch) flush();
          }
          const uint64_t d = src[i].dropped->load(std::memory_order_relaxed);
          if (d > last_drop[i]) {
            fprintf(stderr, "WARN antrean event koneksi %zu penuh: %llu event terbuang\n", i,
                    (unsigned long long)(d - last_drop[i]));
            const Event de{0, wall_us_now(), -1, ev_flags(kEvDropped, (int)i), (int64_t)(d - last_drop[i]), 0, 0, 0};
            eb.push_back(de);
            if (live) lv.push_back(de);
            last_drop[i] = d;
          }
        }
        if (live && !lv.empty()) {
          live->publish_events(lv.data(), lv.size());
          lv.clear();
        }
        if (!eb.empty() &&
            (done || std::chrono::steady_clock::now() - last_flush >= std::chrono::milliseconds(kEvFlushMs)))
          flush();
        if (done) break;
        if (!got) std::this_thread::sleep_for(std::chrono::microseconds(kEvIdleUs));
      }
    });

    while (!g_stop.load()) std::this_thread::sleep_for(std::chrono::milliseconds(200));

    feed_th.join();
    feed_done = true;
    ev_th.join();  // kuras sisa event sebelum thread log diberi tanda selesai
    {
      std::lock_guard<std::mutex> lk(job_mu);
      pump_done = true;
    }
    job_cv.notify_one();
    log_th.join();  // tulis sisa antrean sebelum keluar
    writer.close();
    if (writer.clamped() > 0)
      fprintf(stderr, "WARN %llu event terlambat ditulis ke jam berikutnya\n", (unsigned long long)writer.clamped());
    if (log_failed.load()) exit_code = 1;
  } catch (const std::exception& e) {
    fprintf(stderr, "fatal: %s\n", e.what());
    return 1;
  }
  return exit_code;
}
