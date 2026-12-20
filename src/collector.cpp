// collector: Feed -> SPSC queue -> thread publisher -> (a) siaran TCP ke model, (b) antrean ke thread DB
//                                                      thread DB -> SQLite hot (WAL)
// Mendeteksi detik yang terlewat (termasuk downtime saat restart) dan mencatatnya ke tabel gaps.
// Siaran ke model tidak pernah menunggu SQLite: hambatan disk hanya menambah antrean di thread DB.
//
// Penulisan ke SQLite yang gagal karena database sedang terkunci (misalnya exporter sedang menghapus
// data) dicoba ulang dengan jeda bertambah; bucket tetap aman di antrean memori selama percobaan.
// Proses hanya berhenti bila kegagalan bukan karena kunci, atau percobaan ulang habis.
//
//   --feed sim|binance|bybit|okx|bitget   (default sim)
//   --symbols N          sim: jumlah simbol (default 2500); bursa: ambil N simbol merata (default: semua aktif)
//   --conns N            jumlah koneksi WebSocket minimum (default 3); ditambah bila simbol melebihi batas per koneksi
//   --rest-host H        binance: data-api.binance.vision; bursa lain: host REST bawaan bursa
//   --sbe-host H         binance: stream-sbe.binance.com; bursa lain: host WebSocket bawaan bursa
//   --live-port P        siaran TCP lokal ke model (127.0.0.1:P); 0 = mati (default)
//   --sample-delay-ms N  jeda snapshot setelah batas detik, 0..500 (default per bursa: binance 15, bybit 20,
//                        okx 20 (bbo-tbt) atau 30 (tickers), bitget 30; sim 30)
//   --okx-channel C      okx: bbo-tbt (default, 10 ms, otomatis turun ke tickers bila ditolak) atau tickers (100 ms)
//   --events             mode event: catat TIAP perubahan best bid/ask (waktu kejadian + waktu tiba) ke tabel
//                        events, di samping snapshot per detik. Feed sim memancarkan satu event per simbol per detik (untuk uji).
//   --event-port P       siaran event ke model (127.0.0.1:P, frame tipe 3); 0 = mati (default). Butuh --events.
//   env BINANCE_API_KEY  wajib untuk --feed binance (bybit, okx, bitget memakai data publik tanpa kunci)
//
// Satu proses collector = satu bursa. Untuk beberapa bursa jalankan beberapa proses, masing-masing
// dengan --db dan --live-port sendiri.
#include <boost/json/src.hpp>  // Boost.JSON header-only: cukup di SATU translation unit

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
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
#include "exch_feed.hpp"
#include "feed.hpp"
#include "hot_store.hpp"
#include "live_server.hpp"

static constexpr int64_t NS_SEC = 1'000'000'000LL;
// Cadangan: flush bila antrean diam selama ini setelah bucket tiba tetapi barisnya belum lengkap
// (misalnya satu koneksi sedang mati).
static constexpr int kSettleMs = 10;
// Tidur saat antrean kosong.
static constexpr int kIdleUs = 200;
// Peringatan bila thread DB tertinggal sebanyak ini (kelipatannya) bucket.
static constexpr size_t kBacklogWarn = 10;
// Pompa event: siaran live dikirim tiap putaran kuras (tanpa menunggu); batch ke thread DB tiap kEvFlushMs atau kEvBatch baris.
static constexpr int kEvFlushMs = 50;
static constexpr size_t kEvBatch = 2048;
static constexpr int kEvIdleUs = 500;
// Ringkasan event di log tiap kEvLogSec detik (tiap batch tidak dicatat satu per satu).
static constexpr int kEvLogSec = 30;
// Percobaan ulang saat database terkunci: jeda 1, 2, 3, ... detik. Total maksimum sekitar 28 detik
// di luar busy_timeout SQLite pada tiap percobaan.
static constexpr int kDbAttempts = 8;

static std::atomic<bool> g_stop{false};
static void on_sig(int) { g_stop = true; }

// Jalankan fn; ulangi bila gagal karena database terkunci/sibuk. Kegagalan lain dilempar ulang.
template <class F>
static void retry_db(const char* what, F&& fn) {
  for (int attempt = 1;; ++attempt) {
    try {
      fn();
      return;
    } catch (const std::exception& e) {
      const std::string m = e.what();
      const bool transient =
          m.find("locked") != std::string::npos || m.find("busy") != std::string::npos;
      if (!transient || attempt >= kDbAttempts) throw;
      fprintf(stderr, "db %s: percobaan %d/%d gagal: %s\n", what, attempt, kDbAttempts, e.what());
      std::this_thread::sleep_for(std::chrono::seconds(attempt));
    }
  }
}

static int64_t wall_us_now() { return vega::wall_us(); }

// Satu pekerjaan untuk thread DB: bucket detik (ticks) atau potongan event.
struct Job {
  std::vector<Tick> ticks;
  std::vector<Event> events;
};

int main(int argc, char** argv) {
  std::string db_path = "hot.db";
  std::string feed_kind = "sim";
  int n_sym = -1;  // -1 = default per jenis feed
  int live_port = 0;
  int event_port = 0;
  bool events = false;
  int delay_ms = -1;  // -1 = bawaan per bursa
  vega::BinanceConfig bcfg;
  vega::ExchOpts xopts;  // host yang diatur eksplisit untuk bursa selain Binance
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--db") && i + 1 < argc) db_path = argv[++i];
    else if (!strcmp(argv[i], "--symbols") && i + 1 < argc) n_sym = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--feed") && i + 1 < argc) feed_kind = argv[++i];
    else if (!strcmp(argv[i], "--conns") && i + 1 < argc) bcfg.connections = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--rest-host") && i + 1 < argc) { bcfg.rest_host = argv[++i]; xopts.rest_host = bcfg.rest_host; }
    else if (!strcmp(argv[i], "--sbe-host") && i + 1 < argc) { bcfg.sbe_host = argv[++i]; xopts.ws_host = bcfg.sbe_host; }
    else if (!strcmp(argv[i], "--live-port") && i + 1 < argc) live_port = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--events")) events = true;
    else if (!strcmp(argv[i], "--event-port") && i + 1 < argc) event_port = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--sample-delay-ms") && i + 1 < argc) delay_ms = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--okx-channel") && i + 1 < argc) xopts.okx_channel = argv[++i];
  }
  if (xopts.okx_channel != "bbo-tbt" && xopts.okx_channel != "tickers") {
    fprintf(stderr, "fatal: --okx-channel harus bbo-tbt atau tickers\n");
    return 1;
  }
  if (delay_ms > vega::kMaxSampleDelayMs) {
    fprintf(stderr, "fatal: --sample-delay-ms harus 0..%d\n", vega::kMaxSampleDelayMs);
    return 1;
  }
  if (delay_ms < 0) delay_ms = vega::default_sample_delay_ms(feed_kind, xopts.okx_channel);
  if (event_port > 0 && !events) {
    fprintf(stderr, "fatal: --event-port butuh --events\n");
    return 1;
  }
  std::signal(SIGINT, on_sig);
  std::signal(SIGTERM, on_sig);

  int exit_code = 0;
  try {
    HotStore store(db_path);
    std::unique_ptr<Feed> feed;
    size_t n_feed = 0;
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
      store.register_symbols(names);
      symbols_json = make_symbols_json(names, sim_ids);
      feed = std::make_unique<SimFeed>(n);
      n_feed = (size_t)n;
    } else if (feed_kind == "binance") {
      const char* key = getenv("BINANCE_API_KEY");
      if (!key || !*key) {
        fprintf(stderr, "fatal: env BINANCE_API_KEY belum di-set\n");
        return 1;
      }
      bcfg.api_key = key;  // tidak pernah dicetak
      bcfg.sample_delay_ms = delay_ms;
      auto names = vega::fetch_universe(bcfg.rest_host);
      if (names.empty()) throw std::runtime_error("universe kosong");
      if (n_sym > 0 && (size_t)n_sym < names.size()) names = vega::pick_evenly(names, (size_t)n_sym);
      auto ids = store.resolve_symbols(names);
      fprintf(stderr, "universe: %zu symbols\n", names.size());
      n_feed = names.size();
      symbols_json = make_symbols_json(names, ids);
      feed = std::make_unique<vega::BinanceSbeFeed>(bcfg, names, ids);
    } else if (auto adapter = vega::make_adapter(feed_kind, xopts)) {
      // Bursa selain Binance: simbol spot yang sedang aktif diperdagangkan, lengkap dengan quote awal.
      auto insts = adapter->universe();
      if (insts.empty()) throw std::runtime_error("universe kosong");
      if (n_sym > 0 && (size_t)n_sym < insts.size()) insts = vega::pick_evenly_inst(insts, (size_t)n_sym);
      std::vector<std::string> names;
      names.reserve(insts.size());
      for (const auto& x : insts) names.push_back(x.name);
      auto ids = store.resolve_symbols(names);
      fprintf(stderr, "universe: %zu symbols (%s)\n", names.size(), adapter->tag());
      n_feed = names.size();
      symbols_json = make_symbols_json(names, ids);
      feed = std::make_unique<vega::ExchFeed>(adapter, insts, ids, bcfg.connections, delay_ms);
    } else {
      fprintf(stderr, "fatal: --feed harus sim, binance, bybit, okx, atau bitget\n");
      return 1;
    }

    if (events) feed->enable_events();  // sebelum feed->run(): antrean event dibuat sebelum koneksi mulai

    // Siaran ke model. Gagal bind tidak menghentikan collector.
    std::unique_ptr<LiveServer> live;
    if (live_port > 0) {
      try {
        live = std::make_unique<LiveServer>(live_port, symbols_json);
      } catch (const std::exception& e) {
        fprintf(stderr, "[live] dimatikan: %s\n", e.what());
      }
    }

    std::unique_ptr<LiveServer> evlive;  // siaran event (port terpisah, tidak mengganggu siaran 1 detik)
    if (event_port > 0) {
      try {
        evlive = std::make_unique<LiveServer>(event_port, symbols_json);
      } catch (const std::exception& e) {
        fprintf(stderr, "[live] siaran event dimatikan: %s\n", e.what());
      }
    }

    // Thread DB: menerima bucket dan potongan event, lalu menulisnya ke SQLite.
    // Dari titik ini hanya thread ini yang menyentuh `store`.
    std::mutex job_mu;
    std::condition_variable job_cv;
    std::deque<Job> jobs;
    bool publisher_done = false;
    std::atomic<bool> db_failed{false};

    std::thread db_th([&] {
      try {
        // Mulai dari ts terakhir yang pernah ditulis, jadi downtime saat restart juga tercatat sebagai gap.
        // Bila exporter sudah mengosongkan tabel ticks, ts terakhir diambil dari watermark
        // (watermark = awal jam berikutnya, sehingga detik terakhir yang diekspor adalah wm - 1 detik).
        int64_t last_ts = 0;
        retry_db("init", [&] {
          last_ts = store.max_ts();
          const int64_t wm = store.watermark();
          if (wm > NS_SEC && wm - NS_SEC > last_ts) last_ts = wm - NS_SEC;
        });
        uint64_t total = 0;
        int64_t ev_seq = 0;  // pembeda baris event pada mikrodetik yang sama (per proses)
        uint64_t ev_rows = 0, ev_batches = 0;
        double ev_max_ms = 0;
        auto ev_log_at = std::chrono::steady_clock::now();
        for (;;) {
          std::vector<Tick> rows;
          std::vector<Event> evs;
          {
            std::unique_lock<std::mutex> lk(job_mu);
            job_cv.wait(lk, [&] { return !jobs.empty() || publisher_done; });
            if (jobs.empty()) break;  // publisher selesai dan antrean habis
            rows = std::move(jobs.front().ticks);
            evs = std::move(jobs.front().events);
            jobs.pop_front();
          }

          if (!evs.empty()) {
            auto e0 = std::chrono::steady_clock::now();
            retry_db("events", [&] { store.insert_events(evs.data(), evs.size(), ev_seq); });
            auto ems = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - e0).count();
            ev_rows += evs.size();
            ++ev_batches;
            if (ems > ev_max_ms) ev_max_ms = ems;
            if (ems > 500.0) fprintf(stderr, "WARN insert events lambat: %zu baris %.0f ms\n", evs.size(), ems);
            auto en = std::chrono::steady_clock::now();
            if (en - ev_log_at >= std::chrono::seconds(kEvLogSec)) {
              double secs = std::chrono::duration<double>(en - ev_log_at).count();
              fprintf(stderr, "events: %llu baris, %.0f baris/s, %llu batch, insert maks %.1f ms\n",
                      (unsigned long long)ev_rows, (double)ev_rows / secs, (unsigned long long)ev_batches,
                      ev_max_ms);
              ev_rows = 0; ev_batches = 0; ev_max_ms = 0; ev_log_at = en;
            }
          }
          if (rows.empty()) continue;

          // Deteksi detik yang terlewat. Feed mengisi baris urut naik menurut ts.
          std::vector<std::pair<int64_t, int64_t>> gaps;  // [from,to] inklusif
          for (const auto& x : rows) {
            if (x.ts > last_ts) {
              if (last_ts && x.ts - last_ts > NS_SEC)
                gaps.emplace_back(last_ts + NS_SEC, x.ts - NS_SEC);
              last_ts = x.ts;
            }
          }

          auto t0 = std::chrono::steady_clock::now();
          retry_db("insert", [&] { store.insert_batch(rows.data(), rows.size()); });
          auto ms = std::chrono::duration<double, std::milli>(
                        std::chrono::steady_clock::now() - t0).count();

          // Gap dicatat setelah data berhasil ditulis.
          for (const auto& g : gaps) {
            retry_db("gap", [&] { store.insert_gap(-1, g.first, g.second); });
            fprintf(stderr, "GAP %lld..%lld (%lld detik)\n",
                    (long long)(g.first / NS_SEC), (long long)(g.second / NS_SEC),
                    (long long)((g.second - g.first) / NS_SEC + 1));
          }

          total += rows.size();
          fprintf(stderr, "flush %zu rows in %.1f ms (total %llu)\n",
                  rows.size(), ms, (unsigned long long)total);
        }
      } catch (const std::exception& e) {
        fprintf(stderr, "fatal (db): %s\n", e.what());
        db_failed = true;
        g_stop = true;
      }
    });

    TickQueue q;
    std::thread feed_th([&] {
      try {
        feed->run(q, g_stop);
      } catch (const std::exception& e) {
        fprintf(stderr, "fatal (feed): %s\n", e.what());
        g_stop = true;
      }
    });

    // Pompa event: menguras antrean event tiap koneksi (producer tunggal per antrean), menyiarkan ke model,
    // lalu menyerahkan ke thread DB. Berhenti setelah feed selesai dan semua antrean terkuras.
    std::atomic<bool> feed_done{false};
    std::thread ev_th;
    if (events) {
      ev_th = std::thread([&] {
        const std::vector<EventSource> src = feed->event_sources();
        std::vector<uint64_t> last_drop(src.size(), 0);
        std::vector<Event> eb;
        eb.reserve(kEvBatch + 64);
        std::vector<Event> lv;  // jalur live: dikirim di akhir tiap putaran kuras
        lv.reserve(1024);
        auto last_flush = std::chrono::steady_clock::now();
        auto flush = [&] {
          if (eb.empty()) return;
          {
            std::lock_guard<std::mutex> lk(job_mu);
            jobs.push_back(Job{{}, std::move(eb)});
          }
          job_cv.notify_one();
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
              if (evlive) lv.push_back(e);
              got = true;
              if (eb.size() >= kEvBatch) flush();
            }
            const uint64_t d = src[i].dropped->load(std::memory_order_relaxed);
            if (d > last_drop[i]) {
              fprintf(stderr, "WARN antrean event koneksi %zu penuh: %llu event terbuang\n", i,
                      (unsigned long long)(d - last_drop[i]));
              const Event de{0, wall_us_now(), -1, ev_flags(kEvDropped, (int)i), (int64_t)(d - last_drop[i]), 0, 0, 0};
              eb.push_back(de);
              if (evlive) lv.push_back(de);
              last_drop[i] = d;
            }
          }
          if (evlive && !lv.empty()) {
            evlive->publish_events(lv.data(), lv.size());
            lv.clear();
          }
          if (!eb.empty() && (done || std::chrono::steady_clock::now() - last_flush >= std::chrono::milliseconds(kEvFlushMs)))
            flush();
          if (done) break;
          if (!got) std::this_thread::sleep_for(std::chrono::microseconds(kEvIdleUs));
        }
      });
    }

    // Publisher: kumpulkan, lalu begitu bucket detik terbaru lengkap (n_feed baris),
    // atau antrean diam kSettleMs, atau paling lambat 1 detik: siarkan ke model dan serahkan ke thread DB.
    std::vector<Tick> batch;
    batch.reserve(n_feed * 2 + 16);
    auto last = std::chrono::steady_clock::now();      // flush terakhir
    auto last_got = last;                              // tick terakhir diterima
    int64_t cur_ts = 0;      // ts bucket yang sedang diterima
    size_t cur_cnt = 0;      // jumlah baris bucket itu yang sudah diterima
    Tick t;
    while (!g_stop.load() || !batch.empty()) {
      bool got = false;
      while (q.pop(t)) {
        batch.push_back(t);
        got = true;
        if (t.ts != cur_ts) { cur_ts = t.ts; cur_cnt = 0; }
        ++cur_cnt;
      }
      auto now = std::chrono::steady_clock::now();
      if (got) last_got = now;
      bool stopping = g_stop.load();
      bool complete = !batch.empty() && cur_cnt >= n_feed;
      bool settled = !batch.empty() && !got &&
                     now - last_got >= std::chrono::milliseconds(kSettleMs);
      if (!batch.empty() &&
          (stopping || complete || settled || now - last >= std::chrono::seconds(1))) {
        if (live) live->publish(batch.data(), batch.size());  // siarkan dulu, tanpa menunggu disk

        size_t depth;
        {
          std::lock_guard<std::mutex> lk(job_mu);
          jobs.push_back(Job{std::move(batch), {}});
          depth = jobs.size();
        }
        job_cv.notify_one();
        if (depth >= kBacklogWarn && depth % kBacklogWarn == 0)
          fprintf(stderr, "WARN db backlog %zu bucket menunggu penulisan\n", depth);

        batch = std::vector<Tick>();
        batch.reserve(n_feed * 2 + 16);
        last = now;
      }
      if (!got) std::this_thread::sleep_for(std::chrono::microseconds(kIdleUs));
      if (stopping && batch.empty()) break;
    }
    feed_th.join();
    feed_done = true;
    if (ev_th.joinable()) ev_th.join();  // kuras sisa event sebelum thread DB diberi tanda selesai
    {
      std::lock_guard<std::mutex> lk(job_mu);
      publisher_done = true;
    }
    job_cv.notify_one();
    db_th.join();  // tulis sisa antrean sebelum keluar
    if (db_failed.load()) exit_code = 1;
  } catch (const std::exception& e) {
    fprintf(stderr, "fatal: %s\n", e.what());
    return 1;
  }
  return exit_code;
}