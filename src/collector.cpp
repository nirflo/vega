// collector: Feed -> SPSC queue -> writer thread -> SQLite hot (WAL)
// Mendeteksi detik yang terlewat (termasuk downtime saat restart) dan mencatatnya ke tabel gaps.
//
//   --feed sim|binance   (default sim)
//   --symbols N          sim: jumlah simbol (default 2500); binance: ambil N simbol merata (default: semua)
//   --conns N            jumlah koneksi WebSocket Binance (default 3)
//   --rest-host H        default data-api.binance.vision
//   --sbe-host H         default stream-sbe.binance.com
//   --live-port P        siaran TCP lokal ke model (127.0.0.1:P); 0 = mati (default)
//   env BINANCE_API_KEY  wajib untuk --feed binance
#include <boost/json/src.hpp>  // Boost.JSON header-only: cukup di SATU translation unit

#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <utility>
#include "binance_feed.hpp"
#include "feed.hpp"
#include "hot_store.hpp"
#include "live_server.hpp"

static constexpr int64_t NS_SEC = 1'000'000'000LL;
// Cadangan: flush bila antrean diam selama ini setelah bucket tiba tetapi barisnya belum lengkap
// (misalnya satu koneksi sedang mati).
static constexpr int kSettleMs = 10;
// Tidur saat antrean kosong.
static constexpr int kIdleUs = 200;

static std::atomic<bool> g_stop{false};
static void on_sig(int) { g_stop = true; }

int main(int argc, char** argv) {
  std::string db_path = "hot.db";
  std::string feed_kind = "sim";
  int n_sym = -1;  // -1 = default per jenis feed
  int live_port = 0;
  vega::BinanceConfig bcfg;
  for (int i = 1; i < argc; ++i) {
    if (!strcmp(argv[i], "--db") && i + 1 < argc) db_path = argv[++i];
    else if (!strcmp(argv[i], "--symbols") && i + 1 < argc) n_sym = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--feed") && i + 1 < argc) feed_kind = argv[++i];
    else if (!strcmp(argv[i], "--conns") && i + 1 < argc) bcfg.connections = atoi(argv[++i]);
    else if (!strcmp(argv[i], "--rest-host") && i + 1 < argc) bcfg.rest_host = argv[++i];
    else if (!strcmp(argv[i], "--sbe-host") && i + 1 < argc) bcfg.sbe_host = argv[++i];
    else if (!strcmp(argv[i], "--live-port") && i + 1 < argc) live_port = atoi(argv[++i]);
  }
  std::signal(SIGINT, on_sig);
  std::signal(SIGTERM, on_sig);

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
      auto names = vega::fetch_universe(bcfg.rest_host);
      if (names.empty()) throw std::runtime_error("universe kosong");
      if (n_sym > 0 && (size_t)n_sym < names.size()) names = vega::pick_evenly(names, (size_t)n_sym);
      auto ids = store.resolve_symbols(names);
      fprintf(stderr, "universe: %zu symbols\n", names.size());
      n_feed = names.size();
      symbols_json = make_symbols_json(names, ids);
      feed = std::make_unique<vega::BinanceSbeFeed>(bcfg, names, ids);
    } else {
      fprintf(stderr, "fatal: --feed harus sim atau binance\n");
      return 1;
    }

    // Siaran ke model. Gagal bind tidak menghentikan collector.
    std::unique_ptr<LiveServer> live;
    if (live_port > 0) {
      try {
        live = std::make_unique<LiveServer>(live_port, symbols_json);
      } catch (const std::exception& e) {
        fprintf(stderr, "[live] dimatikan: %s\n", e.what());
      }
    }

    TickQueue q;
    std::thread feed_th([&] {
      try {
        feed->run(q, g_stop);
      } catch (const std::exception& e) {
        fprintf(stderr, "fatal (feed): %s\n", e.what());
        g_stop = true;
      }
    });

    // Writer: flush begitu bucket detik terbaru lengkap (n_feed baris),
    // atau antrean diam kSettleMs, atau paling lambat 1 detik.
    std::vector<Tick> batch;
    batch.reserve(n_feed * 2 + 16);
    auto last = std::chrono::steady_clock::now();      // flush terakhir
    auto last_got = last;                              // tick terakhir diterima
    uint64_t total = 0;
    int64_t cur_ts = 0;      // ts bucket yang sedang diterima
    size_t cur_cnt = 0;      // jumlah baris bucket itu yang sudah diterima
    // Mulai dari ts terakhir di DB, jadi downtime saat restart juga tercatat sebagai gap.
    int64_t last_ts = store.max_ts();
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
        // Deteksi detik yang terlewat. Feed mengisi batch urut naik menurut ts.
        std::vector<std::pair<int64_t, int64_t>> gaps;  // [from,to] inklusif
        for (const auto& x : batch) {
          if (x.ts > last_ts) {
            if (last_ts && x.ts - last_ts > NS_SEC)
              gaps.emplace_back(last_ts + NS_SEC, x.ts - NS_SEC);
            last_ts = x.ts;
          }
        }

        if (live) live->publish(batch.data(), batch.size());  // siarkan dulu, baru arsip

        auto t0 = std::chrono::steady_clock::now();
        store.insert_batch(batch.data(), batch.size());
        auto ms = std::chrono::duration<double, std::milli>(
                      std::chrono::steady_clock::now() - t0).count();

        // Gap dicatat setelah data berhasil ditulis.
        for (const auto& g : gaps) {
          store.insert_gap(-1, g.first, g.second);
          fprintf(stderr, "GAP %lld..%lld (%lld detik)\n",
                  (long long)(g.first / NS_SEC), (long long)(g.second / NS_SEC),
                  (long long)((g.second - g.first) / NS_SEC + 1));
        }

        total += batch.size();
        fprintf(stderr, "flush %zu rows in %.1f ms (total %llu)\n",
                batch.size(), ms, (unsigned long long)total);
        batch.clear();
        last = now;
      }
      if (!got) std::this_thread::sleep_for(std::chrono::microseconds(kIdleUs));
      if (stopping && batch.empty()) break;
    }
    feed_th.join();
  } catch (const std::exception& e) {
    fprintf(stderr, "fatal: %s\n", e.what());
    return 1;
  }
  return 0;
}