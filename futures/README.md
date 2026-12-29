# Vega futures (Binance USD-M perpetual)

Terpisah dari collector spot: kode, binary, service, port, dan data sendiri.

    cmake -S futures -B futures/build && cmake --build futures/build -j2
    sudo bash futures/tools/install.sh
    sudo systemctl enable --now vega-um-collector.service vega-um-export.timer

Port siaran 9610, data di `futures/data/`. Cache 5 detik (minimal 65.536 event tetap disimpan).
Sebagian kode disalin dari spot, jadi perbaikan di satu sisi tidak otomatis berlaku di sisi lain.
Belum diuji ke Binance asli.
