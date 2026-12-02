#!/bin/sh
# tools/build.sh
# Membangun semua binary di dalam kontainer (ubuntu:24.04) dan menulis hasilnya ke ./build.
# Host hanya membutuhkan Docker; compiler dan library dev ada di Dockerfile.build.
# Setelah build, restart layanan agar memakai binary baru: docker compose restart
set -eu
cd "$(dirname "$0")/.."
IMG=vega-build

# Konteks kosong: tidak mengirim data/ ke daemon. Layer di-cache, jadi build ulang cepat.
docker build -q -t "$IMG" - < Dockerfile.build > /dev/null

mkdir -p build
# Cache CMake dari build host (path berbeda) tidak bisa dipakai di kontainer.
if [ -f build/CMakeCache.txt ] && ! grep -q '^CMAKE_HOME_DIRECTORY:INTERNAL=/src$' build/CMakeCache.txt; then
  rm -rf build/CMakeCache.txt build/CMakeFiles
fi

docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -v "$PWD:/src:z" -w /src "$IMG" \
  sh -c 'cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j"$(nproc)"'

# CMakeLists hanya memberi peringatan bila DuckDB tidak ditemukan; di sini dijadikan kegagalan.
for b in collector exporter live_reader lat_probe loop_probe soak_check; do
  [ -x "build/$b" ] || { echo "gagal: build/$b tidak terbentuk" >&2; exit 1; }
done
echo "selesai: $(ls build | tr '\n' ' ')"