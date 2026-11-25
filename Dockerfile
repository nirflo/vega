# Satu image untuk semua: collector, exporter, dan DuckDB CLI.
FROM ubuntu:24.04 AS build
# Cek rilis terbaru di github.com/duckdb/duckdb/releases
ARG DUCKDB_VERSION=1.3.2
# arm64: cek nama aset di halaman rilis (kadang "aarch64")
ARG DUCKDB_ARCH=amd64
RUN apt-get update && apt-get install -y --no-install-recommends \
    g++ cmake make libsqlite3-dev libboost-dev libssl-dev curl unzip ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN set -e; B=https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_VERSION}; \
    curl -fsSL -o /tmp/lib.zip $B/libduckdb-linux-${DUCKDB_ARCH}.zip; \
    curl -fsSL -o /tmp/cli.zip $B/duckdb_cli-linux-${DUCKDB_ARCH}.zip; \
    unzip /tmp/lib.zip -d /tmp/lib; unzip /tmp/cli.zip -d /usr/local/bin; \
    cp /tmp/lib/duckdb.h* /usr/local/include/; cp /tmp/lib/libduckdb.so /usr/local/lib/; ldconfig
# Pre-install extension sqlite saat build, jadi runtime tidak perlu internet.
ENV HOME=/opt/duck
RUN mkdir -p $HOME && duckdb -c "INSTALL sqlite;" && chmod -R a+rX $HOME
WORKDIR /src
COPY CMakeLists.txt ./
COPY src ./src
# -j2: compile Beast/JSON boros RAM
RUN cmake -B build && cmake --build build -j2

FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends \
    libsqlite3-0 libssl3t64 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /usr/local/lib/libduckdb.so /usr/local/lib/
COPY --from=build /usr/local/bin/duckdb /usr/local/bin/duckdb
COPY --from=build /src/build/collector /src/build/exporter /usr/local/bin/
COPY --from=build /opt/duck /opt/duck
RUN ldconfig
ENV HOME=/opt/duck
WORKDIR /data