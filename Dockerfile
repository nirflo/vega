# Tanpa compiler dan tanpa source. Binary dibangun native di host dan di-mount di /app.
# Image ini hanya berisi library runtime + DuckDB (lib dan CLI) + extension sqlite.
FROM ubuntu:24.04 AS duck
ARG DUCKDB_VERSION=1.3.2
# arm64: cek nama aset di halaman rilis (kadang "aarch64")
ARG DUCKDB_ARCH=amd64
RUN apt-get update && apt-get install -y --no-install-recommends curl unzip ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN set -e; B=https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_VERSION}; \
    curl -fsSL -o /tmp/lib.zip $B/libduckdb-linux-${DUCKDB_ARCH}.zip; \
    curl -fsSL -o /tmp/cli.zip $B/duckdb_cli-linux-${DUCKDB_ARCH}.zip; \
    unzip /tmp/lib.zip -d /tmp/lib; unzip /tmp/cli.zip -d /usr/local/bin
# Pre-install extension sqlite saat build, jadi runtime tidak perlu internet.
ENV HOME=/opt/duck
RUN mkdir -p $HOME && duckdb -c "INSTALL sqlite;" && chmod -R a+rX $HOME

FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends \
    libsqlite3-0 libssl3t64 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=duck /tmp/lib/libduckdb.so /usr/local/lib/
COPY --from=duck /usr/local/bin/duckdb /usr/local/bin/duckdb
COPY --from=duck /opt/duck /opt/duck
RUN ldconfig
ENV HOME=/opt/duck
WORKDIR /data