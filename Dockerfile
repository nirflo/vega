# Tanpa compiler dan tanpa source. Binary dibangun native di host dan di-mount di /app.
# Image ini hanya berisi library runtime + DuckDB (lib dan CLI) + extension sqlite.
# Arsitektur (amd64 atau arm64) dideteksi otomatis dari mesin tempat image dibangun.
FROM ubuntu:24.04 AS duck
# Versi harus sama dengan libduckdb yang dipakai saat build binary di host.
ARG DUCKDB_VERSION=1.3.2
RUN apt-get update && apt-get install -y --no-install-recommends curl unzip ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN set -e; \
    B=https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_VERSION}; \
    case "$(dpkg --print-architecture)" in \
      amd64) CANDIDATES="amd64" ;; \
      arm64) CANDIDATES="arm64 aarch64" ;; \
      *) echo "arsitektur tidak didukung: $(dpkg --print-architecture)" >&2; exit 1 ;; \
    esac; \
    FOUND=""; \
    for A in $CANDIDATES; do \
      if curl -fsSL -o /tmp/lib.zip "$B/libduckdb-linux-$A.zip" \
         && curl -fsSL -o /tmp/cli.zip "$B/duckdb_cli-linux-$A.zip"; then FOUND="$A"; break; fi; \
    done; \
    [ -n "$FOUND" ] || { echo "aset DuckDB tidak ditemukan untuk $CANDIDATES" >&2; exit 1; }; \
    echo "DuckDB ${DUCKDB_VERSION} arsitektur ${FOUND}"; \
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