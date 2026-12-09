# syntax=docker/dockerfile:1
# TranscriptDB server. The build stage runs on the build machine's own architecture and
# cross-compiles for the image's (amd64 or arm64), so multi-arch images need no emulation.

FROM --platform=$BUILDPLATFORM rust:1-slim-bookworm AS build
ARG TARGETARCH
WORKDIR /src
RUN set -eux; \
    host="$(dpkg --print-architecture)"; \
    case "$TARGETARCH" in amd64) t=x86_64; d=x86-64; l=amd64 ;; arm64) t=aarch64; d=aarch64; l=arm64 ;; *) echo "unsupported $TARGETARCH"; exit 1 ;; esac; \
    if [ "$host" != "$TARGETARCH" ]; then \
      apt-get update; apt-get install -y --no-install-recommends "gcc-$d-linux-gnu" "libc6-dev-$l-cross"; rm -rf /var/lib/apt/lists/*; \
    fi; \
    rustup target add "$t-unknown-linux-gnu"; \
    echo "$t" > /target-arch
COPY Cargo.toml Cargo.lock ./
COPY src src
COPY examples examples
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target,id=tdb-target-$TARGETARCH \
    set -eux; \
    t="$(cat /target-arch)"; T="$(echo "$t" | tr a-z A-Z)"; \
    if [ "$(dpkg --print-architecture)" != "$TARGETARCH" ]; then \
      export "CARGO_TARGET_${T}_UNKNOWN_LINUX_GNU_LINKER=$t-linux-gnu-gcc" "CC_${t}_unknown_linux_gnu=$t-linux-gnu-gcc" "AR_${t}_unknown_linux_gnu=$t-linux-gnu-ar"; \
    fi; \
    CARGO_PROFILE_RELEASE_STRIP=debuginfo cargo build --release --locked --bin tdb --target "$t-unknown-linux-gnu"; \
    mkdir -p /out; cp "target/$t-unknown-linux-gnu/release/tdb" /out/tdb

FROM debian:bookworm-slim
RUN useradd --system --uid 10001 --home-dir /data --shell /usr/sbin/nologin tdb \
 && mkdir -p /data && chown tdb:tdb /data
COPY --from=build /out/tdb /usr/local/bin/tdb
USER tdb
VOLUME /data
EXPOSE 8378
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 CMD ["tdb", "health"]
# Listening beyond loopback needs a token: set TDB_TOKEN. Append server flags to the run
# command (e.g. --cache-mb 2048).
ENTRYPOINT ["tdb", "server", "--root", "/data", "--bind", "0.0.0.0:8378"]
