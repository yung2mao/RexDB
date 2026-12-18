# Multi-stage static musl build for RexDB server
# Build:
#   docker build -f deploy/Dockerfile -t rexdb:latest .
# Run (named volume inherits uid/gid 65532 ownership automatically):
#   docker run -d --name rexdb -p 6655:6655 -v rexdb_data:/var/lib/rexdb rexdb:latest
# Note: If using a host bind mount (-v /host/data:/var/lib/rexdb), ensure uid/gid 65532 owns it:
#   chown -R 65532:65532 /host/data

FROM rust:1.100-alpine AS builder

ARG TARGETARCH
RUN apk add --no-cache musl-dev

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN set -eux; \
    case "${TARGETARCH:-$(uname -m)}" in \
      amd64|x86_64) RUST_TARGET="x86_64-unknown-linux-musl" ;; \
      arm64|aarch64) RUST_TARGET="aarch64-unknown-linux-musl" ;; \
      *) echo "Unsupported architecture: ${TARGETARCH:-$(uname -m)}" >&2; exit 1 ;; \
    esac; \
    rustup target add "${RUST_TARGET}"; \
    RUSTFLAGS="-C target-feature=+crt-static" \
      cargo build --release --locked --target "${RUST_TARGET}" -p rexdb-server; \
    cp "target/${RUST_TARGET}/release/rexdb-server" /tmp/rexdb-server; \
    strip /tmp/rexdb-server || true

# Prepare unprivileged runtime filesystem layout (uid/gid 65532)
RUN mkdir -p /rootfs/var/lib/rexdb /rootfs/etc/rexdb && \
    chown -R 65532:65532 /rootfs/var/lib/rexdb /rootfs/etc/rexdb
COPY rexdb.conf.example /rootfs/etc/rexdb/rexdb.conf.example

FROM scratch AS runtime

COPY --from=builder /tmp/rexdb-server /usr/local/bin/rexdb-server
COPY --from=builder --chown=65532:65532 /rootfs/var/lib/rexdb /var/lib/rexdb
COPY --from=builder --chown=65532:65532 /rootfs/etc/rexdb /etc/rexdb

USER 65532:65532
WORKDIR /var/lib/rexdb
VOLUME ["/var/lib/rexdb"]
EXPOSE 6655

ENTRYPOINT ["/usr/local/bin/rexdb-server"]
CMD ["--data-dir", "/var/lib/rexdb", "--bind", "0.0.0.0:6655", "--max-memory-mb", "256"]
