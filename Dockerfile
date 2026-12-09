# syntax=docker/dockerfile:1
# Static musl binary on an empty base: no shell, no libc, no package manager.
# libopus and SQLite are compiled in from source; TLS is rustls.
FROM rust:1.100.0-alpine3.24@sha256:de1e0058543a81ed7b046629167db587c67a94bdf37cce14eb27f0ec83baaffb AS build
RUN apk add --no-cache musl-dev cmake make g++ perl
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY .cargo .cargo
COPY src src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked \
 && cp target/release/whatsapp-mcp /whatsapp-mcp \
 && mkdir -m 1777 /scratch-tmp

FROM scratch
LABEL org.opencontainers.image.source="https://github.com/vitoramaral10/whatsapp-mcp" \
      org.opencontainers.image.description="WhatsApp MCP server in a single static binary" \
      org.opencontainers.image.licenses="MIT"
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /whatsapp-mcp /whatsapp-mcp
# SQLite needs a temp dir for large sorts; scratch has none.
COPY --from=build /scratch-tmp /tmp
# The store is a bind mount owned by 1000:1000; media paths keep the old layout.
# The binary listens on 127.0.0.1 by default; inside a container that is unreachable, so the
# listeners take every interface and the published ports (127.0.0.1:8000 in the example) limit access.
ENV WHATSAPP_STORE_DIR=/app/whatsapp-bridge/store \
    MCP_HOST=0.0.0.0 \
    TMPDIR=/tmp \
    SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt
USER 1000:1000
EXPOSE 8000 8080 8090
HEALTHCHECK --interval=60s --timeout=10s --start-period=30s CMD ["/whatsapp-mcp", "healthcheck"]
ENTRYPOINT ["/whatsapp-mcp"]
