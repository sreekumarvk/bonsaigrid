# syntax=docker/dockerfile:1

FROM rust:1.96-bookworm AS builder

WORKDIR /usr/src/bonsaigrid

COPY . .

RUN cargo build --release -p server -p bonsai-cli

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 bonsai \
    && useradd --uid 10001 --gid 10001 --home-dir /var/lib/bonsaigrid --shell /usr/sbin/nologin --no-create-home bonsai \
    && mkdir -p /var/lib/bonsaigrid /etc/bonsaigrid \
    && chown -R bonsai:bonsai /var/lib/bonsaigrid /etc/bonsaigrid

COPY --from=builder /usr/src/bonsaigrid/target/release/bonsaigrid /usr/local/bin/bonsaigrid
COPY --from=builder /usr/src/bonsaigrid/target/release/server /usr/local/bin/server
COPY --from=builder /usr/src/bonsaigrid/target/release/bonsai-cli /usr/local/bin/bonsai-cli
COPY --from=builder /usr/src/bonsaigrid/bonsaigrid.example.toml /etc/bonsaigrid/bonsaigrid.toml.example

EXPOSE 5701 7701 7801 12000-12007

WORKDIR /var/lib/bonsaigrid
USER bonsai

ENTRYPOINT ["bonsaigrid"]
