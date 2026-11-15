# syntax=docker/dockerfile:1
# Reproducible build: pinned toolchain image and --locked dependencies.
FROM rust:1.95-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --locked -p tdb-server --bin tdb

FROM debian:bookworm-slim
RUN useradd --system --uid 10001 --home /var/lib/tdb tdb \
 && mkdir -p /var/lib/tdb /etc/tdb && chown tdb:tdb /var/lib/tdb
COPY --from=build /src/target/release/tdb /usr/local/bin/tdb
COPY deploy/tdb.toml /etc/tdb/tdb.toml
USER tdb
VOLUME ["/var/lib/tdb"]
EXPOSE 4317 4318
ENTRYPOINT ["/usr/local/bin/tdb"]
CMD ["serve", "--config", "/etc/tdb/tdb.toml"]
