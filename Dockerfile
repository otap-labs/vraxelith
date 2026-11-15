# syntax=docker/dockerfile:1
# Reproducible build: pinned toolchain image and --locked dependencies.
FROM rust:1.95-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --locked -p vraxelith-server --bin vraxelith

FROM debian:bookworm-slim
RUN useradd --system --uid 10001 --home /var/lib/vraxelith vraxelith \
 && mkdir -p /var/lib/vraxelith /etc/vraxelith && chown vraxelith:vraxelith /var/lib/vraxelith
COPY --from=build /src/target/release/vraxelith /usr/local/bin/vraxelith
COPY deploy/vraxelith.toml /etc/vraxelith/vraxelith.toml
COPY LICENSE NOTICE /usr/share/doc/vraxelith/
USER vraxelith
VOLUME ["/var/lib/vraxelith"]
EXPOSE 4317 4318
ENTRYPOINT ["/usr/local/bin/vraxelith"]
CMD ["serve", "--config", "/etc/vraxelith/vraxelith.toml"]
