FROM rust:1-bookworm AS build
WORKDIR /titan
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/titan/target cargo build --locked --release --bin titan && install -m 755 target/release/titan /usr/local/bin/titan

FROM debian:bookworm-slim
RUN useradd --system --uid 11001 titan && mkdir /data && chown titan /data
COPY --from=build /usr/local/bin/titan /usr/local/bin/titan
USER titan
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/titan"]