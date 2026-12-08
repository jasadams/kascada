FROM rust:1.98-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --bin kascada

FROM debian:bookworm-slim
COPY --from=build /src/target/release/kascada /usr/local/bin/kascada
VOLUME /data
EXPOSE 9092
ENTRYPOINT ["kascada"]
CMD ["serve", "--data-dir=/data", "--listener=0.0.0.0:9092=localhost:9092"]
HEALTHCHECK --interval=5s --timeout=3s --retries=30 CMD ["kascada", "probe", "127.0.0.1:9092"]
