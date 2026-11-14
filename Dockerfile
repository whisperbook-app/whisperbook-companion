FROM rust:1-bookworm AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --locked --release

FROM debian:bookworm-slim
RUN useradd --create-home --uid 10001 companion
COPY --from=build /build/target/release/whisperbook-companion /usr/local/bin/
USER companion
WORKDIR /home/companion
EXPOSE 9443
ENTRYPOINT ["whisperbook-companion"]
CMD ["serve", "--config", "/config/config.json"]
