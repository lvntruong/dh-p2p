FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release --locked
COPY web web
RUN cargo build --release --locked --manifest-path web/Cargo.toml

# Comes with ffmpeg, and tini as its entry point
FROM alexxit/go2rtc:1.11.0
COPY --from=build /src/target/release/dh-p2p /src/web/target/release/dh-p2p-web /usr/local/bin/
RUN adduser -D camera && install -d -o camera -m 700 /data /secret
USER camera
ENV DATA_DIR=/data SECRET_DIR=/secret LISTEN=0.0.0.0:8080
WORKDIR /data
VOLUME ["/data", "/secret"]
EXPOSE 8080
CMD ["dh-p2p-web"]
