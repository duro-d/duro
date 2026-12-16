FROM rust:1.98.1-slim-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential libclang-dev protobuf-compiler libprotobuf-dev python3 curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY api/proto ./api/proto
COPY execution ./execution
WORKDIR /src/execution
ARG TARGETARCH
RUN if [ "$TARGETARCH" = amd64 ]; then \
      export RUSTY_V8_ARCHIVE_SHA256=c5182b69b5530da17d086a99deb595509af439cc26cc3612713087ebd75b7894; \
    fi && cargo build --locked --release --jobs 4 --bin duro-worker

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends curl libstdc++6 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/execution/target/release/duro-worker /usr/local/bin/
USER 10001
ENTRYPOINT ["duro-worker"]
