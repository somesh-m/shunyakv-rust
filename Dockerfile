FROM --platform=$BUILDPLATFORM rust:1.95-bookworm AS builder

ARG BUILDARCH
ARG TARGETARCH

WORKDIR /app

RUN case "$BUILDARCH/$TARGETARCH" in \
        amd64/arm64) \
            apt-get update && \
            apt-get install --yes --no-install-recommends \
                gcc-aarch64-linux-gnu \
                libc6-dev-arm64-cross && \
            rm -rf /var/lib/apt/lists/* \
            ;; \
        arm64/amd64) \
            apt-get update && \
            apt-get install --yes --no-install-recommends \
                gcc-x86-64-linux-gnu \
                libc6-dev-amd64-cross && \
            rm -rf /var/lib/apt/lists/* \
            ;; \
    esac

COPY Cargo.toml Cargo.lock ./
COPY src ./src

ENV CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
    CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc \
    CC_aarch64_unknown_linux_gnu=aarch64-linux-gnu-gcc \
    CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc

RUN case "$TARGETARCH" in \
        amd64) rust_target=x86_64-unknown-linux-gnu ;; \
        arm64) rust_target=aarch64-unknown-linux-gnu ;; \
        *) echo "Unsupported target architecture: $TARGETARCH" >&2; exit 1 ;; \
    esac && \
    rustup target add "$rust_target" && \
    cargo build --locked --release --bin shard-rt --target "$rust_target" && \
    cp "target/$rust_target/release/shard-rt" /app/shard-rt

FROM debian:bookworm-slim AS runtime

COPY --from=builder /app/shard-rt /usr/local/bin/shard-rt

USER 10001:10001

EXPOSE 4444

ENTRYPOINT ["/usr/local/bin/shard-rt"]
