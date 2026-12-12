FROM --platform=$BUILDPLATFORM rust:1-bookworm AS builder
ARG TARGETPLATFORM
ARG BUILDPLATFORM

RUN TARGET_PLAT="${TARGETPLATFORM:-}" \
    && if [ -z "$TARGET_PLAT" ]; then \
         case "$(uname -m)" in \
           x86_64)  TARGET_PLAT="linux/amd64" ;; \
           aarch64) TARGET_PLAT="linux/arm64" ;; \
           armv7l)  TARGET_PLAT="linux/arm/v7" ;; \
         esac; \
       fi \
    && BUILD_PLAT="${BUILDPLATFORM:-$TARGET_PLAT}" \
    && case "$TARGET_PLAT" in \
         "linux/amd64")  echo "x86_64-unknown-linux-gnu" > /tmp/rust-target ;; \
         "linux/arm64")  echo "aarch64-unknown-linux-gnu" > /tmp/rust-target ;; \
         "linux/arm/v7") echo "armv7-unknown-linux-gnueabihf" > /tmp/rust-target ;; \
         *) echo "Unsupported TARGETPLATFORM: $TARGET_PLAT" >&2; exit 1 ;; \
       esac \
    && TARGET="$(cat /tmp/rust-target)" \
    && rustup target add "$TARGET" \
    && if [ "$BUILD_PLAT" != "$TARGET_PLAT" ]; then \
         apt-get update \
         && case "$TARGET_PLAT" in \
              "linux/arm64") \
                apt-get install -y --no-install-recommends gcc-aarch64-linux-gnu libc6-dev-arm64-cross \
                && printf 'export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc CC_aarch64_unknown_linux_gnu=aarch64-linux-gnu-gcc AR_aarch64_unknown_linux_gnu=aarch64-linux-gnu-ar\n' > /tmp/cross-env.sh ;; \
              "linux/arm/v7") \
                apt-get install -y --no-install-recommends gcc-arm-linux-gnueabihf libc6-dev-armhf-cross \
                && printf 'export CARGO_TARGET_ARMV7_UNKNOWN_LINUX_GNUEABIHF_LINKER=arm-linux-gnueabihf-gcc CC_armv7_unknown_linux_gnueabihf=arm-linux-gnueabihf-gcc AR_armv7_unknown_linux_gnueabihf=arm-linux-gnueabihf-ar\n' > /tmp/cross-env.sh ;; \
              *) : > /tmp/cross-env.sh ;; \
            esac \
         && rm -rf /var/lib/apt/lists/*; \
       else \
         : > /tmp/cross-env.sh; \
       fi

WORKDIR /app
COPY Cargo.toml Cargo.lock* ./
RUN . /tmp/cross-env.sh \
    && TARGET="$(cat /tmp/rust-target)" \
    && mkdir src && echo "fn main() {}" > src/main.rs \
    && cargo build --release --target "$TARGET" \
    && rm -rf src

COPY src ./src
COPY assets ./assets
RUN . /tmp/cross-env.sh \
    && TARGET="$(cat /tmp/rust-target)" \
    && touch src/main.rs \
    && cargo build --release --target "$TARGET" \
    && cp "target/${TARGET}/release/stremnab" /tmp/stremnab

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates wget \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /tmp/stremnab /usr/local/bin/stremnab
VOLUME /data
EXPOSE 8787 8788
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -qO- http://127.0.0.1:${PORT:-8787}/health >/dev/null 2>&1 || exit 1
CMD ["stremnab"]
