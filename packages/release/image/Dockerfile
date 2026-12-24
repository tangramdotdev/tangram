# syntax=docker/dockerfile:1

# Build the container image with Docker for `--bootstrap`, instead of with Tangram and `build.tg.ts#image`.
FROM --platform=$BUILDPLATFORM rust:1.100.1-trixie AS build

# Pin the toolchain for the host and cross-compilation targets.
ENV RUSTUP_TOOLCHAIN=1.101.0
RUN rustup toolchain install "$RUSTUP_TOOLCHAIN" --profile minimal

ARG TARGETARCH

# Accept the commit to report in the version.
ARG TANGRAM_CLI_COMMIT_HASH

# Accept the Cargo profile to build with.
ARG PROFILE=release

# Install host tools and target libraries using the runtime's libc baseline.
RUN set -eu; \
    case "$TARGETARCH" in amd64|arm64) ;; *) exit 1 ;; esac; \
    dpkg --add-architecture "$TARGETARCH"; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
        ca-certificates clang cmake curl git libclang-dev make perl pkg-config \
        python3 unzip xz-utils zstd \
        "libcap-ng-dev:$TARGETARCH" "libseccomp-dev:$TARGETARCH" "libssl-dev:$TARGETARCH" "liblzma-dev:$TARGETARCH" "zlib1g-dev:$TARGETARCH"; \
    case "$TARGETARCH" in \
        amd64) apt-get install -y --no-install-recommends g++-x86-64-linux-gnu ;; \
        arm64) apt-get install -y --no-install-recommends g++-aarch64-linux-gnu ;; \
    esac; \
    rm -rf /var/lib/apt/lists/*

# Install the host JavaScript tooling used by Rust's build scripts.
ENV BUN_INSTALL=/usr/local
RUN curl -fsSL https://bun.com/install | bash -s "bun-v1.4.4"

WORKDIR /src
COPY . .

# Cross-compile Rust and native dependencies against the target's Debian libraries.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    set -eu; \
    case "$TARGETARCH" in \
        amd64) triple=x86_64-unknown-linux-gnu; multiarch=x86_64-linux-gnu; \
            export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc; \
            export CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc; \
            export BINDGEN_EXTRA_CLANG_ARGS_x86_64_unknown_linux_gnu="-I/usr/x86_64-linux-gnu/include"; \
            export CXX_x86_64_unknown_linux_gnu=x86_64-linux-gnu-g++; \
            export AR_x86_64_unknown_linux_gnu=x86_64-linux-gnu-ar; \
            export OBJCOPY_x86_64_unknown_linux_gnu=x86_64-linux-gnu-objcopy ;; \
        arm64) triple=aarch64-unknown-linux-gnu; multiarch=aarch64-linux-gnu; \
            export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc; \
            export CC_aarch64_unknown_linux_gnu=aarch64-linux-gnu-gcc; \
            export BINDGEN_EXTRA_CLANG_ARGS_aarch64_unknown_linux_gnu="-I/usr/aarch64-linux-gnu/include"; \
            export CXX_aarch64_unknown_linux_gnu=aarch64-linux-gnu-g++; \
            export AR_aarch64_unknown_linux_gnu=aarch64-linux-gnu-ar; \
            export OBJCOPY_aarch64_unknown_linux_gnu=aarch64-linux-gnu-objcopy ;; \
    esac; \
    rustup target add "$triple"; \
    export PKG_CONFIG_ALLOW_CROSS=1; \
    if [ -z "${TANGRAM_CLI_COMMIT_HASH:-}" ]; then unset TANGRAM_CLI_COMMIT_HASH; fi; \
    export PKG_CONFIG_LIBDIR="/usr/lib/$multiarch/pkgconfig:/usr/share/pkgconfig"; \
    cargo build --locked --all-features --package tangram_cli --profile "$PROFILE" --target "$triple" --jobs 4; \
    install -Dm755 "target/$triple/$PROFILE/tangram" /output/tangram

FROM debian:trixie-slim

ARG TARGETARCH

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        ca-certificates curl fuse3 iptables libcap-ng0 libseccomp2 libssl3t64 liblzma5 zlib1g libstdc++6 nftables passt squashfs-tools && \
    rm -rf /var/lib/apt/lists/*

# Install a checksummed Cloud Hypervisor binary for each supported architecture.
RUN set -eu; \
    case "$TARGETARCH" in \
        amd64) asset=cloud-hypervisor-static; sha=f9ffb9646783233d1f0fb09e77db1fca66499d1041e63bc011b90683c0d49933 ;; \
        arm64) asset=cloud-hypervisor-static-aarch64; sha=96ef17679a4a75be8eefa1956dd645a57f7974ec50565090ea9298f9bbb761ad ;; \
    esac; \
    curl -fsSL "https://github.com/cloud-hypervisor/cloud-hypervisor/releases/download/v54.1/$asset" -o /usr/local/bin/cloud-hypervisor; \
    echo "$sha  /usr/local/bin/cloud-hypervisor" | sha256sum --check; \
    chmod +x /usr/local/bin/cloud-hypervisor

# Install the FoundationDB client matching the embedded Rust binding.
RUN set -eu; \
    case "$TARGETARCH" in \
        amd64) arch=x86_64; sha=617572467897d0360f76ffc33f24b58090ee691e3273750d2ff334cc71aae3fa ;; \
        arm64) arch=aarch64; sha=cd080617d5ba235aeb9916b258a6a840bee5cc21e54be3599614e2aca58d605d ;; \
    esac; \
    curl -fsSL "https://github.com/apple/foundationdb/releases/download/7.3.77/libfdb_c.$arch.so" -o /usr/lib/libfdb_c.so; \
    echo "$sha  /usr/lib/libfdb_c.so" | sha256sum --check; \
    ldconfig

COPY --from=build /output/tangram /usr/local/bin/tangram
RUN ln -s tangram /usr/local/bin/tg && ln -s tangram /usr/local/bin/tgx
COPY packages/release/config.json /etc/tangram/config.json

# Store the state directory of the packaged configuration in a volume, because overlayfs refuses a sandbox upper directory on the container's overlay filesystem.
VOLUME /var/lib/tangram

# Start a server on demand for a command that needs one.
ENV TANGRAM_START=true

# Run the server by default. The entrypoint runs a server command directly, and stops the server that any other command started when the command exits.
COPY --chmod=755 packages/release/image/entrypoint.sh /usr/local/bin/docker-entrypoint.sh
ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
CMD ["serve"]
