# syntax=docker/dockerfile:1
#
# MXL Flow Replicator agent.
#   Stage 1 builds libfabric and the MXL SDK (core + Fabrics/OFI) from pinned git tags.
#   Stage 2 builds the Rust agent (bindings are generated from MXL headers; the libraries
#           are loaded at runtime).
#   Stage 3 is a slim Ubuntu runtime with RDMA user-space libraries.
#
#   docker build -t mxl-flow-replicator .

ARG UBUNTU_VERSION=24.04
ARG RUST_IMAGE=rust:1-bookworm

# ---------------------------------------------------------------------------------------------
FROM ubuntu:${UBUNTU_VERSION} AS mxl-build
ARG DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates git build-essential cmake ninja-build pkg-config \
        autoconf automake libtool uuid-dev librdmacm-dev libibverbs-dev \
    && rm -rf /var/lib/apt/lists/*

ARG MXL_REV=816486b1788d182ac315097425d517430b898975
ARG LIBFABRIC_TAG=v2.5.1
COPY docker/build-mxl.sh /usr/local/bin/build-mxl.sh
RUN MXL_REV="${MXL_REV}" LIBFABRIC_TAG="${LIBFABRIC_TAG}" \
    LIBFABRIC_PREFIX=/opt/libfabric MXL_PREFIX=/opt/mxl DEPS_PREFIX=/opt/deps \
    WORKDIR=/tmp/mxl-build /usr/local/bin/build-mxl.sh \
    && rm -rf /tmp/mxl-build

# ---------------------------------------------------------------------------------------------
FROM ${RUST_IMAGE} AS agent-build
RUN apt-get update && apt-get install -y --no-install-recommends clang libclang-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
# Build dependencies first so source edits do not rebuild them.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs \
    && cargo build --release --locked \
    && rm -rf src
COPY src ./src
# Drop the placeholder's artifacts and fingerprints so the real sources are always compiled,
# whatever timestamps COPY gave them; then refuse to ship anything but the agent.
RUN cargo clean --release -p mxl-flow-replicator \
    && cargo build --release --locked \
    && ./target/release/mxl-replicator-agent --version | grep -q mxl-replicator-agent \
    && strip target/release/mxl-replicator-agent

# ---------------------------------------------------------------------------------------------
FROM ubuntu:${UBUNTU_VERSION} AS runtime
ARG DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates curl libuuid1 libibverbs1 librdmacm1 ibverbs-providers tini \
    && rm -rf /var/lib/apt/lists/*

COPY --from=mxl-build /opt/mxl/lib /opt/mxl/lib
COPY --from=mxl-build /opt/libfabric /opt/libfabric
COPY --from=agent-build /src/target/release/mxl-replicator-agent /usr/local/bin/mxl-replicator-agent

ENV LD_LIBRARY_PATH=/opt/mxl/lib:/opt/libfabric/lib \
    PATH=/opt/libfabric/bin:$PATH \
    MXL_LIB=libmxl.so \
    MXL_FABRICS_LIB=libmxl-fabrics.so \
    AGENT_LISTEN=0.0.0.0:8080 \
    MXL_DOMAINS=/dev/shm/mxl \
    FABRICS_PROVIDER=auto \
    FABRICS_TARGET_PORTS=23500-23599 \
    RUST_LOG=info

EXPOSE 8080 23500-23599
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s \
    CMD curl -fsS http://127.0.0.1:8080/healthz || exit 1

ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/mxl-replicator-agent"]
