#!/usr/bin/env bash
# Builds libfabric and the MXL SDK (core + Fabrics/OFI) from source, without vcpkg.
# Every dependency is fetched with `git clone` at a pinned tag, so the build is reproducible
# and works behind proxies that block GitHub archive downloads.
#
# Environment:
#   MXL_REV            MXL commit or tag            (default: the commit the spec was written against)
#   LIBFABRIC_TAG      libfabric tag                (default: v2.5.1, as used by MXL's dev container)
#   DEPS_PREFIX        prefix for fmt/spdlog/...    (default: /opt/deps)
#   MXL_PREFIX         install prefix for MXL       (default: /opt/mxl)
#   LIBFABRIC_PREFIX   install prefix for libfabric (default: /usr/local)
#   SKIP_LIBFABRIC=1   use an already installed libfabric
#   WORKDIR            scratch directory            (default: /tmp/mxl-build)
set -euo pipefail

MXL_REV="${MXL_REV:-816486b1788d182ac315097425d517430b898975}"
LIBFABRIC_TAG="${LIBFABRIC_TAG:-v2.5.1}"
DEPS_PREFIX="${DEPS_PREFIX:-/opt/deps}"
MXL_PREFIX="${MXL_PREFIX:-/opt/mxl}"
LIBFABRIC_PREFIX="${LIBFABRIC_PREFIX:-/usr/local}"
WORKDIR="${WORKDIR:-/tmp/mxl-build}"
JOBS="${JOBS:-$(nproc)}"

FMT_TAG=12.2.0
SPDLOG_TAG=v1.17.0
STDUUID_TAG=v1.2.3
PICOJSON_TAG=v1.3.0

mkdir -p "$WORKDIR"
cd "$WORKDIR"

clone() { # url tag dir
    [ -d "$3" ] || git clone -q --depth 1 --branch "$2" "$1" "$3"
}

if [ "${SKIP_LIBFABRIC:-0}" != "1" ]; then
    echo "==> libfabric ${LIBFABRIC_TAG}"
    clone https://github.com/ofiwg/libfabric.git "$LIBFABRIC_TAG" libfabric
    (cd libfabric && ./autogen.sh >/dev/null \
        && ./configure -q --prefix="$LIBFABRIC_PREFIX" --disable-kdreg2 --disable-memhooks-monitor --disable-uffd-monitor \
        && make -s -j"$JOBS" install)
    ldconfig || true
fi

echo "==> fmt ${FMT_TAG}"
clone https://github.com/fmtlib/fmt.git "$FMT_TAG" fmt
cmake -S fmt -B fmt/build -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$DEPS_PREFIX" \
    -DFMT_TEST=OFF -DFMT_DOC=OFF -DBUILD_SHARED_LIBS=OFF -DCMAKE_POSITION_INDEPENDENT_CODE=ON >/dev/null
cmake --build fmt/build -j"$JOBS" >/dev/null && cmake --install fmt/build >/dev/null

echo "==> spdlog ${SPDLOG_TAG}"
clone https://github.com/gabime/spdlog.git "$SPDLOG_TAG" spdlog
cmake -S spdlog -B spdlog/build -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$DEPS_PREFIX" \
    -DCMAKE_PREFIX_PATH="$DEPS_PREFIX" -DSPDLOG_FMT_EXTERNAL=ON -DSPDLOG_BUILD_SHARED=OFF \
    -DSPDLOG_BUILD_EXAMPLE=OFF -DSPDLOG_INSTALL=ON -DCMAKE_POSITION_INDEPENDENT_CODE=ON >/dev/null
cmake --build spdlog/build -j"$JOBS" >/dev/null && cmake --install spdlog/build >/dev/null

echo "==> stduuid ${STDUUID_TAG}"
clone https://github.com/mariusbancila/stduuid.git "$STDUUID_TAG" stduuid
cmake -S stduuid -B stduuid/build -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$DEPS_PREFIX" \
    -DUUID_BUILD_TESTS=OFF -DUUID_ENABLE_INSTALL=ON -DUUID_SYSTEM_GENERATOR=ON -DUUID_USING_CXX20_SPAN=ON >/dev/null
cmake --build stduuid/build >/dev/null && cmake --install stduuid/build >/dev/null
# MXL includes <uuid.h>; make sure it is on the include path whichever layout stduuid used.
if [ -f "$DEPS_PREFIX/include/stduuid/uuid.h" ] && [ ! -f "$DEPS_PREFIX/include/uuid.h" ]; then
    ln -sf stduuid/uuid.h "$DEPS_PREFIX/include/uuid.h"
fi

echo "==> picojson ${PICOJSON_TAG}"
clone https://github.com/kazuho/picojson.git "$PICOJSON_TAG" picojson
install -D -m 0644 picojson/picojson.h "$DEPS_PREFIX/include/picojson/picojson.h"

echo "==> MXL ${MXL_REV}"
if [ ! -d mxl ]; then
    git clone -q https://github.com/dmf-mxl/mxl.git mxl
fi
(cd mxl && git checkout -q "$MXL_REV")
PKG_CONFIG_PATH="$LIBFABRIC_PREFIX/lib/pkgconfig:/usr/lib/pkgconfig:${PKG_CONFIG_PATH:-}" \
cmake -S mxl -B mxl/build -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX="$MXL_PREFIX" -DCMAKE_INSTALL_LIBDIR=lib \
    -DCMAKE_PREFIX_PATH="$DEPS_PREFIX" \
    -DBUILD_DOCS=OFF -DBUILD_TESTS=OFF -DBUILD_TOOLS=OFF -DBUILD_UTILS=OFF \
    -DMXL_ENABLE_FABRICS_OFI=ON
cmake --build mxl/build -j"$JOBS"
cmake --install mxl/build

echo "==> done: MXL installed in $MXL_PREFIX"
find "$MXL_PREFIX" -name '*.so*' | sort
