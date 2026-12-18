#!/usr/bin/env bash
set -euo pipefail
# Usage: build-rdkafka.sh /path/to/ndk /path/to/librdkafka-source /output/rdkafka
NDK="$(realpath "$1")"
SRC="$(realpath "$2")"
OUT="$(mkdir -p "$3" && realpath "$3")"
# These flags target the existing local PLAINTEXT broker, not TLS/SASL.
for ABI in arm64-v8a; do
  cmake -S "$SRC" -B "$OUT/build-$ABI" -G Ninja \
    -DCMAKE_TOOLCHAIN_FILE="$NDK/build/cmake/android.toolchain.cmake" \
    -DANDROID_ABI="$ABI" -DANDROID_PLATFORM=android-24 \
    -DANDROID_SUPPORT_FLEXIBLE_PAGE_SIZES=ON \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
    -DCMAKE_INSTALL_PREFIX="$OUT/$ABI" -DCMAKE_INSTALL_LIBDIR=lib \
    -DRDKAFKA_BUILD_STATIC=ON -DRDKAFKA_BUILD_EXAMPLES=OFF -DRDKAFKA_BUILD_TESTS=OFF \
    -DWITH_SSL=OFF -DWITH_SASL=OFF -DWITH_CURL=OFF -DWITH_ZSTD=OFF \
    -DWITH_ZLIB=OFF -DWITH_PLUGINS=OFF -DENABLE_LZ4_EXT=OFF
  cmake --build "$OUT/build-$ABI" --target install --parallel 4
  test -f "$OUT/$ABI/lib/librdkafka.a"
done
