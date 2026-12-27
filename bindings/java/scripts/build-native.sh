#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
TOOLCHAIN="${DAFT_TOOLCHAIN:-nightly-2026-05-27}"
echo "Building Rust core shim with $TOOLCHAIN ..."
(cd native/shims/core && cargo +$TOOLCHAIN build --release -q)
JH="$(dirname "$(dirname "$(readlink -f "$(which javac)")")")"
mkdir -p native/lib
echo "Linking JNI bridge (JAVA_HOME=$JH) ..."
g++ -O2 -fPIC -shared -std=c++17 -I"$JH/include" -I"$JH/include/linux" \
  native/jni/daft_core_jni.cpp native/shims/core/target/release/libnb_daft_core.a \
  -lpthread -ldl -o native/lib/libdaft_core_jni.so
ls -lh native/lib/libdaft_core_jni.so
