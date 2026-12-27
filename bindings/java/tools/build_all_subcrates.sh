#!/usr/bin/env bash
set -e
B="$(cd "$(dirname "$0")/.." && pwd)"
python3 "$B/tools/gen_subcrate_shims.py"
mkdir -p "$B/native/lib-percrate"
for d in "$B"/native/shims-percrate/*/; do
  (cd "$d" && cargo +nightly-2026-05-27 build --release -q)
  n=$(basename "$d"); cp "$d/target/release/libnb_${n//-/_}.so" "$B/native/lib-percrate/libdaft_${n//-/_}_jni.so" 2>/dev/null || cp "$d"/target/release/*.so "$B/native/lib-percrate/libdaft_${n//-/_}_jni.so"
  echo "built $n"
done
ls "$B/native/lib-percrate" | wc -l
