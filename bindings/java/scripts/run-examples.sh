#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
MODE="${1:-TRANSPILED}"
M2="${M2_REPO:-$HOME/.m2/repository}"
CP="$M2/org/bytedeco/javacpp/1.5.14/javacpp-1.5.14.jar:$M2/org/bytedeco/openblas/0.3.34-1.5.14/openblas-0.3.34-1.5.14.jar:$M2/org/bytedeco/tokenizers/0.22.1-1.5.14/tokenizers-0.22.1-1.5.14.jar:$M2/org/bytedeco/hfhub/1.1.0-1.5.14/hfhub-1.1.0-1.5.14.jar:$M2/org/bytedeco/safetensors/0.9.0-1.5.14/safetensors-0.9.0-1.5.14.jar:$M2/org/bytedeco/pytorch/2.16.0-1.5.14/pytorch-2.16.0-1.5.14.jar"
NCP="$M2/org/bytedeco/javacpp/1.5.14/javacpp-1.5.14-linux-x86_64.jar:$M2/org/bytedeco/openblas/0.3.34-1.5.14/openblas-0.3.34-1.5.14-linux-x86_64.jar:$M2/org/bytedeco/tokenizers-native/0.22.1-1.5.14/tokenizers-native-0.22.1-1.5.14-linux-x86_64.jar:$M2/org/bytedeco/hfhub-native/1.1.0-1.5.14/hfhub-native-1.1.0-1.5.14-linux-x86_64.jar:$M2/org/bytedeco/safetensors-native/0.9.0-1.5.14/safetensors-native-0.9.0-1.5.14-linux-x86_64.jar:$M2/org/bytedeco/pytorch/2.16.0-1.5.14/pytorch-2.16.0-1.5.14-linux-x86_64-gpu.jar:$M2/org/bytedeco/pytorch/2.16.0-1.5.14/pytorch-2.16.0-1.5.14-linux-x86_64.jar"
WORK="$(mktemp -d)"; trap 'rm -rf "$WORK"' EXIT
find daft/src/main/java java-examples/src/main/java -name '*.java' > "$WORK/srcs.txt"
mkdir -p "$WORK/classes"
javac -cp "$CP" -d "$WORK/classes" @"$WORK/srcs.txt"
run_mode(){ echo "=== Daft Java MODE=$1 ==="; java --enable-native-access=ALL-UNNAMED -Xmx6g -cp "$WORK/classes:$CP:$NCP" org.bytedeco.daft.examples.AllExamples "$1" 2>&1 | grep -v '^Warning:'; }
if [ "$MODE" = "ALL" ]; then run_mode TRANSPILED; run_mode REPLICA; else run_mode "$MODE"; fi
