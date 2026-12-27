#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
scripts/build-native.sh
tools/build_all_subcrates.sh || echo "WARN: per-crate build incomplete (core .so is the tested path)"
mvn -q -pl daft,java-examples -am package -DskipTests || echo "WARN: mvn package failed offline; javac path via scripts/run-examples.sh still works"
mkdir -p dist
tar -czf "dist/daft-java-0.3.0-dev0.tar.gz" pom.xml daft java-examples native tools scripts doc README.md rust-examples
ls -lh dist/
