# Daft Java Bindings (`bindings/java`)

Java bindings for **Daft 0.3.0-dev0** (`Eventual-Inc/Daft` @ `865feff`, `[workspace.package].version = "0.3.0-dev0"` — the exact sources this was compiled from).

## Architecture — “一条腿走路” (two legs, one default)

| Leg | Package | What it is |
|---|---|---|
| **Transpiled (default)** | `org.bytedeco.daft.transpiled` + `generated.NativeDaftCoreJNI` | Rust Daft core (`daft-core/schema/dsl/recordbatch/micropartition/csv/io/functions-utf8`) compiled to `native/lib/libdaft_core_jni.so` (172MB) behind a C-ABI shim + JNI C++ bridge. |
| **Replica** | `org.bytedeco.daft.replica` | Pure-Java re-implementation with identical semantics, no native code. |

`org.bytedeco.daft.router.DaftRouter` selects the backend and **defaults to `TRANSPILED`**:

```java
DaftRouter.SetDefaultBackend(DaftRouter.Backend.TRANSPILED); // default
var ids = DaftRouter.SeriesI64("ids", new long[]{1,2,3});
var batch = DaftRouter.Batch(ids, DaftRouter.SeriesUtf8("text", List.of("hello","hi","world")));
var filtered = batch.Filter(DaftRouter.Col("ids").Binary(DaftRouter.LitI64(1), ">"));
byte[] ipc = batch.ToIpcBytes();           // Arrow IPC stream round-trip
var micro = DaftRouter.Micro(batch);       // MicroPartition
```

Interfaces: `IDaftSeries / IDaftRecordBatch / IDaftMicroPartition / IDaftExpr / IDaftSchema` (`api/`), all PascalCase methods, trait hierarchies preserved. Every one of the **77 sub-Rust projects** (`src/*` + `src/common/*`, 1,330 pub types catalogued in `doc/TRANSPILATION_CATALOG.md`) has its own per-crate `.so` in `native/lib-percrate/`; the core data plane is fully wired and stress-tested, the rest ship as probe shims for incremental deep transpilation.

## Fusion with the HF stack
`org.bytedeco.daft.fusion.DaftFusion` bridges Daft ↔ HF-Hub (`ai.huggingface.hfhub`) ↔ Tokenizers (`org.bytedeco.tokenizers`) ↔ SafeTensors (`ai.huggingface.safetensors`) ↔ PyTorch (`org.bytedeco.pytorch`), e.g. tokenize with Qwen, audit `model.safetensors`, embedding-lookup and mean-pool in PyTorch, statistics back in Daft. Point `QWEN_MODEL_DIR` (or `-Dqwen.model.dir`) at a local Qwen dir; otherwise `/home/muller/models/Qwen3-0.6B` then HF-Hub download.

## Build & run
```bash
scripts/build-native.sh     # rebuild Rust shim (nightly-2026-05-27) + JNI .so
scripts/run-examples.sh TRANSPILED   # or REPLICA — runs all 10 stress examples
mvn -pl daft,java-examples -am package   # Java jars (Java 25)
scripts/package.sh          # native + maven + tarball dist/
```
Native lib resolution order: `-Ddaft.native=<path>` → `$DAFT_NATIVE_LIB` → `java.library.path` → upward search for `bindings/java/native/lib/libdaft_core_jni.so` from the working directory.

## Examples
`java-examples/` (also linked as `examples/`) — 10 top-complexity fused examples, each replicated in Rust (`rust-examples/`, checksums verified) and Java on **both** backends. See `doc/USAGE.md`.
