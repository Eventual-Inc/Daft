# Usage — Daft Java Bindings (0.3.0-dev0 @ 865feff)

## 1. Quick start (Java 25)
```java
import org.bytedeco.daft.api.*;
import org.bytedeco.daft.router.DaftRouter;
import java.util.List;
// Default backend is already TRANSPILED:
IDaftSeries x = DaftRouter.SeriesI64("x", new long[]{1,2,3,4,5});
IDaftSeries y = DaftRouter.SeriesI64("y", new long[]{10,20,30,40,50});
System.out.println(java.util.Arrays.toString(x.Binary(y, "+").ToI64Array())); // [11,22,33,44,55]
IDaftRecordBatch b = DaftRouter.Batch(x, y);
IDaftRecordBatch f = b.Filter(DaftRouter.Col("x").Binary(DaftRouter.LitI64(2), ">")); // x=[3,4,5]
byte[] ipc = b.ToIpcBytes();                                  // Arrow IPC
IDaftRecordBatch rt = b.IpcRoundTrip();                       // parity checked
IDaftMicroPartition m = DaftRouter.Micro(b);
DaftRouter.SetDefaultBackend(DaftRouter.Backend.REPLICA);     // pure-Java leg, same API
```

## 2. Selecting the backend
| API | TRANSPILED | REPLICA |
|---|---|---|
| Series | `TranspiledSeries` (JNI → Rust Daft) | `ReplicaSeries` (pure Java) |
| RecordBatch | `TranspiledRecordBatch` | `ReplicaRecordBatch` (own IPC wire format) |
| Expr | `TranspiledExpr` (native DSL) | `ReplicaExpr` (sealed tree) |
| MicroPartition | `TranspiledMicroPartition` | `ReplicaMicroPartition` |
Cross-backend binary ops require `DaftRouter.ConvertSeries/ConvertBatch` first.

## 3. Multimodal fusion (HF stack)
```java
Path dir = DaftFusion.ResolveQwenDir();               // $QWEN_MODEL_DIR → local → HF-Hub
Tokenizer tok = DaftFusion.LoadTokenizer(dir);        // org.bytedeco.tokenizers
var tb = DaftFusion.TokenizeTexts(tok, texts);        // → Daft batch (lengths/starts/first_token_id)
var audit = DaftFusion.AuditSafetensors(dir.resolve("model.safetensors")); // 311 tensors → Daft table
Tensor emb = DaftFusion.LoadTensor(file, "model.embed_tokens.weight");     // BF16 safetensors → torch
Tensor seq = DaftFusion.EmbeddingLookup(emb, ids);    // index_select
IDaftSeries row = DaftFusion.TensorToSeriesF64(seq.select(0,0), "emb0");     // torch → Daft
```

## 4. The 10 stress examples (`java-examples`, Rust twins in `rust-examples/`)
Ex01 SFT packing · Ex02 SafeTensors audit · Ex03 cosine vector search · Ex04 time-series group-by/rolling · Ex05 hash join + skew · Ex06 IPC + MicroPartition concat · Ex07 nested expression engine · Ex08 tokenizer vocab/n-gram · Ex09 PyTorch embedding forward (Daft↔Torch mean parity) · Ex10 hash-shuffle/skew merge. Run: `scripts/run-examples.sh [TRANSPILED|REPLICA|ALL]` (default TRANSPILED) or `java ... org.bytedeco.daft.examples.AllExamples`.

## 5. Packaging
`scripts/build-native.sh` rebuilds `native/lib/libdaft_core_jni.so` from `native/shims/core` (Rust `nightly-2026-05-27`, pinned `Cargo.lock`) + `native/jni/daft_core_jni.cpp`; `scripts/package.sh` runs it, builds per-crate `.so`s (`tools/build_all_subcrates.sh`, 77 crates), `mvn package`, and writes `dist/daft-java-0.3.0-dev0.tar.gz`. All `.so`s are tracked with Git LFS (`.gitattributes`).

## 6. Known upstream quirks worked around
- PyTorch 2.16 CPU classifier jar ships no `libjnitorch` — use the `linux-x86_64-gpu` classifier jar (contains `libjnitorch.so`) plus `openblas`; wired in `daft/pom.xml`.
- `SafeTensors$SafeOpen.getTensor` throws `ClassCastException ([B→[Object])` for BF16 on this build — `DaftFusion.LoadTensor` uses `deserialize + TensorView.toTorchTensor()` instead.
- Rust must be `nightly-2026-05-27` (`daft-minhash` uses `#![feature(portable_simd)]`).
