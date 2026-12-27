package org.bytedeco.daft.generated;

/** JNI declarations mirroring nb_daft_core C ABI (daft-core/schema/dsl/recordbatch/micropartition). */
public final class NativeDaftCoreJNI {
    static {
        loadNative();
    }
    private static void loadNative() {
        String p = System.getProperty("daft.native", "");
        if (p.isEmpty()) p = System.getenv().getOrDefault("DAFT_NATIVE_LIB", "");
        if (!p.isEmpty()) { System.load(p); return; }
        try { System.loadLibrary("daft_core_jni"); return; } catch (UnsatisfiedLinkError e) { /* fall through to search */ }
        // Search upward from cwd for bindings/java/native/lib/libdaft_core_jni.so (repo layout) or native/lib/... (standalone)
        java.io.File dir = new java.io.File("").getAbsoluteFile();
        for (int i = 0; i < 8 && dir != null; i++, dir = dir.getParentFile()) {
            String[] rel = {"bindings/java/native/lib/libdaft_core_jni.so", "native/lib/libdaft_core_jni.so",
                            "daft-java/native/lib/libdaft_core_jni.so", "java/native/lib/libdaft_core_jni.so"};
            for (String r : rel) {
                java.io.File f = new java.io.File(dir, r);
                if (f.isFile()) { System.load(f.getAbsolutePath()); return; }
            }
        }
        // Last resort: let it fail with the standard library-path message
        System.loadLibrary("daft_core_jni");
    }
    private NativeDaftCoreJNI() {}
    public static native String NbVersion();
    public static native String NbLastError();
    public static native void NbFreeString(long p);
    public static native String NbCoreProbe();
    public static native long SeriesNewI64(String name, long[] data);
    public static native long SeriesNewU64(String name, long[] data);
    public static native long SeriesNewF64(String name, double[] data);
    public static native long SeriesNewBool(String name, int[] data);
    public static native long SeriesNewUtf8(String name, String joined);
    public static native void SeriesDelete(long p);
    public static native int SeriesLen(long p);
    public static native String SeriesName(long p);
    public static native String SeriesDtype(long p);
    public static native long SeriesRename(long p, String name);
    public static native long SeriesCast(long p, String dtype);
    public static native long SeriesUtf8LengthBytes(long p);
    public static native int SeriesI64Copy(long p, long[] out);
    public static native int SeriesU64Copy(long p, long[] out);
    public static native int SeriesF64Copy(long p, double[] out);
    public static native int SeriesBoolCopy(long p, int[] out);
    public static native String SeriesUtf8Join(long p);
    public static native int SeriesFirstI64(long p, long[] out);
    public static native int SeriesFirstF64(long p, double[] out);
    public static native long SeriesSum(long p);
    public static native long SeriesMean(long p);
    public static native long SeriesMin(long p);
    public static native long SeriesMax(long p);
    public static native long SeriesCount(long p);
    public static native long SeriesBinary(long p, long q, String op);
    public static native int SeriesArgsort(long p, int descending, int nullsFirst, long[] out);
    public static native long SeriesTake(long p, long[] idx);
    public static native long SeriesConcat(long p, long q);
    public static native long ExprCol(String name);
    public static native long ExprLitI64(long v);
    public static native long ExprLitF64(double v);
    public static native long ExprLitUtf8(String s);
    public static native long ExprLitBool(int v);
    public static native long ExprBinary(long left, String op, long right);
    public static native long ExprAlias(long p, String name);
    public static native long ExprUtf8LengthBytes(long p);
    public static native String ExprToString(long p);
    public static native void ExprDelete(long p);
    public static native long BatchFromSeries(long[] cols);
    public static native void BatchDelete(long p);
    public static native int BatchLen(long p);
    public static native int BatchNumColumns(long p);
    public static native String BatchSchemaJson(long p);
    public static native long BatchColumn(long p, int idx);
    public static native long BatchHead(long p, int n);
    public static native long BatchSlice(long p, int start, int end);
    public static native long BatchTake(long p, long[] idx);
    public static native long BatchConcat(long p, long q);
    public static native long BatchEval(long p, long expr);
    public static native long BatchFilter(long p, long expr);
    public static native long BatchMaskFilter(long p, long mask);
    public static native long BatchSample(long p, int num, long seed);
    public static native long BatchSizeBytes(long p);
    public static native byte[] BatchToIpc(long p);
    public static native long BatchFromIpc(byte[] data);
    public static native long BatchReadCsv(String path);
    public static native long MicroFromBatch(long batch);
    public static native void MicroDelete(long p);
    public static native int MicroLen(long p);
    public static native int MicroNumBatches(long p);
    public static native String MicroSchemaJson(long p);
    public static native long MicroBatch(long p, int idx);
    public static native long MicroConcatOrGet(long p);
    public static native long MicroReadCsv(String path);
    public static String LastError() { try { return NbLastError(); } catch (Throwable t) { return t.toString(); } }
    public static void Check(long p, String what) { if (p == 0) throw new IllegalStateException(what + ": " + LastError()); }
}
