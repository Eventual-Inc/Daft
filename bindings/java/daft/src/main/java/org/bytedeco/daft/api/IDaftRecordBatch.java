package org.bytedeco.daft.api;
/** Transpiled from daft-recordbatch RecordBatch. */
public interface IDaftRecordBatch extends AutoCloseable {
    int Len();
    int NumColumns();
    String SchemaJson();
    IDaftSchema Schema();
    IDaftSeries Column(int index);
    IDaftSeries ColumnByName(String name);
    IDaftRecordBatch Head(int n);
    IDaftRecordBatch Slice(int start, int end);
    IDaftRecordBatch Take(long[] indices);
    IDaftRecordBatch Concat(IDaftRecordBatch other);
    IDaftSeries Eval(IDaftExpr expr);
    IDaftRecordBatch Filter(IDaftExpr expr);
    IDaftRecordBatch MaskFilter(IDaftSeries mask);
    IDaftRecordBatch Sample(int num, long seed);
    long SizeBytes();
    byte[] ToIpcBytes();
    IDaftRecordBatch IpcRoundTrip();
    @Override default void close(){ Close(); }
    void Close();
}
