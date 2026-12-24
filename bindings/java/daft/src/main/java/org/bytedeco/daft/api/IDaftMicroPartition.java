package org.bytedeco.daft.api;
/** Transpiled from daft-micropartition MicroPartition. */
public interface IDaftMicroPartition extends AutoCloseable {
    int Len();
    int NumBatches();
    String SchemaJson();
    IDaftSchema Schema();
    IDaftRecordBatch Batch(int index);
    IDaftRecordBatch ConcatOrGet();
    @Override default void close(){ Close(); }
    void Close();
}
