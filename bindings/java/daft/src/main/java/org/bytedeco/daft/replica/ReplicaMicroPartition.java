package org.bytedeco.daft.replica;
import java.util.*;
import org.bytedeco.daft.api.*;
/** Pure-Java replica of daft-micropartition MicroPartition. */
public final class ReplicaMicroPartition implements IDaftMicroPartition {
    private final List<ReplicaRecordBatch> batches; private boolean closed=false;
    public ReplicaMicroPartition(List<ReplicaRecordBatch> batches){ if(batches.isEmpty()) throw new IllegalArgumentException("no batches"); this.batches=List.copyOf(batches); }
    public static ReplicaMicroPartition FromBatch(ReplicaRecordBatch b){ return new ReplicaMicroPartition(List.of(b)); }
    public static ReplicaMicroPartition FromBatches(List<ReplicaRecordBatch> bs){ return new ReplicaMicroPartition(bs); }
    @Override public int Len(){ int s=0; for(var b:batches)s+=b.Len(); return s; }
    @Override public int NumBatches(){ return batches.size(); }
    @Override public String SchemaJson(){ return batches.get(0).SchemaJson(); }
    @Override public IDaftSchema Schema(){ return batches.get(0).Schema(); }
    @Override public IDaftRecordBatch Batch(int i){ return batches.get(i); }
    @Override public IDaftRecordBatch ConcatOrGet(){ IDaftRecordBatch acc=batches.get(0); for(int i=1;i<batches.size();i++) acc=acc.Concat(batches.get(i)); return acc; }
    @Override public void Close(){ closed=true; }
    @Override public String toString(){ return "ReplicaMicroPartition(schema="+SchemaJson()+",len="+Len()+",batches="+NumBatches()+")"; }
}
