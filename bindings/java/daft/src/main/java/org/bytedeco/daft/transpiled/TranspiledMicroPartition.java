package org.bytedeco.daft.transpiled;
import org.bytedeco.daft.api.*;
import org.bytedeco.daft.generated.NativeDaftCoreJNI;
/** Transpiled daft-micropartition MicroPartition backed by native. */
public final class TranspiledMicroPartition implements IDaftMicroPartition {
    final long ptr; private boolean closed=false;
    public TranspiledMicroPartition(long ptr){ this.ptr=ptr; NativeDaftCoreJNI.Check(ptr,"TranspiledMicroPartition"); }
    public long Handle(){ return ptr; }
    public static TranspiledMicroPartition FromBatch(TranspiledRecordBatch b){ return new TranspiledMicroPartition(NativeDaftCoreJNI.MicroFromBatch(b.Handle())); }
    public static TranspiledMicroPartition FromBatch(IDaftRecordBatch b){ if(!(b instanceof TranspiledRecordBatch t)) throw new IllegalArgumentException("requires TranspiledRecordBatch"); return FromBatch(t); }
    public static TranspiledMicroPartition ReadCsv(String p){ return new TranspiledMicroPartition(NativeDaftCoreJNI.MicroReadCsv(p)); }
    private void Ensure(){ if(closed||ptr==0) throw new IllegalStateException("closed micro"); }
    @Override public int Len(){ Ensure(); return NativeDaftCoreJNI.MicroLen(ptr); }
    @Override public int NumBatches(){ Ensure(); return NativeDaftCoreJNI.MicroNumBatches(ptr); }
    @Override public String SchemaJson(){ Ensure(); return NativeDaftCoreJNI.MicroSchemaJson(ptr); }
    @Override public IDaftSchema Schema(){ return new DaftSchema(SchemaJson()); }
    @Override public IDaftRecordBatch Batch(int i){ Ensure(); return new TranspiledRecordBatch(NativeDaftCoreJNI.MicroBatch(ptr,i)); }
    @Override public IDaftRecordBatch ConcatOrGet(){ Ensure(); long p=NativeDaftCoreJNI.MicroConcatOrGet(ptr); NativeDaftCoreJNI.Check(p,"MicroConcatOrGet"); return new TranspiledRecordBatch(p); }
    @Override public void Close(){ if(!closed&&ptr!=0){ NativeDaftCoreJNI.MicroDelete(ptr); closed=true; } }
    @Override public String toString(){ try{ return "TranspiledMicroPartition(schema="+SchemaJson()+",len="+Len()+",batches="+NumBatches()+")"; }catch(Exception e){ return "TranspiledMicroPartition(closed)"; } }
}
