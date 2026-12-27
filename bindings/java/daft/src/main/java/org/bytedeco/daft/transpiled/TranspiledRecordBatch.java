package org.bytedeco.daft.transpiled;
import java.util.*;
import org.bytedeco.daft.api.*;
import org.bytedeco.daft.generated.NativeDaftCoreJNI;
/** Transpiled daft-recordbatch RecordBatch backed by native. */
public final class TranspiledRecordBatch implements IDaftRecordBatch {
    final long ptr; private boolean closed=false;
    public TranspiledRecordBatch(long ptr){ this.ptr=ptr; NativeDaftCoreJNI.Check(ptr,"TranspiledRecordBatch"); }
    public long Handle(){ return ptr; }
    public static TranspiledRecordBatch Of(IDaftSeries... cols){
        long[] ps=new long[cols.length];
        for(int i=0;i<cols.length;i++){ if(!(cols[i] instanceof TranspiledSeries t)) throw new IllegalArgumentException("Of requires TranspiledSeries col "+i); ps[i]=t.Handle(); }
        return new TranspiledRecordBatch(NativeDaftCoreJNI.BatchFromSeries(ps));
    }
    public static TranspiledRecordBatch Of(List<IDaftSeries> cols){ return Of(cols.toArray(IDaftSeries[]::new)); }
    public static TranspiledRecordBatch FromIpc(byte[] data){ return new TranspiledRecordBatch(NativeDaftCoreJNI.BatchFromIpc(data)); }
    public static TranspiledRecordBatch ReadCsv(String path){ return new TranspiledRecordBatch(NativeDaftCoreJNI.BatchReadCsv(path)); }
    private void Ensure(){ if(closed||ptr==0) throw new IllegalStateException("closed batch"); }
    static long ExprPtr(IDaftExpr e){ if(!(e instanceof TranspiledExpr t)) throw new IllegalArgumentException("requires TranspiledExpr, got "+e.getClass().getSimpleName()); return t.NativeHandle(); }
    static long SeriesPtr(IDaftSeries s){ if(!(s instanceof TranspiledSeries t)) throw new IllegalArgumentException("requires TranspiledSeries"); return t.Handle(); }
    @Override public int Len(){ Ensure(); return NativeDaftCoreJNI.BatchLen(ptr); }
    @Override public int NumColumns(){ Ensure(); return NativeDaftCoreJNI.BatchNumColumns(ptr); }
    @Override public String SchemaJson(){ Ensure(); return NativeDaftCoreJNI.BatchSchemaJson(ptr); }
    @Override public IDaftSchema Schema(){ return new DaftSchema(SchemaJson()); }
    @Override public IDaftSeries Column(int i){ Ensure(); return new TranspiledSeries(NativeDaftCoreJNI.BatchColumn(ptr,i)); }
    @Override public IDaftSeries ColumnByName(String n){ Ensure(); DaftSchema s=(DaftSchema)Schema(); for(int i=0;i<s.NumColumns();i++) if(s.Fields().get(i).Name().equals(n)) return Column(i); throw new IllegalArgumentException("no column "+n+" in "+SchemaJson()); }
    @Override public IDaftRecordBatch Head(int n){ Ensure(); return new TranspiledRecordBatch(NativeDaftCoreJNI.BatchHead(ptr,n)); }
    @Override public IDaftRecordBatch Slice(int a,int b){ Ensure(); return new TranspiledRecordBatch(NativeDaftCoreJNI.BatchSlice(ptr,a,b)); }
    @Override public IDaftRecordBatch Take(long[] idx){ Ensure(); return new TranspiledRecordBatch(NativeDaftCoreJNI.BatchTake(ptr,idx)); }
    @Override public IDaftRecordBatch Concat(IDaftRecordBatch o){ Ensure(); if(!(o instanceof TranspiledRecordBatch t)) throw new IllegalArgumentException("concat requires TranspiledRecordBatch"); return new TranspiledRecordBatch(NativeDaftCoreJNI.BatchConcat(ptr,t.ptr)); }
    @Override public IDaftSeries Eval(IDaftExpr e){ Ensure(); return new TranspiledSeries(NativeDaftCoreJNI.BatchEval(ptr,ExprPtr(e))); }
    @Override public IDaftRecordBatch Filter(IDaftExpr e){ Ensure(); return new TranspiledRecordBatch(NativeDaftCoreJNI.BatchFilter(ptr,ExprPtr(e))); }
    @Override public IDaftRecordBatch MaskFilter(IDaftSeries m){ Ensure(); return new TranspiledRecordBatch(NativeDaftCoreJNI.BatchMaskFilter(ptr,SeriesPtr(m))); }
    @Override public IDaftRecordBatch Sample(int n,long seed){ Ensure(); return new TranspiledRecordBatch(NativeDaftCoreJNI.BatchSample(ptr,n,seed)); }
    @Override public long SizeBytes(){ Ensure(); return NativeDaftCoreJNI.BatchSizeBytes(ptr); }
    @Override public byte[] ToIpcBytes(){ Ensure(); return NativeDaftCoreJNI.BatchToIpc(ptr); }
    @Override public IDaftRecordBatch IpcRoundTrip(){ return FromIpc(ToIpcBytes()); }
    @Override public void Close(){ if(!closed&&ptr!=0){ NativeDaftCoreJNI.BatchDelete(ptr); closed=true; } }
    @Override public String toString(){ try{ return "TranspiledRecordBatch(schema="+SchemaJson()+",len="+Len()+")"; }catch(Exception e){ return "TranspiledRecordBatch(closed)"; } }
}
