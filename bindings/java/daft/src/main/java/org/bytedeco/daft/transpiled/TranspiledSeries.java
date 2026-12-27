package org.bytedeco.daft.transpiled;
import java.util.*;
import org.bytedeco.daft.api.*;
import org.bytedeco.daft.generated.NativeDaftCoreJNI;
/** Transpiled daft-core Series backed by libdaft_core_jni.so / nb_daft_core Rust. */
public final class TranspiledSeries implements IDaftSeries {
    final long ptr;
    private boolean closed=false;
    public TranspiledSeries(long ptr){ this.ptr=ptr; NativeDaftCoreJNI.Check(ptr,"TranspiledSeries"); }
    public long Handle(){ return ptr; }
    public static TranspiledSeries OfI64(String name, long[] v){ return new TranspiledSeries(NativeDaftCoreJNI.SeriesNewI64(name,v)); }
    public static TranspiledSeries OfU64(String name, long[] v){ return new TranspiledSeries(NativeDaftCoreJNI.SeriesNewU64(name,v)); }
    public static TranspiledSeries OfF64(String name, double[] v){ return new TranspiledSeries(NativeDaftCoreJNI.SeriesNewF64(name,v)); }
    public static TranspiledSeries OfBool(String name, boolean[] v){ int[] a=new int[v.length]; for(int i=0;i<v.length;i++) a[i]=v[i]?1:0; return new TranspiledSeries(NativeDaftCoreJNI.SeriesNewBool(name,a)); }
    public static TranspiledSeries OfUtf8(String name, List<String> v){ return new TranspiledSeries(NativeDaftCoreJNI.SeriesNewUtf8(name,String.join("\u001f",v))); }
    public static TranspiledSeries OfUtf8(String name, String[] v){ return OfUtf8(name,List.of(v)); }
    private void Ensure(){ if(closed||ptr==0) throw new IllegalStateException("closed series"); }
    @Override public String Name(){ Ensure(); return NativeDaftCoreJNI.SeriesName(ptr); }
    @Override public DaftDataType Dtype(){ Ensure(); return DaftDataType.Parse(NativeDaftCoreJNI.SeriesDtype(ptr)); }
    @Override public int Len(){ Ensure(); return NativeDaftCoreJNI.SeriesLen(ptr); }
    @Override public IDaftSeries Rename(String n){ Ensure(); return new TranspiledSeries(NativeDaftCoreJNI.SeriesRename(ptr,n)); }
    @Override public IDaftSeries Cast(DaftDataType d){ Ensure(); return new TranspiledSeries(NativeDaftCoreJNI.SeriesCast(ptr,d.NativeName())); }
    @Override public IDaftSeries Utf8LengthBytes(){ Ensure(); return new TranspiledSeries(NativeDaftCoreJNI.SeriesUtf8LengthBytes(ptr)); }
    @Override public long[] ToI64Array(){
        Ensure();
        DaftDataType dt=Dtype();
        TranspiledSeries src = (dt==DaftDataType.Int64 || dt==DaftDataType.UInt64 || dt==DaftDataType.Int32
            || dt==DaftDataType.UInt32 || dt==DaftDataType.Int16 || dt==DaftDataType.UInt16
            || dt==DaftDataType.Int8 || dt==DaftDataType.UInt8) ? this : (TranspiledSeries)Cast(DaftDataType.Int64);
        long[] a=new long[Len()]; int n;
        if(dt==DaftDataType.UInt64){
            long[] u=new long[Len()]; n=NativeDaftCoreJNI.SeriesU64Copy(src.ptr,u);
            for(int i=0;i<n;i++) a[i]=u[i];
        } else {
            n=NativeDaftCoreJNI.SeriesI64Copy(src.ptr,a);
        }
        return Arrays.copyOf(a,Math.max(0,n));
    }
    @Override public long[] ToU64Array(){ Ensure(); long[] a=new long[Len()]; int n=NativeDaftCoreJNI.SeriesU64Copy(ptr,a); return Arrays.copyOf(a,Math.max(0,n)); }
    @Override public double[] ToF64Array(){ Ensure(); double[] a=new double[Len()]; int n=NativeDaftCoreJNI.SeriesF64Copy(ptr,a); return Arrays.copyOf(a,Math.max(0,n)); }
    @Override public int[] ToBoolArray(){ Ensure(); int[] a=new int[Len()]; int n=NativeDaftCoreJNI.SeriesBoolCopy(ptr,a); return Arrays.copyOf(a,Math.max(0,n)); }
    @Override public List<String> ToUtf8List(){ Ensure(); String j=NativeDaftCoreJNI.SeriesUtf8Join(ptr); if(j==null||j.isEmpty()) return List.of(); return new ArrayList<>(Arrays.asList(j.split("\u001f",-1))); }
    @Override public String Utf8Join(){
        Ensure();
        if(Dtype()!=DaftDataType.Utf8) throw new IllegalStateException("Utf8Join requires Utf8 series, got "+Dtype());
        return NativeDaftCoreJNI.SeriesUtf8Join(ptr);
    }
    @Override public long FirstI64(){ Ensure(); long[] a=new long[1]; int r=NativeDaftCoreJNI.SeriesFirstI64(ptr,a); if(r!=0) throw new IllegalStateException("first_i64: "+NativeDaftCoreJNI.LastError()); return a[0]; }
    @Override public double FirstF64(){ Ensure(); double[] a=new double[1]; int r=NativeDaftCoreJNI.SeriesFirstF64(ptr,a); if(r!=0) throw new IllegalStateException("first_f64: "+NativeDaftCoreJNI.LastError()); return a[0]; }
    @Override public IDaftSeries Sum(){ Ensure(); return new TranspiledSeries(NativeDaftCoreJNI.SeriesSum(ptr)); }
    @Override public IDaftSeries Mean(){ Ensure(); return new TranspiledSeries(NativeDaftCoreJNI.SeriesMean(ptr)); }
    @Override public IDaftSeries Min(){ Ensure(); return new TranspiledSeries(NativeDaftCoreJNI.SeriesMin(ptr)); }
    @Override public IDaftSeries Max(){ Ensure(); return new TranspiledSeries(NativeDaftCoreJNI.SeriesMax(ptr)); }
    @Override public IDaftSeries Count(){ Ensure(); return new TranspiledSeries(NativeDaftCoreJNI.SeriesCount(ptr)); }
    @Override public IDaftSeries Binary(IDaftSeries o,String op){
        Ensure();
        if(!(o instanceof TranspiledSeries t)) throw new IllegalArgumentException("transpiled binary requires TranspiledSeries, got "+o.getClass().getSimpleName()+"; use DaftRouter conversion or REPLICA backend");
        return new TranspiledSeries(NativeDaftCoreJNI.SeriesBinary(ptr,t.ptr,op));
    }
    @Override public long[] Argsort(boolean desc, boolean nf){ Ensure(); long[] a=new long[Len()]; int n=NativeDaftCoreJNI.SeriesArgsort(ptr,desc?1:0,nf?1:0,a); return Arrays.copyOf(a,Math.max(0,n)); }
    @Override public IDaftSeries Take(long[] idx){ Ensure(); return new TranspiledSeries(NativeDaftCoreJNI.SeriesTake(ptr,idx)); }
    @Override public IDaftSeries Concat(IDaftSeries o){ Ensure(); if(!(o instanceof TranspiledSeries t)) throw new IllegalArgumentException("concat requires TranspiledSeries"); return new TranspiledSeries(NativeDaftCoreJNI.SeriesConcat(ptr,t.ptr)); }
    @Override public void Close(){ if(!closed&&ptr!=0){ NativeDaftCoreJNI.SeriesDelete(ptr); closed=true; } }
    @Override public String toString(){ try{ return "TranspiledSeries("+Name()+":"+Dtype()+",len="+Len()+")"; }catch(Exception e){ return "TranspiledSeries(closed)"; } }
}
