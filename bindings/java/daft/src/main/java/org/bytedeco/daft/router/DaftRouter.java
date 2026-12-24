package org.bytedeco.daft.router;
import java.util.*;
import org.bytedeco.daft.api.*;
import org.bytedeco.daft.replica.*;
import org.bytedeco.daft.transpiled.*;
/**
 * 一条腿走路路由器：默认 TRANSPILED（Rust Daft via JNI），可切 REPLICA（纯 Java 复刻）。
 * 静态工厂直接产出对应后端的 IDaft* 实现。
 */
public final class DaftRouter {
    public enum Backend { TRANSPILED, REPLICA }
    private static volatile Backend defaultBackend = Backend.TRANSPILED;
    private DaftRouter(){}
    public static Backend GetDefaultBackend(){ return defaultBackend; }
    public static void SetDefaultBackend(Backend b){ defaultBackend = Objects.requireNonNull(b); }
    public static Backend DefaultBackend(){ return defaultBackend; }
    public static void SetBackend(Backend b){ SetDefaultBackend(b); }

    public static IDaftSeries SeriesI64(String name, long[] v){ return defaultBackend==Backend.TRANSPILED ? TranspiledSeries.OfI64(name,v) : ReplicaSeries.OfI64(name,v); }
    public static IDaftSeries SeriesU64(String name, long[] v){ return defaultBackend==Backend.TRANSPILED ? TranspiledSeries.OfU64(name,v) : ReplicaSeries.OfU64(name,v); }
    public static IDaftSeries SeriesF64(String name, double[] v){ return defaultBackend==Backend.TRANSPILED ? TranspiledSeries.OfF64(name,v) : ReplicaSeries.OfF64(name,v); }
    public static IDaftSeries SeriesBool(String name, boolean[] v){ return defaultBackend==Backend.TRANSPILED ? TranspiledSeries.OfBool(name,v) : ReplicaSeries.OfBool(name,v); }
    public static IDaftSeries SeriesUtf8(String name, List<String> v){ return defaultBackend==Backend.TRANSPILED ? TranspiledSeries.OfUtf8(name,v) : ReplicaSeries.OfUtf8(name,v); }
    public static IDaftSeries SeriesUtf8(String name, String[] v){ return SeriesUtf8(name,List.of(v)); }

    public static IDaftRecordBatch Batch(IDaftSeries... cols){
        if(defaultBackend==Backend.TRANSPILED) return TranspiledRecordBatch.Of(cols);
        return ReplicaRecordBatch.Of(cols);
    }
    public static IDaftRecordBatch Batch(List<IDaftSeries> cols){ return Batch(cols.toArray(IDaftSeries[]::new)); }
    public static IDaftMicroPartition Micro(IDaftRecordBatch b){
        if(defaultBackend==Backend.TRANSPILED){ if(!(b instanceof TranspiledRecordBatch t)) throw new IllegalArgumentException("TRANSPILED micro requires TranspiledRecordBatch"); return TranspiledMicroPartition.FromBatch(t); }
        if(!(b instanceof ReplicaRecordBatch r)) throw new IllegalArgumentException("REPLICA micro requires ReplicaRecordBatch"); return ReplicaMicroPartition.FromBatch(r);
    }
    public static IDaftExpr Col(String name){ return defaultBackend==Backend.TRANSPILED ? TranspiledExpr.Col(name) : ReplicaExpr.ColOf(name); }
    public static IDaftExpr LitI64(long v){ return defaultBackend==Backend.TRANSPILED ? TranspiledExpr.LitI64(v) : ReplicaExpr.LitI64(v); }
    public static IDaftExpr LitF64(double v){ return defaultBackend==Backend.TRANSPILED ? TranspiledExpr.LitF64(v) : ReplicaExpr.LitF64(v); }
    public static IDaftExpr LitUtf8(String v){ return defaultBackend==Backend.TRANSPILED ? TranspiledExpr.LitUtf8(v) : ReplicaExpr.LitUtf8(v); }
    public static IDaftExpr LitBool(boolean v){ return defaultBackend==Backend.TRANSPILED ? TranspiledExpr.LitBool(v) : ReplicaExpr.LitBool(v); }

    /** Convert any series to the default backend (via numeric/utf8 copy-out; bools via int[]). */
    public static IDaftSeries ConvertSeries(IDaftSeries s){
        boolean transpiled = defaultBackend==Backend.TRANSPILED;
        if(transpiled && s instanceof TranspiledSeries) return s;
        if(!transpiled && s instanceof ReplicaSeries) return s;
        return switch(s.Dtype()){
            case Int64 -> SeriesI64(s.Name(), s.ToI64Array());
            case UInt64 -> SeriesU64(s.Name(), s.ToU64Array());
            case Float64 -> SeriesF64(s.Name(), s.ToF64Array());
            case Boolean -> { int[] a=s.ToBoolArray(); boolean[] b=new boolean[a.length]; for(int i=0;i<a.length;i++)b[i]=a[i]!=0; yield SeriesBool(s.Name(),b); }
            case Utf8 -> SeriesUtf8(s.Name(), s.ToUtf8List());
            default -> throw new IllegalArgumentException("convert unsupported dtype "+s.Dtype());
        };
    }
    public static IDaftRecordBatch ConvertBatch(IDaftRecordBatch b){
        List<IDaftSeries> cols=new ArrayList<>();
        for(int i=0;i<b.NumColumns();i++) cols.add(ConvertSeries(b.Column(i)));
        return Batch(cols);
    }
    public static IDaftSeries SeriesOfBackend(Backend backend, String name, long[] i64, double[] f64, List<String> utf8, boolean[] bool){
        Backend old=defaultBackend; try{ defaultBackend=backend;
            if(i64!=null) return SeriesI64(name,i64);
            if(f64!=null) return SeriesF64(name,f64);
            if(utf8!=null) return SeriesUtf8(name,utf8);
            return SeriesBool(name,bool);
        } finally { defaultBackend=old; }
    }
}
