package org.bytedeco.daft.replica;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.bytedeco.daft.api.*;
/** Pure-Java replica of daft-recordbatch RecordBatch. IPC = replica wire format (not Arrow). */
public final class ReplicaRecordBatch implements IDaftRecordBatch {
    private final List<ReplicaSeries> cols; private boolean closed=false;
    public ReplicaRecordBatch(List<? extends IDaftSeries> cols){
        this.cols=new ArrayList<>();
        int len=-1;
        for(IDaftSeries s:cols){ if(!(s instanceof ReplicaSeries r)) throw new IllegalArgumentException("ReplicaRecordBatch requires ReplicaSeries, got "+s.getClass().getSimpleName()); if(len<0)len=r.Len(); else if(r.Len()!=len) throw new IllegalArgumentException("column length mismatch"); this.cols.add(r); }
        if(this.cols.isEmpty()) throw new IllegalArgumentException("no columns");
    }
    public static ReplicaRecordBatch Of(IDaftSeries... cols){ return new ReplicaRecordBatch(List.of(cols)); }
    public List<ReplicaSeries> Columns(){ return List.copyOf(cols); }
    static ReplicaSeries rep(IDaftSeries s){ if(s instanceof ReplicaSeries r) return r; throw new IllegalArgumentException("requires ReplicaSeries"); }
    static IDaftSeries sliceSeries(ReplicaSeries s,int a,int b){ Object[] d=s.RawData(); return new ReplicaSeries(s.Name(),s.Dtype(),Arrays.copyOfRange(d,Math.max(0,a),Math.min(b,d.length))); }
    @Override public int Len(){ return cols.get(0).Len(); }
    @Override public int NumColumns(){ return cols.size(); }
    @Override public String SchemaJson(){ StringBuilder sb=new StringBuilder(); for(ReplicaSeries c:cols){ if(sb.length()>0)sb.append(","); sb.append(c.Name()).append(":").append(c.Dtype()); } return sb.toString(); }
    @Override public IDaftSchema Schema(){ return new DaftSchema(SchemaJson()); }
    @Override public IDaftSeries Column(int i){ return cols.get(i); }
    @Override public IDaftSeries ColumnByName(String n){ for(ReplicaSeries c:cols) if(c.Name().equals(n)) return c; throw new IllegalArgumentException("no column "+n+" in "+SchemaJson()); }
    @Override public IDaftRecordBatch Head(int n){ List<IDaftSeries> out=new ArrayList<>(); for(ReplicaSeries c:cols) out.add(sliceSeries(c,0,Math.min(n,Len()))); return new ReplicaRecordBatch(out); }
    @Override public IDaftRecordBatch Slice(int a,int b){ List<IDaftSeries> out=new ArrayList<>(); for(ReplicaSeries c:cols) out.add(sliceSeries(c,a,b)); return new ReplicaRecordBatch(out); }
    @Override public IDaftRecordBatch Take(long[] idx){ List<IDaftSeries> out=new ArrayList<>(); for(ReplicaSeries c:cols) out.add(c.Take(idx)); return new ReplicaRecordBatch(out); }
    @Override public IDaftRecordBatch Concat(IDaftRecordBatch o){ if(!(o instanceof ReplicaRecordBatch r)) throw new IllegalArgumentException("replica concat requires ReplicaRecordBatch"); if(NumColumns()!=r.NumColumns()) throw new IllegalArgumentException("column count mismatch"); List<IDaftSeries> out=new ArrayList<>(); for(int i=0;i<cols.size();i++) out.add(cols.get(i).Concat(r.cols.get(i))); return new ReplicaRecordBatch(out); }
    @Override public IDaftSeries Eval(IDaftExpr e){ return e.EvaluateOn(this); }
    @Override public IDaftRecordBatch Filter(IDaftExpr e){ return MaskFilter(e.EvaluateOn(this)); }
    @Override public IDaftRecordBatch MaskFilter(IDaftSeries mask){
        int[] m=mask.ToBoolArray(); if(m.length!=Len()) throw new IllegalArgumentException("mask length "+m.length+" vs "+Len());
        long[] keep=new long[(int)Arrays.stream(m).filter(x->x!=0).count()]; int k=0; for(int i=0;i<m.length;i++) if(m[i]!=0) keep[k++]=i;
        return Take(keep);
    }
    @Override public IDaftRecordBatch Sample(int num,long seed){
        Integer[] idx=new Integer[Len()]; for(int i=0;i<Len();i++)idx[i]=i;
        Collections.shuffle(Arrays.asList(idx),new Random(seed));
        long[] take=new long[Math.min(num,Len())]; for(int i=0;i<take.length;i++)take[i]=idx[i];
        Arrays.sort(take); return Take(take);
    }
    @Override public long SizeBytes(){ long s=0; for(ReplicaSeries c:cols){ for(Object v:c.RawData()) s+= v instanceof String str? str.getBytes(StandardCharsets.UTF_8).length+4 : 8; } return s; }
    @Override public byte[] ToIpcBytes(){
        try{ ByteArrayOutputStream bos=new ByteArrayOutputStream(); DataOutputStream d=new DataOutputStream(bos);
            d.writeInt(cols.size());
            for(ReplicaSeries c:cols){ d.writeUTF(c.Name()); d.writeUTF(c.Dtype().NativeName()); d.writeInt(c.Len());
                switch(c.Dtype()){ case Int64,UInt64 -> { for(long v:c.ToI64Array()) d.writeLong(v); } case Float64 -> { for(double v:c.ToF64Array()) d.writeDouble(v); } case Boolean -> { for(int v:c.ToBoolArray()) d.writeInt(v); } case Utf8 -> { for(String v:c.ToUtf8List()) d.writeUTF(v); } default -> { for(Object v:c.RawData()) d.writeUTF(String.valueOf(v)); } } }
            d.flush(); return bos.toByteArray();
        }catch(IOException e){ throw new UncheckedIOException(e); }
    }
    public static ReplicaRecordBatch FromIpcBytes(byte[] data){
        try{ DataInputStream d=new DataInputStream(new ByteArrayInputStream(data)); int nc=d.readInt(); List<IDaftSeries> out=new ArrayList<>();
            for(int c=0;c<nc;c++){ String name=d.readUTF(); DaftDataType dt=DaftDataType.Parse(d.readUTF()); int len=d.readInt();
                switch(dt){ case Int64,UInt64 -> { long[] a=new long[len]; for(int i=0;i<len;i++)a[i]=d.readLong(); out.add(dt==DaftDataType.UInt64?ReplicaSeries.OfU64(name,a):ReplicaSeries.OfI64(name,a)); }
                    case Float64 -> { double[] a=new double[len]; for(int i=0;i<len;i++)a[i]=d.readDouble(); out.add(ReplicaSeries.OfF64(name,a)); }
                    case Boolean -> { boolean[] a=new boolean[len]; for(int i=0;i<len;i++)a[i]=d.readInt()!=0; out.add(ReplicaSeries.OfBool(name,a)); }
                    case Utf8 -> { String[] a=new String[len]; for(int i=0;i<len;i++)a[i]=d.readUTF(); out.add(ReplicaSeries.OfUtf8(name,a)); }
                    default -> throw new IllegalStateException("replica IPC dtype "+dt); } }
            return new ReplicaRecordBatch(out);
        }catch(IOException e){ throw new UncheckedIOException(e); }
    }
    @Override public IDaftRecordBatch IpcRoundTrip(){ return FromIpcBytes(ToIpcBytes()); }
    @Override public void Close(){ closed=true; }
    @Override public String toString(){ return "ReplicaRecordBatch(schema="+SchemaJson()+",len="+Len()+")"; }
}
