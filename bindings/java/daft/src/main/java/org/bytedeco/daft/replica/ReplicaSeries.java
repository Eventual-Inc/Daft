package org.bytedeco.daft.replica;
import java.util.*;
import org.bytedeco.daft.api.*;
/** Pure-Java replica of daft-core Series (no native). Values stored as boxed objects matching Dtype. */
public final class ReplicaSeries implements IDaftSeries {
    private String name; private final DaftDataType dtype; private final Object[] data; private boolean closed=false;
    public ReplicaSeries(String name, DaftDataType dtype, Object[] data){
        this.name=name; this.dtype=dtype; this.data=data==null?new Object[0]:data.clone();
        for(Object v:this.data){
            boolean ok=switch(dtype){
                case Int64,UInt64 -> v instanceof Number;
                case Float64 -> v instanceof Number;
                case Boolean -> v instanceof Boolean;
                case Utf8 -> v instanceof String;
                default -> true;
            };
            if(!ok) throw new IllegalArgumentException("value "+v+" ("+v.getClass().getSimpleName()+") not valid for "+dtype);
        }
    }
    public static ReplicaSeries OfI64(String n,long[] v){ Object[] a=new Object[v.length]; for(int i=0;i<v.length;i++)a[i]=v[i]; return new ReplicaSeries(n,DaftDataType.Int64,a); }
    public static ReplicaSeries OfU64(String n,long[] v){ return OfI64(n,v).withDtype(DaftDataType.UInt64); }
    public static ReplicaSeries OfF64(String n,double[] v){ Object[] a=new Object[v.length]; for(int i=0;i<v.length;i++)a[i]=v[i]; return new ReplicaSeries(n,DaftDataType.Float64,a); }
    public static ReplicaSeries OfBool(String n,boolean[] v){ Object[] a=new Object[v.length]; for(int i=0;i<v.length;i++)a[i]=v[i]; return new ReplicaSeries(n,DaftDataType.Boolean,a); }
    public static ReplicaSeries OfUtf8(String n,List<String> v){ return new ReplicaSeries(n,DaftDataType.Utf8,v.toArray()); }
    public static ReplicaSeries OfUtf8(String n,String[] v){ return new ReplicaSeries(n,DaftDataType.Utf8,v.clone()); }
    ReplicaSeries withDtype(DaftDataType d){ return new ReplicaSeries(name,d,data); }
    @Override public String Name(){ return name; }
    @Override public DaftDataType Dtype(){ return dtype; }
    @Override public int Len(){ return data.length; }
    @Override public IDaftSeries Rename(String n){ var r=new ReplicaSeries(n,dtype,data); return r; }
    @Override public IDaftSeries Cast(DaftDataType d){
        Object[] out=new Object[data.length];
        for(int i=0;i<data.length;i++){ Object v=data[i]; out[i]=switch(d){
            case Int64,UInt64,Int32,UInt32 -> v instanceof Boolean b ? (b?1L:0L) : v instanceof Number num ? num.longValue() : Long.parseLong(String.valueOf(v));
            case Float64,Float32 -> v instanceof Boolean b ? (b?1.0:0.0) : v instanceof Number num ? num.doubleValue() : Double.parseDouble(String.valueOf(v));
            case Boolean -> v instanceof Boolean b ? b : v instanceof Number num ? num.longValue()!=0 : Boolean.parseBoolean(String.valueOf(v));
            case Utf8 -> String.valueOf(v);
            default -> v; }; }
        return new ReplicaSeries(name,d,out);
    }
    @Override public IDaftSeries Utf8LengthBytes(){ long[] a=new long[data.length]; for(int i=0;i<data.length;i++) a[i]=data[i]==null?0:String.valueOf(data[i]).getBytes(java.nio.charset.StandardCharsets.UTF_8).length; return new ReplicaSeries(name,DaftDataType.UInt64,box(a)); }
    static Object[] box(long[] v){ Object[] a=new Object[v.length]; for(int i=0;i<v.length;i++)a[i]=v[i]; return a; }
    static Object[] boxD(double[] v){ Object[] a=new Object[v.length]; for(int i=0;i<v.length;i++)a[i]=v[i]; return a; }
    @Override public long[] ToI64Array(){ IDaftSeries s = dtype==DaftDataType.Int64?this:Cast(DaftDataType.Int64); long[] a=new long[s.Len()]; Object[] d=((ReplicaSeries)s).data; for(int i=0;i<a.length;i++)a[i]=((Number)d[i]).longValue(); return a; }
    @Override public long[] ToU64Array(){ return ToI64Array(); }
    @Override public double[] ToF64Array(){ IDaftSeries s = dtype==DaftDataType.Float64?this:Cast(DaftDataType.Float64); double[] a=new double[s.Len()]; Object[] d=((ReplicaSeries)s).data; for(int i=0;i<a.length;i++)a[i]=((Number)d[i]).doubleValue(); return a; }
    @Override public int[] ToBoolArray(){ IDaftSeries s = dtype==DaftDataType.Boolean?this:Cast(DaftDataType.Boolean); int[] a=new int[s.Len()]; Object[] d=((ReplicaSeries)s).data; for(int i=0;i<a.length;i++)a[i]=(Boolean)d[i]?1:0; return a; }
    @Override public List<String> ToUtf8List(){ List<String> out=new ArrayList<>(); for(Object v:data) out.add(v==null?null:String.valueOf(v)); return out; }
    @Override public String Utf8Join(){ return String.join("\u001f",ToUtf8List()); }
    @Override public long FirstI64(){ if(data.length==0) throw new IllegalStateException("empty series"); return ToI64Array()[0]; }
    @Override public double FirstF64(){ if(data.length==0) throw new IllegalStateException("empty series"); return ToF64Array()[0]; }
    private IDaftSeries agg(String kind){
        if(dtype==DaftDataType.Utf8||dtype==DaftDataType.Boolean) throw new IllegalStateException(kind+" unsupported for "+dtype);
        if(kind.equals("count")) return OfI64(name,new long[]{data.length});
        if(dtype==DaftDataType.Float64){ double[] a=ToF64Array(); double r=switch(kind){ case "sum"->{double s=0;for(double v:a)s+=v;yield s;} case "mean"->{double s=0;for(double v:a)s+=v;yield a.length==0?Double.NaN:s/a.length;} case "min"->{double m=Double.POSITIVE_INFINITY;for(double v:a)m=Math.min(m,v);yield m;} case "max"->{double m=Double.NEGATIVE_INFINITY;for(double v:a)m=Math.max(m,v);yield m;} default->throw new IllegalArgumentException(kind);}; return new ReplicaSeries(name,DaftDataType.Float64,boxD(new double[]{r})); }
        long[] a=ToI64Array(); long r=switch(kind){
            case "sum"->{long s=0;for(long v:a)s+=v;yield s;}
            case "mean"->{long s=0;for(long v:a)s+=v;yield a.length==0?0:s/a.length;}
            case "min"->{long m=Long.MAX_VALUE;for(long v:a)m=Math.min(m,v);yield m;}
            case "max"->{long m=Long.MIN_VALUE;for(long v:a)m=Math.max(m,v);yield m;}
            default->throw new IllegalArgumentException(kind);};
        // mean of integral in native Daft: check parity risk; examples compare with tolerance via FirstF64 for float cols mostly. For int mean native returns float; mirror that:
        if(kind.equals("mean")&&dtype!=DaftDataType.Float64){ double s=0; for(long v:a)s+=v; return new ReplicaSeries(name,DaftDataType.Float64,boxD(new double[]{a.length==0?Double.NaN:s/a.length})); }
        return OfI64(name,new long[]{r});
    }
    @Override public IDaftSeries Sum(){ return agg("sum"); }
    @Override public IDaftSeries Mean(){ return agg("mean"); }
    @Override public IDaftSeries Min(){ return agg("min"); }
    @Override public IDaftSeries Max(){ return agg("max"); }
    @Override public IDaftSeries Count(){ return agg("count"); }
    @Override public IDaftSeries Binary(IDaftSeries o,String op){
        if(!(o instanceof ReplicaSeries r)) throw new IllegalArgumentException("replica binary requires ReplicaSeries");
        if(Len()!=r.Len()) throw new IllegalArgumentException("length mismatch "+Len()+" vs "+r.Len());
        boolean cmp=op.equals("==")||op.equals("!=")||op.equals(">")||op.equals(">=")||op.equals("<")||op.equals("<=");
        if(dtype==DaftDataType.Utf8||r.dtype==DaftDataType.Utf8){
            if(!cmp) throw new IllegalStateException("utf8 arithmetic unsupported");
            boolean[] out=new boolean[Len()]; List<String> a=ToUtf8List(),b=r.ToUtf8List();
            for(int i=0;i<Len();i++){ int c=a.get(i).compareTo(b.get(i)); out[i]=switch(op){ case "=="->a.get(i).equals(b.get(i)); case "!="->!a.get(i).equals(b.get(i)); case ">"->c>0; case ">="->c>=0; case "<"->c<0; case "<="->c<=0; default->throw new IllegalArgumentException(op);}; }
            return OfBool(name,out);
        }
        if(dtype==DaftDataType.Float64||r.dtype==DaftDataType.Float64){
            double[] a=ToF64Array(),b=r.ToF64Array();
            if(cmp){ boolean[] out=new boolean[a.length]; for(int i=0;i<a.length;i++) out[i]=switch(op){ case "=="->a[i]==b[i]; case "!="->a[i]!=b[i]; case ">"->a[i]>b[i]; case ">="->a[i]>=b[i]; case "<"->a[i]<b[i]; case "<="->a[i]<=b[i]; default->throw new IllegalArgumentException(op);}; return OfBool(name,out); }
            double[] out=new double[a.length]; for(int i=0;i<a.length;i++) out[i]=switch(op){ case "+"->a[i]+b[i]; case "-"->a[i]-b[i]; case "*"->a[i]*b[i]; case "/"->a[i]/b[i]; case "%"->a[i]%b[i]; default->throw new IllegalArgumentException(op); };
            return new ReplicaSeries(name,DaftDataType.Float64,boxD(out));
        }
        if(dtype==DaftDataType.Boolean||r.dtype==DaftDataType.Boolean){
            if(!cmp) throw new IllegalStateException("bool arithmetic unsupported");
            int[] a=ToBoolArray(),b=r.ToBoolArray(); boolean[] out=new boolean[a.length];
            for(int i=0;i<a.length;i++) out[i]=switch(op){ case "=="->a[i]==b[i]; case "!="->a[i]!=b[i]; case ">"->a[i]>b[i]; case ">="->a[i]>=b[i]; case "<"->a[i]<b[i]; case "<="->a[i]<=b[i]; default->throw new IllegalArgumentException(op);};
            return OfBool(name,out);
        }
        long[] a=ToI64Array(),b=r.ToI64Array();
        if(cmp){ boolean[] out=new boolean[a.length]; for(int i=0;i<a.length;i++) out[i]=switch(op){ case "=="->a[i]==b[i]; case "!="->a[i]!=b[i]; case ">"->a[i]>b[i]; case ">="->a[i]>=b[i]; case "<"->a[i]<b[i]; case "<="->a[i]<=b[i]; default->throw new IllegalArgumentException(op);}; return OfBool(name,out); }
        long[] out=new long[a.length]; for(int i=0;i<a.length;i++) out[i]=switch(op){ case "+"->a[i]+b[i]; case "-"->a[i]-b[i]; case "*"->a[i]*b[i]; case "/"-> b[i]==0?0:a[i]/b[i]; case "%"-> b[i]==0?0:a[i]%b[i]; default->throw new IllegalArgumentException(op); };
        return new ReplicaSeries(name,dtype==DaftDataType.UInt64?DaftDataType.UInt64:DaftDataType.Int64,box(out));
    }
    @Override public long[] Argsort(boolean desc,boolean nf){
        Integer[] idx=new Integer[Len()]; for(int i=0;i<Len();i++)idx[i]=i;
        Comparator<Integer> cmp=(x,y)->{
            int c;
            if(dtype==DaftDataType.Utf8) c=ToUtf8List().get(x).compareTo(ToUtf8List().get(y));
            else if(dtype==DaftDataType.Float64){ double[] a=ToF64Array(); c=Double.compare(a[x],a[y]); }
            else if(dtype==DaftDataType.Boolean){ c=Integer.compare(ToBoolArray()[x],ToBoolArray()[y]); }
            else { long[] a=ToI64Array(); c=Long.compare(a[x],a[y]); }
            return desc?-c:c;
        };
        Arrays.sort(idx,cmp);
        long[] out=new long[idx.length]; for(int i=0;i<idx.length;i++)out[i]=idx[i]; return out;
    }
    @Override public IDaftSeries Take(long[] indices){ Object[] out=new Object[indices.length]; for(int i=0;i<indices.length;i++){ long j=indices[i]; if(j<0||j>=Len()) throw new IndexOutOfBoundsException("take "+j+" len "+Len()); out[i]=data[(int)j]; } return new ReplicaSeries(name,dtype,out); }
    @Override public IDaftSeries Concat(IDaftSeries o){ if(!(o instanceof ReplicaSeries r)) throw new IllegalArgumentException("replica concat requires ReplicaSeries"); Object[] out=Arrays.copyOf(data,data.length+r.data.length); System.arraycopy(r.data,0,out,data.length,r.data.length); return new ReplicaSeries(name,dtype,out); }
    public Object[] RawData(){ return data.clone(); }
    @Override public void Close(){ closed=true; }
    public boolean IsClosed(){ return closed; }
    @Override public String toString(){ return "ReplicaSeries("+name+":"+dtype+",len="+Len()+")"; }
}
