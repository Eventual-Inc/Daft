package org.bytedeco.daft.examples20;
import java.util.*;
import org.bytedeco.daft.api.*;
import org.bytedeco.daft.router.DaftRouter;
public final class Support20 {
  public static final List<String> TEXTS=List.of(
    "Daft is a distributed data engine for multimodal AI workloads",
    "The quick brown fox jumps over the lazy dog",
    "Qwen3 language model tokenization and safetensors loading",
    "Distributed embeddings and vector search at scale",
    "hello world hello daft hello python java rust");
  public static long[] STATE={42};
  public static int rnd(int n){ STATE[0]=(STATE[0]*1103515245L+12345L)&0x7fffffffL; return (int)(STATE[0]%n); }
  public static long[] seq(int n,long start){ long[] a=new long[n]; for(int i=0;i<n;i++)a[i]=start+i; return a; }
  public static double[] seqD(int n,double start,double step){ double[] a=new double[n]; for(int i=0;i<n;i++)a[i]=start+i*step; return a; }
  public static long[] filled(long v,int n){ long[] a=new long[n]; Arrays.fill(a,v); return a; }
  public static String join(Object... kv){ StringBuilder sb=new StringBuilder(); for(int i=0;i<kv.length;i+=2){ if(sb.length()>0)sb.append(' '); sb.append(kv[i]).append('=').append(kv[i+1]); } return sb.toString(); }
  public static void Check(boolean cond,String msg){ if(!cond) throw new AssertionError("CHECK FAILED: "+msg); }
  public static void CheckClose(double a,double b,double tol,String msg){ if(!(Math.abs(a-b)<=tol)) throw new AssertionError("CHECK FAILED: "+msg+" "+a+" vs "+b); }
  public static String arr(long[] a){ StringBuilder sb=new StringBuilder("["); for(int i=0;i<a.length;i++){ if(i>0)sb.append(", "); sb.append(a[i]); } return sb.append(']').toString(); }
  public static String arrObj(List<?> a){ StringBuilder sb=new StringBuilder("["); for(int i=0;i<a.size();i++){ if(i>0)sb.append(", "); sb.append(a.get(i)==null?"None":a.get(i)); } return sb.append(']').toString(); }
  public static String arrD(double[] a,int digits){ StringBuilder sb=new StringBuilder("["); for(int i=0;i<a.length;i++){ if(i>0)sb.append(", "); sb.append(String.format(Locale.US,"%."+digits+"f",a[i])); } return sb.append(']').toString(); }
  public static IDaftSeries s64(String name,long[] v){ return DaftRouter.SeriesI64(name,v); }
  public static IDaftSeries sf64(String name,double[] v){ return DaftRouter.SeriesF64(name,v); }
  public static IDaftSeries sstr(String name,List<String> v){ return DaftRouter.SeriesUtf8(name,v); }
  public static IDaftSeries sbool(String name,boolean[] v){ return DaftRouter.SeriesBool(name,v); }
  public static IDaftExpr Col(String n){ return DaftRouter.Col(n); }
  public static IDaftExpr LitI(long v){ return DaftRouter.LitI64(v); }
  public static IDaftRecordBatch ColBatch(IDaftExpr... exprs){
    // Evaluate each expression against a single-row dummy batch to build columns
    IDaftRecordBatch dummy=DaftRouter.Batch(s64("_one",new long[]{1}));
    IDaftSeries[] out=new IDaftSeries[exprs.length];
    for(int i=0;i<exprs.length;i++) out[i]=dummy.Eval(exprs[i]).Rename("c"+i);
    return DaftRouter.Batch(out);
  }
}
