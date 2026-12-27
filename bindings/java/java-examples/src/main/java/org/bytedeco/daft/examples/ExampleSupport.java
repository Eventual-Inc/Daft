package org.bytedeco.daft.examples;
import java.util.*;
import org.bytedeco.daft.api.*;
import org.bytedeco.daft.router.DaftRouter;
public class ExampleSupport {
  protected static final List<String> TEXTS=List.of(
    "Daft is a distributed data engine for multimodal AI workloads",
    "The quick brown fox jumps over the lazy dog",
    "Qwen3 language model tokenization and safetensors loading",
    "Distributed embeddings and vector search at scale",
    "hello world hello daft hello python java rust");
  protected static long[] seq(int n,long start){ long[] a=new long[n]; for(int i=0;i<n;i++)a[i]=start+i; return a; }
  protected static double[] seqD(int n,double start,double step){ double[] a=new double[n]; for(int i=0;i<n;i++)a[i]=start+i*step; return a; }
  protected static long[] filled(long v,int n){ long[] a=new long[n]; Arrays.fill(a,v); return a; }
  protected static void Check(boolean cond,String msg){ if(!cond) throw new AssertionError("CHECK FAILED: "+msg); }
  protected static void CheckClose(double a,double b,double tol,String msg){ if(!(Math.abs(a-b)<=tol)) throw new AssertionError("CHECK FAILED: "+msg+" "+a+" vs "+b); }
}
