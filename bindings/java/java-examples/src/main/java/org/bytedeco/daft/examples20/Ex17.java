package org.bytedeco.daft.examples20;
import java.util.*;
import org.bytedeco.daft.api.*; import org.bytedeco.daft.router.DaftRouter;
public final class Ex17 {
  public static String Run() throws Exception {
    int N=5000; long[] v=new long[N]; double mean=0;
    for(int i=0;i<N;i++){ v[i]=(i*37L)%1000; mean+=v[i]; }
    mean/=N;
    IDaftSeries s=DaftRouter.SeriesI64("v",v);
    double mn=s.Min().FirstI64(), mx=s.Max().FirstI64();
    double nativeMean=s.Mean().FirstF64();
    Support20.CheckClose(nativeMean,mean,1e-6,"native mean");
    long[] sorted=DaftRouter.SeriesI64("s",v).Argsort(false,true);
    double p25=v[(int)sorted[(int)(0.25*N)]],p50=v[(int)sorted[(int)(0.50*N)]],p75=v[(int)sorted[(int)(0.75*N)]];
    double var=0; for(long x:v) var+=(x-mean)*(x-mean); double std=Math.sqrt(var/(N-1));
    return "Ex17 stats "+Support20.join("rows",N,"p25",String.format(Locale.US,"%.4f",p25),"p50",String.format(Locale.US,"%.4f",p50),"p75",String.format(Locale.US,"%.4f",p75),"min",(long)mn,"max",(long)mx,"mean",String.format(Locale.US,"%.8f",mean),"stddev",String.format(Locale.US,"%.8f",std));
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
