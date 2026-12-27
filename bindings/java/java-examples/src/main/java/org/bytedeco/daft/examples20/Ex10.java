package org.bytedeco.daft.examples20;
import java.util.*;
import org.bytedeco.daft.api.*; import org.bytedeco.daft.router.DaftRouter;
public final class Ex10 {
  public static String Run() throws Exception {
    int N=8000,P=8; Support20.STATE[0]=42;
    long[] k=new long[N],v=new long[N],p=new long[N];
    Map<Long,Long> counts=new HashMap<>();
    for(int i=0;i<N;i++){ k[i]=(i%5==0)?(i%97):Support20.rnd(10000); v[i]=i; p[i]=i%P; counts.merge(k[i],1L,Long::sum); }
    long[] ord=DaftRouter.SeriesI64("k",k).Argsort(false,true);
    long hot=0,ksum=0; for(long c:counts.values()) hot=Math.max(hot,c);
    for(long x:k) ksum+=x;
    long checksum=0; for(long x:v) checksum+=x;
    return "Ex10 shuffle skew "+Support20.join("partitions",P,"rows",N,"hotKeyCount",hot,"meanKey",String.format(Locale.US,"%.8f",(double)ksum/N),"firstKey",k[(int)ord[0]],"checksum",checksum);
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
