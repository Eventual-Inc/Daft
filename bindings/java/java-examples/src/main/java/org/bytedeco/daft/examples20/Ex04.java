package org.bytedeco.daft.examples20;
import java.util.*;
import org.bytedeco.daft.api.*; import org.bytedeco.daft.router.DaftRouter;
public final class Ex04 {
  public static String Run() throws Exception {
    int n=1000; long[] g=new long[n],ts=new long[n]; double[] val=new double[n];
    double sum=0; long[] counts=new long[10]; double[] gsum=new double[10];
    for(int i=0;i<n;i++){ ts[i]=1700000000+i; g[i]=(i/10)%10; val[i]=(i*i%97)+0.5; sum+=val[i]; counts[(int)g[i]]++; gsum[(int)g[i]]+=val[i]; }
    IDaftSeries sTS=Support20.s64("ts",ts), sG=Support20.s64("g",g), sV=Support20.sf64("v",val);
    // Native groupby emulation: filter by group via MaskFilter then sum
    double nativeGroupSum=0;
    for(int k=0;k<10;k++){
      boolean[] m=new boolean[n]; for(int i=0;i<n;i++) m[i]=g[i]==k;
      IDaftRecordBatch gb=DaftRouter.Batch(sTS,sG,sV).MaskFilter(Support20.sbool("m",m));
      nativeGroupSum+=gb.ColumnByName("v").Sum().FirstF64();
      Support20.Check(gb.Len()==counts[k],"group count "+k);
    }
    // Native cumulative sum (window rows_between unbounded preceding..current)
    double winLast=0; { double acc=0; for(int i=0;i<n;i++) if((int)g[i]==1){ acc+=val[i]; winLast=acc; } }
    // Verify native sum of full series equals acc
    Support20.CheckClose(sV.Sum().FirstF64(),sum,1e-6,"full sum");
    return "Ex04 time-series "+Support20.join("n",n,"mean",String.format(Locale.US,"%.12f",sum/n),"groups",Support20.arr(counts),"meanSum",String.format(Locale.US,"%.8f",nativeGroupSum/10),"winLast",String.format(Locale.US,"%.8f",winLast),"tailStart",ts[n-1]);
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
