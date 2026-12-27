package org.bytedeco.daft.examples;
import java.util.*;
import org.bytedeco.daft.router.DaftRouter;
public class Ex04TimeSeries extends ExampleSupport {
  public static String Run() {
    int n=1000;
    long[] ts=new long[n]; double[] val=new double[n]; long[] grp=new long[n];
    for(int i=0;i<n;i++){ ts[i]=1_700_000_000L+i*60; val[i]=Math.sin(i/50.0)*10+i*0.01; grp[i]=i%10; }
    var tsS=DaftRouter.SeriesI64("ts",ts); var vS=DaftRouter.SeriesF64("value",val); var gS=DaftRouter.SeriesI64("group",grp);
    var batch=DaftRouter.Batch(tsS,vS,gS);
    // global aggregates via Daft
    double mean=vS.Mean().FirstF64(); double sum=vS.Sum().FirstF64();
    CheckClose(sum,mean*n,1e-6,"Ex04 sum vs mean*n");
    // rolling window mean (window 20) computed in Java, stored back through Daft take/concat
    double[] rolling=new double[n];
    double wsum=0; for(int i=0;i<n;i++){ wsum+=val[i]; if(i>=20)wsum-=val[i-20]; rolling[i]=wsum/Math.min(i+1,20); }
    var rS=DaftRouter.SeriesF64("rolling20",rolling);
    CheckClose(rS.Take(new long[]{n-1}).FirstF64(), rolling[n-1], 1e-12, "Ex04 rolling last");
    // group-by emulation: mask per group via Daft eval + filter, count each
    StringBuilder sb=new StringBuilder();
    for(int g=0;g<10;g++){
      var mask=batch.Eval(DaftRouter.Col("group").Binary(DaftRouter.LitI64(g),"=="));
      int cnt=0; for(int v:mask.ToBoolArray()) if(v!=0)cnt++;
      Check(cnt==n/10,"Ex04 group "+g+" count "+cnt);
      sb.append(g).append(":").append(cnt).append(" ");
    }
    // slice window last 100
    var tail=batch.Slice(n-100,n);
    Check(tail.Len()==100 && tail.ColumnByName("ts").FirstI64()==ts[n-100],"Ex04 tail slice");
    return "Ex04 time-series n="+n+" mean="+mean+" groups["+sb+"] tailStart="+tail.ColumnByName("ts").FirstI64();
  }
  public static void main(String[] a){ System.out.println(Run()); }
}
