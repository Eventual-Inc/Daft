package org.bytedeco.daft.examples20;
import java.util.*;
import org.bytedeco.daft.api.*; import org.bytedeco.daft.router.DaftRouter;
public final class Ex12 {
  public static String Run() throws Exception {
    int N=12; long[] g=new long[N],val=new long[N]; String[] k=new String[N];
    for(int i=0;i<N;i++){ g[i]=i%3; k[i]=new String[]{"a","b","c"}[i%3]; val[i]=i+1; }
    Long[] pa=new Long[3],pb=new Long[3],pc=new Long[3],sv={0L,0L,0L}; double[] mv=new double[3]; long[] cnt=new long[3];
    Arrays.fill(pa,null); Arrays.fill(pb,null); Arrays.fill(pc,null);
    for(int i=0;i<N;i++){
      int gi=(int)g[i]; sv[gi]=sv[gi]+val[i]; cnt[gi]++;
      if(k[i].equals("a"))pa[gi]=(pa[gi]==null?0L:pa[gi])+val[i];
      if(k[i].equals("b"))pb[gi]=(pb[gi]==null?0L:pb[gi])+val[i];
      if(k[i].equals("c"))pc[gi]=(pc[gi]==null?0L:pc[gi])+val[i];
    }
    for(int i=0;i<3;i++) mv[i]=(double)sv[i]/cnt[i];
    // native group sums via MaskFilter + Sum
    IDaftRecordBatch b=DaftRouter.Batch(Support20.s64("g",g),Support20.s64("v",val));
    for(int gi=0;gi<3;gi++){
      boolean[] m=new boolean[N]; for(int i=0;i<N;i++)m[i]=g[i]==gi;
      Support20.Check(b.MaskFilter(Support20.sbool("m",m)).ColumnByName("v").Sum().FirstI64()==sv[gi],"native group sum");
    }
    return "Ex12 pivot+groupby "+Support20.join("pivotA",Support20.arrObj(Arrays.asList(pa)),"pivotB",Support20.arrObj(Arrays.asList(pb)),"pivotC",Support20.arrObj(Arrays.asList(pc)),"sumV",Support20.arrObj(Arrays.asList(sv)),"meanV",Support20.arrD(mv,6),"cnt",Support20.arr(cnt));
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
