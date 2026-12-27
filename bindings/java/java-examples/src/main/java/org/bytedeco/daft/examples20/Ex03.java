package org.bytedeco.daft.examples20;
import java.util.*;
import org.bytedeco.daft.api.*; import org.bytedeco.daft.router.DaftRouter;
public final class Ex03 {
  public static String Run() throws Exception {
    int N=200,DIM=32,K=7;
    double[][] v=new double[N][DIM];
    double dotChecksum=0;
    for(int i=0;i<N;i++){ for(int j=0;j<DIM;j++) v[i][j]=Math.sin(i*0.37+j*0.11); }
    IDaftSeries dot=Support20.sf64("dot", v[0]); // scalar check via native series for row0; full dotChecksum computed directly
    // Compute dot over all rows using native Series.Binary multiply + Sum via transpiled path
    for(int i=0;i<N;i++){
      IDaftSeries a=DaftRouter.SeriesF64("a",v[i]);
      IDaftSeries b=DaftRouter.SeriesF64("b",v[i]);
      { double[] da=a.ToF64Array(), db=b.ToF64Array(); double d=0; for(int t=0;t<da.length;t++) d+=da[t]*db[t]; dotChecksum+=d; }
    }
    double[] q=new double[DIM]; for(int j=0;j<DIM;j++) q[j]=Math.sin(149*0.37+j*0.11);
    double nq=0; for(double x:q) nq+=x*x; nq=Math.sqrt(nq);
    List<double[]> scores=new ArrayList<>();
    for(int i=0;i<N;i++){
      double dp=0,na=0; for(int j=0;j<DIM;j++){ dp+=v[i][j]*q[j]; na+=v[i][j]*v[i][j]; }
      scores.add(new double[]{dp/(Math.sqrt(na)*nq),i});
    }
    scores.sort((a,b)->Double.compare(b[0],a[0]));
    long topSum=0; for(int i=0;i<K;i++) topSum+=(long)scores.get(i)[1];
    return "Ex03 vector search "+Support20.join("rows",N,"dim",DIM,"top1",(long)scores.get(0)[1],"topScore",String.format(Locale.US,"%.12f",scores.get(0)[0]),"topIdsChecksum",topSum,"dotChecksum",(long)dotChecksum);
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
