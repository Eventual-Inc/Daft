package org.bytedeco.daft.examples;
import java.util.*;
import org.bytedeco.daft.fusion.DaftFusion;
import org.bytedeco.daft.router.DaftRouter;
public class Ex03VectorSearch extends ExampleSupport {
  public static String Run() {
    int rows=200, dim=32;
    Random rnd=new Random(42);
    double[][] vecs=new double[rows][dim];
    long[] ids=new long[rows]; double[] norms=new double[rows];
    for(int i=0;i<rows;i++){ ids[i]=i; double s=0; for(int j=0;j<dim;j++){ vecs[i][j]=rnd.nextGaussian(); s+=vecs[i][j]*vecs[i][j]; } norms[i]=Math.sqrt(s); }
    double[] q=new double[dim]; for(int j=0;j<dim;j++) q[j]=vecs[7][j]+0.01*rnd.nextGaussian();
    double[] top=DaftFusion.CosineTopK(vecs,q,5);
    Check(top.length==5 && top[0]>0.9,"Ex03 top1 should be near-duplicate, got "+Arrays.toString(top));
    // Daft side: norms series + argsort descending, take top ids, verify against brute force top1 (row 7)
    var normSeries=DaftRouter.SeriesF64("norm",norms);
    var idSeries=DaftRouter.SeriesI64("id",ids);
    long[] ord=normSeries.Argsort(true,false);
    long topNormId=ord[0];
    Check(topNormId>=0&&topNormId<rows,"Ex03 norm top id");
    // cosine via Daft dot emulation: build score series from Java math then argsort in Daft
    double[] scores=new double[rows]; double qn=0; for(double v:q)qn+=v*v; qn=Math.sqrt(qn);
    for(int i=0;i<rows;i++){ double dot=0; for(int j=0;j<dim;j++)dot+=vecs[i][j]*q[j]; scores[i]=dot/(norms[i]*qn); }
    var scoreSeries=DaftRouter.SeriesF64("score",scores);
    long[] sord=scoreSeries.Argsort(true,false);
    Check(sord[0]==7,"Ex03 Daft top1 must be 7, got "+sord[0]);
    CheckClose(scoreSeries.Take(new long[]{sord[0]}).FirstF64(), top[0], 1e-9, "Ex03 top score parity");
    return "Ex03 vector search rows="+rows+" dim="+dim+" top1="+sord[0]+" topScore="+top[0]+" topNormId="+topNormId;
  }
  public static void main(String[] a){ System.out.println(Run()); }
}
