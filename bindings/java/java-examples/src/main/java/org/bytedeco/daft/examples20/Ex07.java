package org.bytedeco.daft.examples20;
import java.util.*;
import org.bytedeco.daft.api.*; import org.bytedeco.daft.router.DaftRouter;
public final class Ex07 {
  public static String Run() throws Exception {
    int N=200; long[] x=new long[N]; String[] s=new String[N];
    String[] pat={"a","bb","ccc","dddd","aa","b","ddd","eeeee","ff","g"};
    for(int i=0;i<N;i++){ x[i]=i; s[i]=pat[i%10]; }
    IDaftRecordBatch d=DaftRouter.Batch(Support20.s64("x",x),Support20.sstr("s",List.of(s)));
    // ((x*2)+1) > 150  ↔  x > 74.5
    boolean[] m=new boolean[N]; for(int i=0;i<N;i++) m[i]=((x[i]*2)+1)>150;
    IDaftRecordBatch f=d.MaskFilter(Support20.sbool("m",m));
    // native expression check
    IDaftSeries eval=d.Eval(Support20.Col("x").Binary(Support20.LitI(2),"*").Binary(Support20.LitI(1),"+").Binary(Support20.LitI(150),">"));
    int[] em=eval.ToBoolArray(); int ecnt=0; for(int v:em) if(v!=0) ecnt++;
    Support20.Check(ecnt==f.Len(),"native filter parity");
    long[] fx=f.ColumnByName("x").ToI64Array(); List<String> fs=f.ColumnByName("s").ToUtf8List();
    long[] lens=f.ColumnByName("s").Utf8LengthBytes().ToI64Array();
    // sort by len desc
    Integer[] ord=new Integer[fx.length]; for(int i=0;i<ord.length;i++) ord[i]=i;
    Arrays.sort(ord,(p,q)->Long.compare(lens[q],lens[p]));
    long[] sl=new long[Math.min(8,fx.length)]; for(int i=0;i<sl.length;i++) sl[i]=lens[ord[i]];
    int hi=0; long sum=0; for(long v:fx){ if(v>150)hi++; sum+=v; }
    return "Ex07 expr engine "+Support20.join("filtered",fx.length,"utf8Lens",Support20.arr(sl),"hiCount",hi,"castMean",String.format(Locale.US,"%.8f",(double)sum/fx.length));
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
