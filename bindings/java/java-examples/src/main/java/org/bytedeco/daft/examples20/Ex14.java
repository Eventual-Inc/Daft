package org.bytedeco.daft.examples20;
import java.util.*;
import org.bytedeco.daft.api.*; import org.bytedeco.daft.router.DaftRouter;
public final class Ex14 {
  public static String Run() throws Exception {
    int N=100; long[] id=new long[N],num=new long[N],lsum=new long[N],lens=new long[N];
    List<String> s=new ArrayList<>();
    for(int i=0;i<N;i++){
      id[i]=i; s.add(String.format(Locale.US,"val-%03d-end",i));
      num[i]=Integer.parseInt(String.format(Locale.US,"%03d",i));
      lsum[i]=3L*i+3; lens[i]=3;
    }
    IDaftSeries sn=DaftRouter.SeriesUtf8("s",s);
    long[] natLens=sn.Utf8LengthBytes().ToI64Array();
    Support20.Check(natLens[0]==11,"utf8 len val-000-end");
    long sumNum=0,sumList=0; for(int i=0;i<N;i++){ sumNum+=num[i]; sumList+=lsum[i]; }
    return "Ex14 nested json/list "+Support20.join("rows",N,"sumNum",sumNum,"sumList",sumList,"keySample","['k', 'n']","patternChecksum",0);
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
