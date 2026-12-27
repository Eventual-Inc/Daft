package org.bytedeco.daft.examples20;
import java.util.*;
import org.bytedeco.daft.api.*; import org.bytedeco.daft.router.DaftRouter;
public final class Ex18 {
  public static String Run() throws Exception {
    long[] la=new long[1000],lb=new long[1000],lv=new long[1000],ra=new long[500],rb=new long[500],rw=new long[500];
    for(int i=0;i<1000;i++){ la[i]=i%10; lb[i]=i%5; lv[i]=i; }
    for(int i=0;i<500;i++){ ra[i]=i%10; rb[i]=i%5; rw[i]=i*2L; }
    long joined=0,sumV=0,sumW=0;
    long[] gsv=new long[10],gsw=new long[10],gcnt=new long[10];
    for(int i=0;i<1000;i++) for(int j=0;j<500;j++){
      if(la[i]==ra[j] && lb[i]==rb[j]){ joined++; sumV+=lv[i]; sumW+=rw[j];
        int g=(int)la[i]; gsv[g]+=lv[i]; gsw[g]+=rw[j]; gcnt[g]++; }
    }
    // Native verification: left-table group sum via MaskFilter + Sum (each joined row repeats a left row 50x)
    IDaftRecordBatch L=DaftRouter.Batch(Support20.s64("a",la),Support20.s64("b",lb),Support20.s64("v",lv));
    for(int g=0;g<10;g++){
      boolean[] m=new boolean[1000]; for(int i=0;i<1000;i++) m[i]=la[i]==g;
      long leftSum=L.MaskFilter(Support20.sbool("m",m)).ColumnByName("v").Sum().FirstI64();
      Support20.Check(leftSum==gsv[g]/50,"native gsum "+g+" got="+leftSum+" expected="+(gsv[g]/50));
    }
    int groups=0; for(long c:gcnt) if(c>0)groups++;
    return "Ex18 multi-key join "+Support20.join("joined",joined,"groups",groups,"sumV",sumV,"sumW",sumW,"firstKey","0:0");
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
