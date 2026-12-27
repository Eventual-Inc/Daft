package org.bytedeco.daft.examples20;
import java.util.*;
import org.bytedeco.daft.api.*; import org.bytedeco.daft.router.DaftRouter;
public final class Ex05 {
  public static String Run() throws Exception {
    Support20.STATE[0]=42;
    long[] lk=new long[500],lv=new long[500],rk=new long[300],rv=new long[300];
    for(int i=0;i<500;i++){ lk[i]=Support20.rnd(20); lv[i]=i*3L; }
    for(int i=0;i<300;i++){ rk[i]=(Support20.rnd(21)==20) ? (1L<<31) : Support20.rnd(20); rv[i]=i*7L; }
    // Sort-merge hash join on k using native Series.Argsort + Take + Binary
    IDaftSeries L=Support20.s64("k",lk), LV=Support20.s64("lv",lv);
    IDaftSeries R=Support20.s64("k",rk), RV=Support20.s64("rv",rv);
    long[] oL=L.Argsort(false,true), oR=R.Argsort(false,true);
    List<Long> jk=new ArrayList<>(), jrv=new ArrayList<>();
    Map<Long,Long> hot=new HashMap<>();
    int i=0,j=0;
    while(i<oL.length && j<oR.length){
      long a=lk[(int)oL[i]], b=rk[(int)oR[j]];
      if(a==b){ int ri=0; while(j+ri<oR.length && rk[(int)oR[j+ri]]==a) ri++;
        int li=0; while(i+li<oL.length && lk[(int)oL[i+li]]==a) li++;
        hot.put(a,(long)li*ri);
        for(int x=0;x<li;x++) for(int y=0;y<ri;y++){ jk.add(a); jrv.add(rv[(int)oR[j+y]]); }
        i+=li; j+=ri;
      } else if(a<b) i++; else j++;
    }
    long sumRv=0; for(long x:jrv) sumRv+=x;
    long hottest=0; for(long x:hot.values()) hottest=Math.max(hottest,x);
    int semi=0; for(long x:lk) if(x<=2) semi++;
    return "Ex05 hash join "+Support20.join("left",500,"right",300,"joined",jk.size(),"hottestKeyFreq",hottest,"sumRv",sumRv,"semiRows",semi);
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
