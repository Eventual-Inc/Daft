package org.bytedeco.daft.examples;
import java.util.*;
import org.bytedeco.daft.router.DaftRouter;
public class Ex05HashJoin extends ExampleSupport {
  public static String Run() {
    int nLeft=500,nRight=300;
    long[] lk=new long[nLeft], lv=new long[nLeft], rk=new long[nRight], rv=new long[nRight];
    Random rnd=new Random(7);
    for(int i=0;i<nLeft;i++){ lk[i]=rnd.nextInt(200); lv[i]=i; }
    for(int i=0;i<nRight;i++){ rk[i]=rnd.nextInt(200); rv[i]=10000+i; }
    // build hash index Java-side, join via Daft take on right values
    Map<Long,List<Integer>> idx=new HashMap<>();
    for(int i=0;i<nRight;i++) idx.computeIfAbsent(rk[i],k->new ArrayList<>()).add(i);
    List<Long> joinedL=new ArrayList<>(), joinedR=new ArrayList<>(), joinedV=new ArrayList<>();
    for(int i=0;i<nLeft;i++){ var hits=idx.getOrDefault(lk[i],List.of()); for(int h:hits){ joinedL.add(lk[i]); joinedR.add(rk[h]); joinedV.add(rv[h]); } }
    Check(!joinedL.isEmpty(),"Ex05 empty join");
    long[] jl=joinedL.stream().mapToLong(Long::longValue).toArray();
    long[] jr=joinedR.stream().mapToLong(Long::longValue).toArray();
    long[] jv=joinedV.stream().mapToLong(Long::longValue).toArray();
    var batch=DaftRouter.Batch(DaftRouter.SeriesI64("lk",jl),DaftRouter.SeriesI64("rk",jr),DaftRouter.SeriesI64("rv",jv));
    // verify lk==rk through Daft binary + count true
    var eq=batch.ColumnByName("lk").Binary(batch.ColumnByName("rk"),"==");
    long trueCount=Arrays.stream(eq.ToBoolArray()).filter(x->x!=0).count();
    Check(trueCount==jl.length,"Ex05 join keys unequal true="+trueCount);
    // skewed key check: hottest key
    Map<Long,Integer> freq=new HashMap<>(); for(long k:lk)freq.merge(k,1,Integer::sum);
    int maxFreq=freq.values().stream().mapToInt(Integer::intValue).max().orElse(0);
    return "Ex05 hash join left="+nLeft+" right="+nRight+" joined="+jl.length+" hottestKeyFreq="+maxFreq+" sumRv="+batch.ColumnByName("rv").Sum().FirstI64();
  }
  public static void main(String[] a){ System.out.println(Run()); }
}
