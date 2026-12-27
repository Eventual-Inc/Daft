package org.bytedeco.daft.examples20;
import java.util.*;
import org.bytedeco.daft.api.*; import org.bytedeco.daft.router.DaftRouter;
public final class Ex15 {
  public static String Run() throws Exception {
    TreeSet<Long> a=new TreeSet<>(),b=new TreeSet<>();
    for(int i=0;i<40;i++)a.add((long)i);
    for(int i=20;i<60;i++)b.add((long)i);
    TreeSet<Long> un=new TreeSet<>(a); un.addAll(b);
    TreeSet<Long> it=new TreeSet<>(a); it.retainAll(b);
    TreeSet<Long> ex=new TreeSet<>(a); ex.removeAll(b);
    long unSum=0,itSum=0; for(long x:un)unSum+=x; for(long x:it)itSum+=x;
    // native series argsort check on union
    long[] ua=un.stream().mapToLong(Long::longValue).toArray();
    long[] sa=DaftRouter.SeriesI64("k",ua).Argsort(false,true);
    Support20.Check(sa.length==60,"union argsort len");
    return "Ex15 set ops "+Support20.join("union",un.size(),"unionSum",unSum,"intersect",it.size(),"intersectSum",itSum,"exceptAll",ex.size(),"sample",10);
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
