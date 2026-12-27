package org.bytedeco.daft.examples;
import java.util.*;
import org.bytedeco.daft.router.DaftRouter;
public class Ex10ShuffleSkew extends ExampleSupport {
  public static String Run() {
    // distributed-style: 8 partitions, hash shuffle by key%8, skewed hot key, then merge via concat + global sort check
    int partitions=8, per=1000;
    List<org.bytedeco.daft.api.IDaftRecordBatch> parts=new ArrayList<>();
    long total=0;
    for(int p=0;p<partitions;p++){
      long[] keys=new long[per], vals=new long[per];
      for(int i=0;i<per;i++){ long k=(i%97==0)?999999L:(p*100003L+i*31)%50000; keys[i]=k; vals[i]=k*2+p; }
      var b=DaftRouter.Batch(DaftRouter.SeriesI64("key",keys),DaftRouter.SeriesI64("val",vals));
      // shuffle emulation: sort this partition by key within Daft via argsort+take
      long[] ord=b.ColumnByName("key").Argsort(false,false);
      var sorted=b.Take(ord);
      checkSorted(sorted.ColumnByName("key").ToI64Array(),"Ex10 partition "+p);
      parts.add(sorted); total+=per;
    }
    var merged=parts.get(0);
    for(int i=1;i<parts.size();i++) merged=merged.Concat(parts.get(i));
    Check(merged.Len()==total,"Ex10 merged len");
    // global sort
    long[] ord=merged.ColumnByName("key").Argsort(false,false);
    var gsorted=merged.Take(ord);
    checkSorted(gsorted.ColumnByName("key").ToI64Array(),"Ex10 global");
    // skew: hot key count
    long hot=0; for(long k:gsorted.ColumnByName("key").ToI64Array()) if(k==999999L)hot++;
    Check(hot>50,"Ex10 hot key count "+hot);
    double meanKey=gsorted.ColumnByName("key").Cast(org.bytedeco.daft.api.DaftDataType.Float64).Mean().FirstF64();
    return "Ex10 shuffle partitions="+partitions+" rows="+total+" hotKeyCount="+hot+" meanKey="+meanKey+" firstKey="+gsorted.ColumnByName("key").FirstI64();
  }
  static void checkSorted(long[] a,String what){ for(int i=1;i<a.length;i++) Check(a[i-1]<=a[i],what+" unsorted at "+i); }
  public static void main(String[] a){ System.out.println(Run()); }
}
