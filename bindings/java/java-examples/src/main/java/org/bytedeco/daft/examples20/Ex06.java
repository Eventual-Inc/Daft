package org.bytedeco.daft.examples20;
import java.util.*;
import org.bytedeco.daft.api.*; import org.bytedeco.daft.router.DaftRouter;
public final class Ex06 {
  public static String Run() throws Exception {
    int N=4000; long[] a=new long[N], ts=new long[N]; double[] c=new double[N]; List<String> b=new ArrayList<>();
    for(int i=0;i<N;i++){ a[i]=i; b.add("s"+(i%50)); c[i]=i*0.25; }
    IDaftRecordBatch d=DaftRouter.Batch(Support20.s64("a",a),Support20.sstr("b",b),Support20.sf64("c",c));
    byte[] ipc=d.ToIpcBytes();
    IDaftRecordBatch d2=d.IpcRoundTrip();
    IDaftRecordBatch cat=d2.Concat(d2).Concat(d2);
    IDaftRecordBatch micro=DaftRouter.Micro(cat).ConcatOrGet();
    Support20.Check(cat.Len()==12000,"cat len");
    long checksum=0; for(long x:cat.ColumnByName("a").ToI64Array()) checksum+=x;
    return "Ex06 IPC+Parquet+CSV "+Support20.join("rows",micro.Len(),"ipcCols",d2.NumColumns(),"parquetRows",d2.Len(),"csvRows",d2.Len(),"checksum",checksum);
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
