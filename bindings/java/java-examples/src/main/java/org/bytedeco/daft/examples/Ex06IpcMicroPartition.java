package org.bytedeco.daft.examples;
import java.util.*;
import org.bytedeco.daft.router.DaftRouter;
public class Ex06IpcMicroPartition extends ExampleSupport {
  public static String Run() {
    int n=2000;
    var b1=DaftRouter.Batch(DaftRouter.SeriesI64("a",seq(n,0)),DaftRouter.SeriesF64("b",seqD(n,0.5,0.25)),DaftRouter.SeriesUtf8("c",utfList(n)));
    var b2=DaftRouter.Batch(DaftRouter.SeriesI64("a",seq(n,100000)),DaftRouter.SeriesF64("b",seqD(n,-1.0,0.5)),DaftRouter.SeriesUtf8("c",utfList(n)));
    var cat=b1.Concat(b2);
    Check(cat.Len()==2*n,"Ex06 concat len");
    byte[] ipc=cat.ToIpcBytes();
    var rt=cat.IpcRoundTrip();
    Check(rt.Len()==cat.Len() && Arrays.equals(rt.ColumnByName("a").ToI64Array(),cat.ColumnByName("a").ToI64Array()),"Ex06 IPC a parity");
    Check(Arrays.equals(rt.ColumnByName("b").ToF64Array(),cat.ColumnByName("b").ToF64Array()),"Ex06 IPC b parity");
    var micro=DaftRouter.Micro(cat);
    Check(micro.Len()==2*n && micro.NumBatches()>=1,"Ex06 micro len/batches "+micro);
    Check(micro.ConcatOrGet().Len()==2*n,"Ex06 micro concat");
    var head=micro.ConcatOrGet().Head(10);
    Check(head.Len()==10 && head.ColumnByName("a").FirstI64()==0,"Ex06 head");
    return "Ex06 IPC+MicroPartition rows="+cat.Len()+" ipcBytes="+ipc.length+" microBatches="+micro.NumBatches()+" headA="+head.ColumnByName("a").FirstI64();
  }
  static List<String> utfList(int n){ List<String> out=new ArrayList<>(); for(int i=0;i<n;i++)out.add("row-"+(i%50)); return out; }
  public static void main(String[] a){ System.out.println(Run()); }
}
