package org.bytedeco.daft.examples20;
import java.nio.file.*;
import org.bytedeco.daft.fusion.DaftFusion;
import org.bytedeco.daft.api.*;
public final class Ex02 {
  public static String Run() throws Exception {
    Path f=DaftFusion.ResolveQwenDir().resolve("model.safetensors");
    IDaftRecordBatch b=DaftFusion.AuditSafetensors(f);
    long[] nb=b.ColumnByName("nbytes").ToI64Array();
    long total=0,big=0; String largest=""; long largestBytes=-1;
    for(int i=0;i<nb.length;i++){ total+=nb[i]; if(nb[i]>1000000)big++;
      if(nb[i]>largestBytes || (nb[i]==largestBytes && b.ColumnByName("tensor_name").ToUtf8List().get(i).compareTo(largest)<0)){ largestBytes=nb[i]; largest=b.ColumnByName("tensor_name").ToUtf8List().get(i); } }
    return "Ex02 SafeTensors audit "+Support20.join("tensors",b.Len(),"totalBytes",total,"largest",largest,"bigTensors",big);
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
