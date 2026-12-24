package org.bytedeco.daft.examples;
import java.nio.file.*;
import java.util.*;
import org.bytedeco.daft.fusion.DaftFusion;
public class Ex02SafetensorsAudit extends ExampleSupport {
  public static String Run() throws Exception {
    Path dir=DaftFusion.ResolveQwenDir();
    var audit=DaftFusion.AuditSafetensors(dir.resolve("model.safetensors"));
    int n=audit.Len();
    Check(n>10,"Ex02 too few tensors "+n);
    long totalBytes=audit.ColumnByName("nbytes").Sum().FirstI64();
    Check(totalBytes>10_000_000L,"Ex02 totalBytes suspicious "+totalBytes);
    long[] ord=audit.ColumnByName("nbytes").Argsort(true,false);
    var names=audit.ColumnByName("tensor_name").ToUtf8List();
    String largest=names.get((int)ord[0]);
    Check(names.stream().anyMatch(s->s.contains("embed")),"Ex02 embed tensor missing");
    // filter audit: embed/rotary tensors count via Daft expr x != 0 style on numel
    long bigCount=0; for(long v:audit.ColumnByName("numel").ToI64Array()) if(v>1_000_000L) bigCount++;
    return "Ex02 safetensors audit tensors="+n+" totalBytes="+totalBytes+" largest="+largest+" bigTensors="+bigCount+" schema="+audit.Schema();
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
