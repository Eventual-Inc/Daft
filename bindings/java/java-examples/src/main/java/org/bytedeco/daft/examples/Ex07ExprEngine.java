package org.bytedeco.daft.examples;
import java.util.*;
import org.bytedeco.daft.router.DaftRouter;
public class Ex07ExprEngine extends ExampleSupport {
  public static String Run() {
    var batch=DaftRouter.Batch(
      DaftRouter.SeriesI64("x",seq(8,1)),
      DaftRouter.SeriesF64("y",seqD(8,0.5,1.5)),
      DaftRouter.SeriesUtf8("s",List.of("a","bb","ccc","dddd","ee","f","ggg","hhhhh")));
    // nested: (x * 2 + 1) > 5  via expr tree
    var e1=DaftRouter.Col("x").Binary(DaftRouter.LitI64(2),"*").Binary(DaftRouter.LitI64(1),"+").Binary(DaftRouter.LitI64(5),">");
    int[] m1=batch.Eval(e1).ToBoolArray();
    Check(m1[0]==0&&m1[7]==1,"Ex07 nested mask "+Arrays.toString(m1));
    var filtered=batch.Filter(e1);
    Check(filtered.Len()==6,"Ex07 filtered len="+filtered.Len()+" (x>=3)");
    // float arithmetic: y / 2 + 1.0
    var e2=DaftRouter.Col("y").Binary(DaftRouter.LitF64(2.0),"/").Binary(DaftRouter.LitF64(1.0),"+");
    double[] r2=batch.Eval(e2).ToF64Array();
    CheckClose(r2[0],1.25,1e-12,"Ex07 float expr");
    // utf8 length through expr + alias rename check via series rename
    var lens=batch.Eval(DaftRouter.Col("s").Utf8LengthBytes());
    Check(Arrays.equals(lens.ToU64Array(),new long[]{1,2,3,4,2,1,3,5}),"Ex07 utf8 lens "+Arrays.toString(lens.ToU64Array()));
    var renamed=lens.Rename("slen");
    Check(renamed.Name().equals("slen"),"Ex07 rename");
    // cast x to Float64 then mean parity with Java
    double m=batch.ColumnByName("x").Cast(org.bytedeco.daft.api.DaftDataType.Float64).Mean().FirstF64();
    CheckClose(m,4.5,1e-12,"Ex07 cast mean");
    // modulo + comparisons chain
    var e3=DaftRouter.Col("x").Binary(DaftRouter.LitI64(2),"%").Binary(DaftRouter.LitI64(0),"==");
    Check(batch.Eval(e3).ToBoolArray()[1]==1,"Ex07 modulo");
    return "Ex07 expr engine filtered="+filtered.Len()+" float0="+r2[0]+" utf8Lens="+Arrays.toString(lens.ToU64Array())+" castMean="+m+" describe="+e1.Describe();
  }
  public static void main(String[] a){ System.out.println(Run()); }
}
