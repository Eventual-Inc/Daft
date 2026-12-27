package org.bytedeco.daft.examples20;
import java.nio.file.*; import java.util.*;
import org.bytedeco.daft.fusion.DaftFusion;
import org.bytedeco.tokenizers.Tokenizer;
import org.bytedeco.pytorch.Tensor;
import org.bytedeco.daft.api.IDaftSeries;
import org.bytedeco.pytorch.global.torch;
public final class Ex09 {
  public static String Run() throws Exception {
    Path f=DaftFusion.ResolveQwenDir().resolve("model.safetensors");
    try(Tokenizer tok=DaftFusion.LoadTokenizer(DaftFusion.ResolveQwenDir()); Tensor w=DaftFusion.LoadTensor(f,"model.embed_tokens.weight")){
      long embedNumel=w.numel();
      int[] ids=tok.encode(Support20.TEXTS.get(0)).getIds();
      Tensor seq=DaftFusion.EmbeddingLookup(w,ids);
      double rowDaft=0,rowTorch=0;
      for(int i=0;i<ids.length;i++){
        IDaftSeries row=DaftFusion.TensorToSeriesF64(seq.select(0,i),"r");
        double[] arr=row.ToF64Array(); for(double v:arr) rowDaft+=v/arr.length;
        rowTorch+=seq.select(0,i).cpu().contiguous().mean().item_double()/ids.length;
      }
      double pnorm=0;
      IDaftSeries first=DaftFusion.TensorToSeriesF64(seq.select(0,0),"f");
      double[] fa=first.ToF64Array(); for(double v:fa) pnorm+=v*v; pnorm=Math.sqrt(pnorm);
      Tensor wf=DaftFusion.SeriesF64ToTensor(first,first.Len(),1).to(seq.scalar_type());
      double selfDot=seq.select(0,0).reshape(1,first.Len()).mm(wf).item_double();
      return "Ex09 torch forward "+Support20.join("embedNumel",embedNumel,"seqLen",ids.length,"rowMeanDaft",String.format(Locale.US,"%.10e",rowDaft),"rowMeanTorch",String.format(Locale.US,"%.10e",rowTorch),"pooledNorm",String.format(Locale.US,"%.12f",pnorm),"selfDot",String.format(Locale.US,"%.12f",selfDot));
    }
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
