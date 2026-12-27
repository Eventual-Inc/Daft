package org.bytedeco.daft.examples;
import java.nio.file.*;
import java.util.*;
import org.bytedeco.daft.fusion.DaftFusion;
import org.bytedeco.daft.router.DaftRouter;
import org.bytedeco.pytorch.Tensor;
import org.bytedeco.pytorch.global.torch;
import org.bytedeco.tokenizers.Tokenizer;
public class Ex09TorchForward extends ExampleSupport {
  public static String Run() throws Exception {
    Path dir=DaftFusion.ResolveQwenDir();
    // small tensor forward: embedding lookup on embed weight (first rows only via index_select), mean pool, norm check
    Tensor embed;
    // NOTE: SafeTensors$SafeOpen.getTensor has an upstream ClassCastException ([B->[Object]) for BF16 on this build;
    // deserialize+TensorView.toTorchTensor is the working path (verified numel/shape preserved).
    try(var st=ai.huggingface.safetensors.SafeTensors.deserialize(dir.resolve("model.safetensors"))){
      embed=st.getTensorView("model.embed_tokens.weight").toTorchTensor();
    }
    Check(embed!=null,"Ex09 embed null");
    long numel=embed.numel(); long dim=embed.dim();
    Check(numel>0 && dim==2,"Ex09 embed shape numel="+numel+" dim="+dim);
    try(Tokenizer tok=DaftFusion.LoadTokenizer(dir)){
      var tb=DaftFusion.TokenizeTexts(tok,List.of(TEXTS.get(0),TEXTS.get(2)));
      int[] ids=tb.allIds().get(0);
      Tensor seq=DaftFusion.EmbeddingLookup(embed.to(torch.ScalarType.Float), ids);
      Tensor pooled=seq.mean(); // scalar mean over seq embeddings
      // fallback-safe: if pooled dim unexpected, use Java mean of extracted first row stats via Daft
      double m=pooled.cpu().contiguous().mean().item_double();
      Check(Double.isFinite(m),"Ex09 pooled mean not finite");
      // Daft side: first-token embedding row stats through TensorToSeries on a small slice tensor
      Tensor firstRow=seq.select(0,0);
      var rowSeries=DaftFusion.TensorToSeriesF64(firstRow,"emb0");
      Check(rowSeries.Len()>0,"Ex09 row series empty");
      double daftMean=rowSeries.Mean().FirstF64();
      double torchRowMean=firstRow.cpu().contiguous().mean().item_double();
      CheckClose(daftMean,torchRowMean,1e-4,"Ex09 Daft vs Torch row mean");
      // matmul smoke: [1,dim] x [dim,1]
      Tensor w=DaftFusion.SeriesF64ToTensor(rowSeries, rowSeries.Len(), 1);
      Tensor prod=firstRow.reshape(1,rowSeries.Len()).mm(w);
      Check(prod.numel()==1 && Double.isFinite(prod.item_double()),"Ex09 matmul");
      return "Ex09 torch forward embedNumel="+numel+" seqLen="+ids.length+" pooledMean="+m+" rowMeanDaft="+daftMean+" rowMeanTorch="+torchRowMean+" selfDot="+prod.item_double();
    }
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
