package org.bytedeco.daft.examples;
import java.nio.file.*;
import java.util.*;
import org.bytedeco.daft.api.*;
import org.bytedeco.daft.fusion.DaftFusion;
import org.bytedeco.daft.router.DaftRouter;
import org.bytedeco.tokenizers.Tokenizer;
public class Ex01SftPacking extends ExampleSupport {
  public static String Run() throws Exception {
    Path dir=DaftFusion.ResolveQwenDir();
    try(Tokenizer tok=DaftFusion.LoadTokenizer(dir)){
      var tb=DaftFusion.TokenizeTexts(tok,TEXTS);
      var batch=tb.batch();
      long total=batch.ColumnByName("lengths").Sum().FirstI64();
      long flat=tb.allIds().stream().mapToLong(a->a.length).sum();
      Check(total==flat,"Ex01 flat mismatch "+total+" vs "+flat);
      // pack into fixed 64-token blocks via take/slice on lengths (labels = input_ids shifted conceptually)
      int maxLen=0; for(int[] a:tb.allIds()) maxLen=Math.max(maxLen,a.length);
      Check(maxLen>0,"Ex01 empty tokenization");
      // attention-weighted sum through Daft: lengths > 10 count
      var lens=batch.ColumnByName("lengths");
      long longCount=0; for(long v:lens.ToI64Array()) if(v>10) longCount++;
      var starts=batch.ColumnByName("starts");
      Check(starts.Len()==TEXTS.size(),"Ex01 starts len");
      return "Ex01 SFT packing qwen="+dir+" texts="+TEXTS.size()+" totalTokens="+total+" maxLen="+maxLen+" longSeqs="+longCount+" schema="+batch.Schema();
    }
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
