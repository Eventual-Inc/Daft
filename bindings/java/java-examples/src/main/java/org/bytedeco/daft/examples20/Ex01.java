package org.bytedeco.daft.examples20;
import java.nio.file.*; import java.util.*;
import org.bytedeco.daft.fusion.DaftFusion;
import org.bytedeco.tokenizers.Tokenizer;
public final class Ex01 {
  public static String Run() throws Exception {
    Path dir=DaftFusion.ResolveQwenDir();
    try (Tokenizer tok=DaftFusion.LoadTokenizer(dir)) {
      var tb=DaftFusion.TokenizeTexts(tok, Support20.TEXTS);
      long[] lens=tb.batch().ColumnByName("lengths").ToI64Array();
      long sum=0, flatChecksum=0, rowChecksum=0, max=0, longSeqs=0, flatCount=0;
      for(int i=0;i<lens.length;i++){ sum+=lens[i]; max=Math.max(max,lens[i]); if(lens[i]>=10)longSeqs++; }
      for(var ids: tb.allIds()){ flatCount+=ids.length; for(int id: ids) flatChecksum+=id; }
      for(long id: tb.batch().ColumnByName("first_token_id").ToI64Array()) rowChecksum+=id;
      Support20.Check(sum==flatCount,"sum(lens)==flatCount");
      return "Ex01 SFT packing "+Support20.join("qwen",dir,"texts",Support20.TEXTS.size(),"totalTokens",sum,"maxLen",max,"longSeqs",longSeqs,"flatChecksum",flatChecksum,"rowChecksum",rowChecksum);
    }
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
