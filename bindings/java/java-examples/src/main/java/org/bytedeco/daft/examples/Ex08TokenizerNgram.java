package org.bytedeco.daft.examples;
import java.nio.file.*;
import java.util.*;
import org.bytedeco.daft.fusion.DaftFusion;
import org.bytedeco.daft.router.DaftRouter;
import org.bytedeco.tokenizers.Tokenizer;
public class Ex08TokenizerNgram extends ExampleSupport {
  public static String Run() throws Exception {
    Path dir=DaftFusion.ResolveQwenDir();
    try(Tokenizer tok=DaftFusion.LoadTokenizer(dir)){
      var tb=DaftFusion.TokenizeTexts(tok,TEXTS);
      // vocab frequency: count token ids across corpus, top via Daft argsort on counts series
      Map<Long,Long> freq=new HashMap<>();
      for(int[] ids:tb.allIds()) for(int id:ids) freq.merge((long)id,1L,Long::sum);
      long[] vocabIds=freq.keySet().stream().mapToLong(Long::longValue).toArray();
      long[] counts=new long[vocabIds.length]; for(int i=0;i<vocabIds.length;i++) counts[i]=freq.get(vocabIds[i]);
      var countSeries=DaftRouter.SeriesI64("freq",counts);
      long[] ord=countSeries.Argsort(true,false);
      long topCount=counts[(int)ord[0]];
      Check(topCount>=2,"Ex08 top freq expected >=2 (repeated hello/the) got "+topCount);
      // bigrams across concatenated ids
      List<Long> flat=new ArrayList<>(); for(int[] ids:tb.allIds()) for(int id:ids) flat.add((long)id);
      Map<String,Long> bi=new HashMap<>();
      for(int i=0;i+1<flat.size();i++) bi.merge(flat.get(i)+"_"+flat.get(i+1),1L,Long::sum);
      long totalTokens=flat.size();
      return "Ex08 tokenizer ngram vocab="+vocabIds.length+" totalTokens="+totalTokens+" topFreq="+topCount+" bigrams="+bi.size()+" topTokenId="+vocabIds[(int)ord[0]];
    }
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
