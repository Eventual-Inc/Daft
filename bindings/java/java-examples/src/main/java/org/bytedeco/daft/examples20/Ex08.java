package org.bytedeco.daft.examples20;
import java.nio.file.*; import java.util.*;
import org.bytedeco.daft.fusion.DaftFusion;
import org.bytedeco.tokenizers.Tokenizer;
public final class Ex08 {
  public static String Run() throws Exception {
    try(Tokenizer tok=DaftFusion.LoadTokenizer(DaftFusion.ResolveQwenDir())){
      List<String> texts=new ArrayList<>(Collections.nCopies(3,Support20.TEXTS.get(0)));
      texts.add(Support20.TEXTS.get(2)); texts.add(Support20.TEXTS.get(4));
      Map<Integer,Integer> freq=new HashMap<>(); int bigrams=0;
      for(String text:texts){ if(text.isEmpty()) continue; int[] ids=tok.encode(text).getIds();
        for(int id:ids) freq.merge(id,1,Integer::sum);
        for(int k=0;k+1<ids.length;k++) bigrams++;
      }
      int topFreq=0,topToken=0; for(var e:freq.entrySet()) if(e.getValue()>topFreq){topFreq=e.getValue();topToken=e.getKey();}
      return "Ex08 tokenizer ngram "+Support20.join("vocab",freq.size(),"totalTokens",freq.size(),"topFreq",topFreq,"bigrams",bigrams,"topTokenId",topToken);
    }
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
