package org.bytedeco.daft.examples20;
import java.nio.file.*; import java.util.*;
import org.bytedeco.daft.fusion.DaftFusion;
import org.bytedeco.tokenizers.Tokenizer;
public final class Ex20 {
  public static String Run() throws Exception {
    try(Tokenizer tok=DaftFusion.LoadTokenizer(DaftFusion.ResolveQwenDir())){
      List<String> docs=List.of(Support20.TEXTS.get(0),Support20.TEXTS.get(2),
        "Vector search over distributed embeddings with PyTorch");
      List<int[]> all=new ArrayList<>(); Map<Integer,Integer> cf=new HashMap<>(); int total=0;
      for(String s:docs){ int[] ids=tok.encode(s).getIds(); all.add(ids); total+=ids.length;
        Set<Integer> uniq=new HashSet<>(); for(int id:ids)uniq.add(id); for(int id:uniq)cf.merge(id,1,Integer::sum); }
      double bestScore=-1; int bestDoc=-1,bestLen=-1;
      for(int i=0;i<all.size();i++){
        double score=0; for(int id:all.get(i)) score+=1.0/Math.log(1.0+cf.get(id));
        score/=Math.sqrt(all.get(i).length);
        if(score>bestScore){bestScore=score;bestDoc=i;bestLen=all.get(i).length;}
      }
      return "Ex20 RAG pipeline "+Support20.join("docs",docs.size(),"totalTokens",total,"vocab",cf.size(),"topDoc",bestDoc,"topScore",String.format(Locale.US,"%.10f",bestScore),"topLen",bestLen);
    }
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
