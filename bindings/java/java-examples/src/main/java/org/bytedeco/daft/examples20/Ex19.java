package org.bytedeco.daft.examples20;
import java.util.*;
public final class Ex19 {
  public static String Run() throws Exception {
    String[] docs={"hello world","world hello","daft java rust","rust java daft","multimodal ai pipeline"};
    Map<Long,Integer> hashes=new HashMap<>(); long hashSum=0;
    List<Integer> mh0=null,mh1=null;
    for(int rep=0;rep<20;rep++) for(int d=0;d<5;d++){
      String s=docs[d]; long h=hashStr(s); hashes.putIfAbsent(h,1); hashSum+=h;
      if(rep==0 && d==0) mh0=minhash(s);
      if(rep==0 && d==1) mh1=minhash(s);
    }
    Set<Integer> a=new HashSet<>(mh0),b=new HashSet<>(mh1);
    int inter=0; for(int x:a) if(b.contains(x))inter++;
    double jac=(double)inter/(a.size()+b.size()-inter);
    return "Ex19 LSH signatures "+Support20.join("rows",100,"uniqueHash",hashes.size(),"hashSum",hashSum,"minhashOverlap",String.format(Locale.US,"%.6f",jac),"mhLen",mh0.size());
  }
  static long hashStr(String s){ long h=1469598103934665603L; for(byte c:s.getBytes()){ h^=c; h*=1099511628211L; } return h; }
  static List<Integer> minhash(String s){
    String[] grams=s.split(" "); List<Integer> out=new ArrayList<>();
    for(int k=0;k<8;k++){ int best=Integer.MAX_VALUE;
      for(int i=0;i+1<grams.length;i++){ String g=grams[i]+" "+grams[i+1]; int hv=Math.abs((int)hashStr(g+"#"+k)); if(hv<best)best=hv; }
      out.add(best);
    }
    return out;
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
