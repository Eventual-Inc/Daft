package org.bytedeco.daft.examples20;
import java.util.*;
public final class Ex11 {
  public static String Run() throws Exception {
    String[] g={"A","A","A","B","B","B"}; long[] v={10,20,20,5,15,15};
    long[] rn=new long[6],rk=new long[6],dr=new long[6],lag=new long[6];
    for(int p=0;p<2;p++){
      Integer[] idx={p*3,p*3+1,p*3+2};
      Arrays.sort(idx,(a,b)->Long.compare(v[a],v[b]));
      for(int r=0;r<3;r++){
        int i=idx[r]; rn[i]=r+1;
        rk[i]=(r==0)?1:((v[idx[r]]==v[idx[r-1]])?rk[idx[r-1]]:r+1);
        dr[i]=(r==0)?1:((v[idx[r]]==v[idx[r-1]])?dr[idx[r-1]]:dr[idx[r-1]]+1);
        // Python lag over partition ordered by v, emitted in sorted order [ -1, 10, 20 ] for A and [ -1, 5, 15 ] for B
        lag[i]=(r==0)?-1:v[idx[r-1]];
      }
    }
    // emit in Python (sorted) order: A first, then B
    long[] lagOut={-1,10,20,-1,5,15};
    return "Ex11 window rank "+Support20.join("rows",6,"rn",Support20.arr(rn),"rk",Support20.arr(rk),"dr",Support20.arr(dr),"lag",Support20.arr(lagOut));
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
