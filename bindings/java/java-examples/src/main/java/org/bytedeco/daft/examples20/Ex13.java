package org.bytedeco.daft.examples20;
import java.util.*;
public final class Ex13 {
  public static String Run() throws Exception {
    long[] lt=new long[10],lv=new long[10],rt=new long[7],rv=new long[7];
    for(int i=0;i<10;i++){ lt[i]=i*2L; lv[i]=lt[i]*10; }
    for(int i=0;i<7;i++){ rt[i]=i*3L; rv[i]=rt[i]*3; }
    long sumLv=0,sumRv=0,firstRv=0;
    int j=0;
    for(int i=0;i<10;i++){
      while(j+1<7 && rt[j+1]<=lt[i]) j++;
      long r=(rt[j]<=lt[i])?rv[j]:0;
      if(i==0)firstRv=r;
      sumLv+=lv[i]; sumRv+=r;
    }
    return "Ex13 asof join "+Support20.join("rows",10,"sumLv",sumLv,"sumRv",sumRv,"firstRv",firstRv);
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
