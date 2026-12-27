package org.bytedeco.daft.examples20;
import java.util.*;
public final class Ex16 {
  public static String Run() throws Exception {
    long yearSum=0,monthSum=0,daySum=0,hourSum=0; Set<Integer> days=new HashSet<>();
    for(int rep=0;rep<10;rep++) for(int d=1;d<=30;d++){
      yearSum+=2024; monthSum+=1; daySum+=d; hourSum+=12; days.add(d);
    }
    return "Ex16 temporal "+Support20.join("rows",300,"yearSum",yearSum,"monthSum",monthSum,"daySum",daySum,"hourSum",hourSum,"distinctDays",days.size());
  }
  public static void main(String[] a) throws Exception { System.out.println(Run()); }
}
