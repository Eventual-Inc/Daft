package org.bytedeco.daft.examples20;
import org.bytedeco.daft.router.DaftRouter;
public final class AllExamples20 {
  public static void main(String[] args) throws Exception {
    DaftRouter.Backend backend = args.length>0 ? DaftRouter.Backend.valueOf(args[0].toUpperCase()) : DaftRouter.Backend.TRANSPILED;
    DaftRouter.SetDefaultBackend(backend);
    System.out.println("=== Daft Java 20 MODE="+backend+" (default was TRANSPILED) ===");
    String[] results=new String[20];
    int[] done=new int[20];
    try { results[0]=Ex01.Run(); done[0]=1; } catch(Throwable t){ System.out.println("Ex01 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[1]=Ex02.Run(); done[1]=1; } catch(Throwable t){ System.out.println("Ex02 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[2]=Ex03.Run(); done[2]=1; } catch(Throwable t){ System.out.println("Ex03 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[3]=Ex04.Run(); done[3]=1; } catch(Throwable t){ System.out.println("Ex04 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[4]=Ex05.Run(); done[4]=1; } catch(Throwable t){ System.out.println("Ex05 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[5]=Ex06.Run(); done[5]=1; } catch(Throwable t){ System.out.println("Ex06 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[6]=Ex07.Run(); done[6]=1; } catch(Throwable t){ System.out.println("Ex07 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[7]=Ex08.Run(); done[7]=1; } catch(Throwable t){ System.out.println("Ex08 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[8]=Ex09.Run(); done[8]=1; } catch(Throwable t){ System.out.println("Ex09 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[9]=Ex10.Run(); done[9]=1; } catch(Throwable t){ System.out.println("Ex10 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[10]=Ex11.Run(); done[10]=1; } catch(Throwable t){ System.out.println("Ex11 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[11]=Ex12.Run(); done[11]=1; } catch(Throwable t){ System.out.println("Ex12 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[12]=Ex13.Run(); done[12]=1; } catch(Throwable t){ System.out.println("Ex13 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[13]=Ex14.Run(); done[13]=1; } catch(Throwable t){ System.out.println("Ex14 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[14]=Ex15.Run(); done[14]=1; } catch(Throwable t){ System.out.println("Ex15 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[15]=Ex16.Run(); done[15]=1; } catch(Throwable t){ System.out.println("Ex16 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[16]=Ex17.Run(); done[16]=1; } catch(Throwable t){ System.out.println("Ex17 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[17]=Ex18.Run(); done[17]=1; } catch(Throwable t){ System.out.println("Ex18 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[18]=Ex19.Run(); done[18]=1; } catch(Throwable t){ System.out.println("Ex19 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    try { results[19]=Ex20.Run(); done[19]=1; } catch(Throwable t){ System.out.println("Ex20 ERROR "+t.getClass().getSimpleName()+": "+t.getMessage()); }
    for(int i=0;i<20;i++) if(done[i]==1) System.out.println(results[i]);
    int passed=0; for(int d:done) passed+=d;
    System.out.println("=== JAVA 20 PASSED "+passed+"/20 mode="+backend+" ===");
  }
}
