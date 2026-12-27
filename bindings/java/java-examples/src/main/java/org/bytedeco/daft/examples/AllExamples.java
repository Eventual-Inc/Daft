package org.bytedeco.daft.examples;
import org.bytedeco.daft.router.DaftRouter;
public final class AllExamples {
  public static void main(String[] args) throws Exception {
    DaftRouter.Backend backend = args.length>0 ? DaftRouter.Backend.valueOf(args[0].toUpperCase()) : DaftRouter.Backend.TRANSPILED;
    DaftRouter.SetDefaultBackend(backend);
    System.out.println("=== Daft Java MODE="+backend+" (default was TRANSPILED) ===");
    System.out.println(Ex01SftPacking.Run());
    System.out.println(Ex02SafetensorsAudit.Run());
    System.out.println(Ex03VectorSearch.Run());
    System.out.println(Ex04TimeSeries.Run());
    System.out.println(Ex05HashJoin.Run());
    System.out.println(Ex06IpcMicroPartition.Run());
    System.out.println(Ex07ExprEngine.Run());
    System.out.println(Ex08TokenizerNgram.Run());
    System.out.println(Ex09TorchForward.Run());
    System.out.println(Ex10ShuffleSkew.Run());
    System.out.println("=== ALL 10 PASSED mode="+backend+" ===");
  }
}
