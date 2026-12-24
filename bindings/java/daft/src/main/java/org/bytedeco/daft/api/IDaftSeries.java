package org.bytedeco.daft.api;
import java.util.List;
/** Transpiled from daft-core Series. Implementations: TranspiledSeries (native) and ReplicaSeries (pure Java). */
public interface IDaftSeries extends AutoCloseable {
    String Name();
    DaftDataType Dtype();
    int Len();
    IDaftSeries Rename(String name);
    IDaftSeries Cast(DaftDataType dtype);
    IDaftSeries Utf8LengthBytes();
    long[] ToI64Array();
    long[] ToU64Array();
    double[] ToF64Array();
    int[] ToBoolArray();
    List<String> ToUtf8List();
    String Utf8Join();
    long FirstI64();
    double FirstF64();
    IDaftSeries Sum();
    IDaftSeries Mean();
    IDaftSeries Min();
    IDaftSeries Max();
    IDaftSeries Count();
    IDaftSeries Binary(IDaftSeries other, String op);
    long[] Argsort(boolean descending, boolean nullsFirst);
    IDaftSeries Take(long[] indices);
    IDaftSeries Concat(IDaftSeries other);
    default boolean IsEmpty(){ return Len()==0; }
    default double SumAsDouble(){ double[] a=ToF64Array(); double s=0; for(double v:a) s+=v; return s; }
    @Override default void close(){}
    void Close();
}
