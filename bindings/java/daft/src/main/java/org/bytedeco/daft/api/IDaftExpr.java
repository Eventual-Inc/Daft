package org.bytedeco.daft.api;
/** Transpiled from daft-dsl Expr / ExprRef. */
public interface IDaftExpr extends AutoCloseable {
    String Describe();
    IDaftExpr Alias(String name);
    IDaftExpr Utf8LengthBytes();
    IDaftExpr Binary(IDaftExpr other, String op);
    IDaftSeries EvaluateOn(IDaftRecordBatch batch);
    long NativeHandle();
    @Override default void close(){ Close(); }
    void Close();
}
