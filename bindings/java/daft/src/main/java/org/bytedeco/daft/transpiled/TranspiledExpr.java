package org.bytedeco.daft.transpiled;
import org.bytedeco.daft.api.*;
import org.bytedeco.daft.generated.NativeDaftCoreJNI;
/** Transpiled daft-dsl Expr (ExprRef) backed by native. */
public final class TranspiledExpr implements IDaftExpr {
    final long ptr; private boolean closed=false;
    public TranspiledExpr(long ptr){ this.ptr=ptr; NativeDaftCoreJNI.Check(ptr,"TranspiledExpr"); }
    public static TranspiledExpr Col(String n){ return new TranspiledExpr(NativeDaftCoreJNI.ExprCol(n)); }
    public static TranspiledExpr LitI64(long v){ return new TranspiledExpr(NativeDaftCoreJNI.ExprLitI64(v)); }
    public static TranspiledExpr LitF64(double v){ return new TranspiledExpr(NativeDaftCoreJNI.ExprLitF64(v)); }
    public static TranspiledExpr LitUtf8(String s){ return new TranspiledExpr(NativeDaftCoreJNI.ExprLitUtf8(s)); }
    public static TranspiledExpr LitBool(boolean v){ return new TranspiledExpr(NativeDaftCoreJNI.ExprLitBool(v?1:0)); }
    private void Ensure(){ if(closed||ptr==0) throw new IllegalStateException("closed expr"); }
    @Override public long NativeHandle(){ return ptr; }
    @Override public String Describe(){ Ensure(); return NativeDaftCoreJNI.ExprToString(ptr); }
    @Override public IDaftExpr Alias(String n){ Ensure(); return new TranspiledExpr(NativeDaftCoreJNI.ExprAlias(ptr,n)); }
    @Override public IDaftExpr Utf8LengthBytes(){ Ensure(); return new TranspiledExpr(NativeDaftCoreJNI.ExprUtf8LengthBytes(ptr)); }
    @Override public IDaftExpr Binary(IDaftExpr o,String op){ Ensure(); if(!(o instanceof TranspiledExpr t)) throw new IllegalArgumentException("binary requires TranspiledExpr"); return new TranspiledExpr(NativeDaftCoreJNI.ExprBinary(ptr,op,t.ptr)); }
    @Override public IDaftSeries EvaluateOn(IDaftRecordBatch b){ return b.Eval(this); }
    @Override public void Close(){ if(!closed&&ptr!=0){ NativeDaftCoreJNI.ExprDelete(ptr); closed=true; } }
    @Override public String toString(){ try{ return "TranspiledExpr("+Describe()+")"; }catch(Exception e){ return "TranspiledExpr(closed)"; } }
}
