package org.bytedeco.daft.replica;
import java.util.Arrays;
import org.bytedeco.daft.api.*;
/** Pure-Java replica of daft-dsl Expr tree. */
public sealed interface ReplicaExpr extends IDaftExpr permits ReplicaExpr.Col, ReplicaExpr.Lit, ReplicaExpr.BinaryExpr, ReplicaExpr.AliasExpr, ReplicaExpr.Utf8Len {
    record Col(String name) implements ReplicaExpr {
        public String Describe(){ return "col("+name+")"; }
        public IDaftExpr Alias(String n){ return new AliasExpr(this,n); }
        public IDaftExpr Utf8LengthBytes(){ return new Utf8Len(this); }
        public IDaftExpr Binary(IDaftExpr o,String op){ return new BinaryExpr(this,o,op); }
        public IDaftSeries EvaluateOn(IDaftRecordBatch b){ return b.ColumnByName(name); }
        public long NativeHandle(){ return 0; }
        public void Close(){}
    }
    record Lit(Object value, DaftDataType dtype) implements ReplicaExpr {
        public String Describe(){ return "lit("+value+")"; }
        public IDaftExpr Alias(String n){ return new AliasExpr(this,n); }
        public IDaftExpr Utf8LengthBytes(){ return new Utf8Len(this); }
        public IDaftExpr Binary(IDaftExpr o,String op){ return new BinaryExpr(this,o,op); }
        public IDaftSeries EvaluateOn(IDaftRecordBatch b){
            int n=b.Len();
            return switch(dtype){
                case Int64 -> ReplicaSeries.OfI64("lit",filledLong(n,(Number)value));
                case Float64 -> new ReplicaSeries("lit",DaftDataType.Float64,filledDouble(n,((Number)value).doubleValue()));
                case Boolean -> ReplicaSeries.OfBool("lit",filledBool(n,(Boolean)value));
                case Utf8 -> ReplicaSeries.OfUtf8("lit",filledStr(n,(String)value));
                default -> throw new IllegalStateException("lit dtype "+dtype);
            };
        }
        static long[] filledLong(int n,Number v){ long[] a=new long[n]; Arrays.fill(a,v.longValue()); return a; }
        static Object[] filledDouble(int n,double v){ Object[] a=new Object[n]; Arrays.fill(a,v); return a; }
        static boolean[] filledBool(int n,boolean v){ boolean[] a=new boolean[n]; Arrays.fill(a,v); return a; }
        static String[] filledStr(int n,String v){ String[] a=new String[n]; Arrays.fill(a,v); return a; }
        public long NativeHandle(){ return 0; }
        public void Close(){}
    }
    record BinaryExpr(IDaftExpr left, IDaftExpr right, String op) implements ReplicaExpr {
        public String Describe(){ return "("+left.Describe()+" "+op+" "+right.Describe()+")"; }
        public IDaftExpr Alias(String n){ return new AliasExpr(this,n); }
        public IDaftExpr Utf8LengthBytes(){ return new Utf8Len(this); }
        public IDaftExpr Binary(IDaftExpr o,String op2){ return new BinaryExpr(this,o,op2); }
        public IDaftSeries EvaluateOn(IDaftRecordBatch b){ return left.EvaluateOn(b).Binary(right.EvaluateOn(b),op); }
        public long NativeHandle(){ return 0; }
        public void Close(){}
    }
    record AliasExpr(IDaftExpr inner, String alias) implements ReplicaExpr {
        public String Describe(){ return inner.Describe()+".alias("+alias+")"; }
        public IDaftExpr Alias(String n){ return new AliasExpr(inner,n); }
        public IDaftExpr Utf8LengthBytes(){ return new Utf8Len(this); }
        public IDaftExpr Binary(IDaftExpr o,String op){ return new BinaryExpr(this,o,op); }
        public IDaftSeries EvaluateOn(IDaftRecordBatch b){ return inner.EvaluateOn(b).Rename(alias); }
        public long NativeHandle(){ return 0; }
        public void Close(){}
    }
    record Utf8Len(IDaftExpr inner) implements ReplicaExpr {
        public String Describe(){ return "utf8_length_bytes("+inner.Describe()+")"; }
        public IDaftExpr Alias(String n){ return new AliasExpr(this,n); }
        public IDaftExpr Utf8LengthBytes(){ return this; }
        public IDaftExpr Binary(IDaftExpr o,String op){ return new BinaryExpr(this,o,op); }
        public IDaftSeries EvaluateOn(IDaftRecordBatch b){ return inner.EvaluateOn(b).Utf8LengthBytes(); }
        public long NativeHandle(){ return 0; }
        public void Close(){}
    }
    static ReplicaExpr ColOf(String n){ return new Col(n); }
    static ReplicaExpr LitI64(long v){ return new Lit(v,DaftDataType.Int64); }
    static ReplicaExpr LitF64(double v){ return new Lit(v,DaftDataType.Float64); }
    static ReplicaExpr LitUtf8(String v){ return new Lit(v,DaftDataType.Utf8); }
    static ReplicaExpr LitBool(boolean v){ return new Lit(v,DaftDataType.Boolean); }
}
