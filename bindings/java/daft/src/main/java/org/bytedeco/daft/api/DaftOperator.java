package org.bytedeco.daft.api;
/** Transpiled from daft-dsl Operator; Symbol() is the Rust FromStr wire form. */
public enum DaftOperator {
    Plus("+"), Minus("-"), Multiply("*"), Divide("/"), Modulo("%"),
    Eq("=="), NotEq("!="), Gt(">"), GtEq(">="), Lt("<"), LtEq("<=");
    private final String symbol;
    DaftOperator(String s){ this.symbol=s; }
    public String Symbol(){ return symbol; }
    public static DaftOperator Parse(String s){ for(DaftOperator o: values()) if(o.symbol.equals(s)) return o; throw new IllegalArgumentException("unknown operator "+s); }
}
