package org.bytedeco.daft.api;
/** Transpiled from daft-core DataType (daft-schema). Native name matches Rust parse_dtype / Display. */
public enum DaftDataType {
    Null("Null"), Boolean("Boolean"), Int8("Int8"), Int16("Int16"), Int32("Int32"), Int64("Int64"),
    UInt8("UInt8"), UInt16("UInt16"), UInt32("UInt32"), UInt64("UInt64"),
    Float16("Float16"), Float32("Float32"), Float64("Float64"),
    Utf8("Utf8"), Binary("Binary"), Date("Date"), Timestamp("Timestamp");
    private final String nativeName;
    DaftDataType(String n){ this.nativeName=n; }
    public String NativeName(){ return nativeName; }
    public boolean IsNumeric(){ return switch(this){ case Int8,Int16,Int32,Int64,UInt8,UInt16,UInt32,UInt64,Float16,Float32,Float64 -> true; default -> false; }; }
    public boolean IsFloating(){ return this==Float16||this==Float32||this==Float64; }
    public boolean IsIntegral(){ return switch(this){ case Int8,Int16,Int32,Int64,UInt8,UInt16,UInt32,UInt64 -> true; default -> false; }; }
    public static DaftDataType Parse(String s){
        if(s==null) return Null;
        String t=s.trim();
        for(DaftDataType d: values()) if(d.nativeName.equalsIgnoreCase(t)) return d;
        return switch(t.toLowerCase()){ case "int","integer","long" -> Int64; case "float","double" -> Float64; case "string","str","utf-8" -> Utf8; case "bool" -> Boolean; case "uint","u64" -> UInt64; default -> Null; };
    }
    @Override public String toString(){ return nativeName; }
}
