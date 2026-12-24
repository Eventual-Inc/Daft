package org.bytedeco.daft.api;
/** Transpiled from daft-schema Field { name, dtype }. */
public record DaftField(String Name, DaftDataType Dtype) {
    public static DaftField Parse(String token){
        int i=token.lastIndexOf(':');
        if(i<0) return new DaftField(token.trim(), DaftDataType.Null);
        return new DaftField(token.substring(0,i).trim(), DaftDataType.Parse(token.substring(i+1)));
    }
    @Override public String toString(){ return Name+":"+Dtype; }
}
