package org.bytedeco.daft.api;
import java.util.ArrayList;
import java.util.List;
/** Concrete Schema value parsed from the native schema_json wire format "name:dtype,...". */
public final class DaftSchema implements IDaftSchema {
    private final List<DaftField> fields;
    public DaftSchema(List<DaftField> fields){ this.fields=List.copyOf(fields); }
    public DaftSchema(String schemaString){
        List<DaftField> out=new ArrayList<>();
        if(schemaString!=null && !schemaString.isBlank()) for(String t: schemaString.split(",")) if(!t.isBlank()) out.add(DaftField.Parse(t));
        this.fields=List.copyOf(out);
    }
    public static DaftSchema Of(DaftField... fs){ return new DaftSchema(List.of(fs)); }
    @Override public List<DaftField> Fields(){ return fields; }
    @Override public boolean equals(Object o){ return o instanceof IDaftSchema s && ToSchemaString().equals(s.ToSchemaString()); }
    @Override public int hashCode(){ return ToSchemaString().hashCode(); }
    @Override public String toString(){ return ToSchemaString(); }
}
