package org.bytedeco.daft.api;
import java.util.List;
/** Transpiled from daft-schema Schema trait surface. */
public interface IDaftSchema {
    List<DaftField> Fields();
    default int NumColumns(){ return Fields().size(); }
    default List<String> ColumnNames(){ return Fields().stream().map(DaftField::Name).toList(); }
    default DaftDataType DtypeOf(String name){ for(DaftField f: Fields()) if(f.Name().equals(name)) return f.Dtype(); throw new IllegalArgumentException("unknown column "+name); }
    default boolean HasColumn(String name){ for(DaftField f: Fields()) if(f.Name().equals(name)) return true; return false; }
    default String ToSchemaString(){ StringBuilder sb=new StringBuilder(); for(DaftField f: Fields()){ if(sb.length()>0) sb.append(","); sb.append(f); } return sb.toString(); }
}
