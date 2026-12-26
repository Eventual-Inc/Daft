use std::sync::Arc;

use arrow::{
    array::ArrayRef,
    buffer::{NullBuffer, ScalarBuffer},
};
use common_error::{DaftError, DaftResult};

use crate::{
    array::ops::from_arrow::FromArrow,
    datatypes::{DaftArrayType, DataType, Field},
    series::Series,
};

#[derive(Clone, Debug)]
pub struct UnionArray {
    pub field: Arc<Field>,
    pub children: Vec<Series>,
    ids: Vec<i8>,
    offsets: Option<Vec<i32>>,
    id_map: [usize; 128],
}

impl DaftArrayType for UnionArray {
    fn data_type(&self) -> &DataType {
        &self.field.as_ref().dtype
    }
}

impl UnionArray {
    pub fn new<F: Into<Arc<Field>>>(
        field: F,
        ids: Vec<i8>,
        children: Vec<Series>,
        offsets: Option<Vec<i32>>,
    ) -> Self {
        let field: Arc<Field> = field.into();
        match &field.as_ref().dtype {
            DataType::Union(fields, type_ids, mode) => {
                assert!(
                    fields.len() == children.len(),
                    "StructArray::new received {} children arrays but expected {} for specified dtype: {}",
                    children.len(),
                    fields.len(),
                    field.as_ref().dtype
                );
                for (dtype_field, series) in fields.iter().zip(children.iter()) {
                    assert!(
                        !(&dtype_field.dtype != series.data_type()),
                        "StructArray::new received an array with dtype: {} but expected child field: {}",
                        series.data_type(),
                        dtype_field
                    );
                    assert!(
                        dtype_field.name.as_ref() == series.name(),
                        "StructArray::new received a series with name: {} but expected name: {}",
                        series.name(),
                        dtype_field.name
                    );
                }

                assert!(
                    offsets.is_some() == mode.is_dense(),
                    "UnionArray can only have offsets if mode is dense"
                );

                if let Some(offsets) = &offsets {
                    assert!(
                        offsets.len() == ids.len(),
                        "Type Ids and Offsets lengths must match"
                    );
                } else {
                    for child in &children {
                        assert!(
                            child.len() == ids.len(),
                            "Sparse union child arrays must be equal in length to the length of the union"
                        );
                    }
                }

                let mut id_map = [0; 128];
                for (i, type_id) in type_ids.iter().enumerate() {
                    assert!(*type_id >= 0, "Union Type Ids must be >= 0");
                    id_map[*type_id as usize] = i;
                }

                Self {
                    field,
                    children,
                    ids,
                    offsets,
                    id_map,
                }
            }
            _ => {
                panic!(
                    "UnionArray::new expected Union datatype, but received field: {}",
                    field
                )
            }
        }
    }

    pub fn ids(&self) -> &Vec<i8> {
        &self.ids
    }

    pub fn nulls(&self) -> Option<&NullBuffer> {
        None
    }

    pub fn null_count(&self) -> usize {
        0
    }

    pub fn len(&self) -> usize {
        self.ids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn field(&self) -> &Arc<Field> {
        &self.field
    }

    pub fn offsets(&self) -> &Option<Vec<i32>> {
        &self.offsets
    }

    pub fn type_idx(&self, idx: i8) -> usize {
        assert!(idx >= 0, "Union Type Ids must be >= 0");
        self.id_map[idx as usize]
    }

    pub fn name(&self) -> &str {
        &self.field.name
    }

    pub fn data_type(&self) -> &DataType {
        &self.field.dtype
    }

    pub fn rename(&self, name: &str) -> Self {
        Self {
            field: Arc::new(Field::new(name, self.data_type().clone())),
            ids: self.ids.clone(),
            children: self.children.clone(),
            offsets: self.offsets.clone(),
            id_map: self.id_map,
        }
    }

    pub fn concat(arrays: &[&Self]) -> DaftResult<Self> {
        if arrays.is_empty() {
            return Err(DaftError::ValueError(
                "Need at least 1 UnionArray to concat".to_string(),
            ));
        }

        if arrays.len() == 1 {
            return Ok((*arrays.first().unwrap()).clone());
        }

        let first_array = arrays.first().unwrap();
        let field = first_array.field.clone();

        let arrow_arrs = arrays
            .iter()
            .map(|arr| arr.to_arrow())
            .collect::<DaftResult<Vec<_>>>()?;
        let arrow_refs = arrow_arrs
            .iter()
            .map(|arr| arr.as_ref())
            .collect::<Vec<_>>();
        let concatenated = arrow::compute::concat(&arrow_refs)?;
        Self::from_arrow(field, concatenated)
    }

    pub fn slice(&self, start: usize, end: usize) -> DaftResult<Self> {
        if start > end {
            return Err(DaftError::ValueError(format!(
                "Trying to slice array with negative length, start: {start} vs end: {end}"
            )));
        }

        let (offsets, children) = match self.offsets.as_ref() {
            // If dense union, slice offsets
            Some(offsets) => {
                let sliced_offsets = offsets[start..end].to_vec();
                (Some(sliced_offsets), self.children.clone())
            }
            // Otherwise need to slice sparse children
            None => {
                let children = self
                    .children
                    .iter()
                    .map(|x| x.slice(start, end))
                    .collect::<DaftResult<Vec<Series>>>()?;
                (None, children)
            }
        };

        Ok(Self::new(
            self.field.clone(),
            self.ids[start..end].to_vec(),
            children,
            offsets,
        ))
    }

    pub fn to_arrow(&self) -> DaftResult<ArrayRef> {
        let field = self.field().to_arrow()?;

        let arrow::datatypes::DataType::Union(fields, mode) = field.data_type() else {
            return Err(DaftError::TypeError(format!(
                "Expected UnionArray, got {:?}",
                field.data_type()
            )));
        };

        if self.offsets.is_some() != (*mode == arrow::datatypes::UnionMode::Dense) {
            return Err(DaftError::ValueError(format!(
                "UnionArray offsets presence ({}) does not match union mode {:?}",
                self.offsets.is_some(),
                mode
            )));
        }

        if fields.len() != self.children.len() {
            return Err(DaftError::ValueError(format!(
                "UnionArray expected {} children for dtype {:?}, got {}",
                fields.len(),
                field.data_type(),
                self.children.len()
            )));
        }

        let children = self
            .children
            .iter()
            .map(|x| x.to_arrow())
            .collect::<DaftResult<Vec<ArrayRef>>>()?;

        for ((_, expected_field), child) in fields.iter().zip(&children) {
            if child.data_type() != expected_field.data_type() {
                return Err(DaftError::TypeError(format!(
                    "UnionArray child '{}' has Arrow dtype {:?}, expected {:?}",
                    expected_field.name(),
                    child.data_type(),
                    expected_field.data_type()
                )));
            }
        }

        let ids: ScalarBuffer<i8> = ScalarBuffer::from(self.ids.clone());
        let offsets: Option<ScalarBuffer<i32>> = self.offsets.clone().map(ScalarBuffer::from);

        Ok(Arc::new(arrow::array::UnionArray::try_new(
            fields.clone(),
            ids,
            offsets,
            children,
        )?))
    }

    pub fn with_nulls(&self, _nulls: Option<arrow::buffer::NullBuffer>) -> DaftResult<Self> {
        Ok(Self::new(
            self.field.clone(),
            self.ids.clone(),
            self.children.clone(),
            self.offsets.clone(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::Array;
    use common_error::DaftResult;
    use daft_schema::union_mode::UnionMode;

    use super::*;
    use crate::{
        array::{ListArray, StructArray, ops::from_arrow::FromArrow},
        datatypes::{DataType, Field, Float64Array, Int32Array, TimeUnit},
        series::IntoSeries,
    };

    fn make_sparse_union() -> UnionArray {
        // Two children: Int32 ("a") and Float64 ("b"), type IDs [0, 1]
        // ids buffer selects alternating children across 4 rows
        let child_a = Int32Array::from_vec("a", vec![1, 2, 3, 4]).into_series();
        let child_b = Float64Array::from_vec("b", vec![10.0, 20.0, 30.0, 40.0]).into_series();

        let dtype = DataType::Union(
            vec![
                Field::new("a", DataType::Int32),
                Field::new("b", DataType::Float64),
            ],
            vec![0, 1],
            UnionMode::Sparse,
        );
        UnionArray::new(
            Field::new("test", dtype),
            vec![0i8, 1, 0, 1],
            vec![child_a, child_b],
            None,
        )
    }

    fn make_dense_union() -> UnionArray {
        // Two children: Int32 ("a") and Float64 ("b"), type IDs [0, 1]
        // Dense: each child only holds its own values; offsets index into child arrays
        let child_a = Int32Array::from_vec("a", vec![1, 2]).into_series();
        let child_b = Float64Array::from_vec("b", vec![10.0, 20.0]).into_series();

        let dtype = DataType::Union(
            vec![
                Field::new("a", DataType::Int32),
                Field::new("b", DataType::Float64),
            ],
            vec![0, 1],
            UnionMode::Dense,
        );
        UnionArray::new(
            Field::new("test", dtype),
            vec![0i8, 1, 0, 1],
            vec![child_a, child_b],
            Some(vec![0i32, 0, 1, 1]),
        )
    }

    #[test]
    fn test_arrow_roundtrip_sparse_union() -> DaftResult<()> {
        let arr = make_sparse_union();

        let arrow_arr = arr.to_arrow()?;
        let new_arr = UnionArray::from_arrow(arr.field().clone(), arrow_arr)?;

        assert_eq!(arr.field(), new_arr.field());
        assert_eq!(arr.ids(), new_arr.ids());
        assert_eq!(arr.offsets(), new_arr.offsets());
        assert_eq!(arr.children, new_arr.children);

        Ok(())
    }

    #[test]
    fn test_arrow_roundtrip_dense_union() -> DaftResult<()> {
        let arr = make_dense_union();

        let arrow_arr = arr.to_arrow()?;
        let new_arr = UnionArray::from_arrow(arr.field().clone(), arrow_arr)?;

        assert_eq!(arr.field(), new_arr.field());
        assert_eq!(arr.ids(), new_arr.ids());
        assert_eq!(arr.offsets(), new_arr.offsets());
        assert_eq!(arr.children, new_arr.children);

        Ok(())
    }

    #[test]
    fn test_arrow_roundtrip_sparse_union_empty() -> DaftResult<()> {
        let dtype = DataType::Union(
            vec![
                Field::new("a", DataType::Int32),
                Field::new("b", DataType::Float64),
            ],
            vec![0, 1],
            UnionMode::Sparse,
        );
        let arr = UnionArray::new(
            Field::new("test", dtype),
            vec![],
            vec![
                Int32Array::from_vec("a", vec![]).into_series(),
                Float64Array::from_vec("b", vec![]).into_series(),
            ],
            None,
        );

        let arrow_arr = arr.to_arrow()?;
        let new_arr = UnionArray::from_arrow(arr.field().clone(), arrow_arr)?;

        assert_eq!(arr.field(), new_arr.field());
        assert_eq!(arr.ids(), new_arr.ids());
        assert_eq!(arr.offsets(), new_arr.offsets());
        assert!(new_arr.is_empty());

        Ok(())
    }

    #[test]
    fn test_arrow_roundtrip_union_with_list_child() -> DaftResult<()> {
        // Child "a" is List(Int32), child "b" is Float64
        let list_child = ListArray::from_series(
            "a",
            vec![
                Some(Int32Array::from_vec("a", vec![1, 2]).into_series()),
                Some(Int32Array::from_vec("a", vec![3]).into_series()),
                Some(Int32Array::from_vec("a", vec![4, 5]).into_series()),
                Some(Int32Array::from_vec("a", vec![6]).into_series()),
            ],
        )?
        .into_series();
        let scalar_child = Float64Array::from_vec("b", vec![10.0, 20.0, 30.0, 40.0]).into_series();

        let dtype = DataType::Union(
            vec![
                Field::new("a", DataType::List(Box::new(DataType::Int32))),
                Field::new("b", DataType::Float64),
            ],
            vec![0, 1],
            UnionMode::Sparse,
        );
        let arr = UnionArray::new(
            Field::new("test", dtype),
            vec![0i8, 1, 0, 1],
            vec![list_child, scalar_child],
            None,
        );

        let arrow_arr = arr.to_arrow()?;
        let new_arr = UnionArray::from_arrow(arr.field().clone(), arrow_arr)?;

        assert_eq!(arr.field(), new_arr.field());
        assert_eq!(arr.ids(), new_arr.ids());
        assert_eq!(arr.offsets(), new_arr.offsets());
        assert_eq!(arr.children, new_arr.children);

        Ok(())
    }

    #[test]
    fn test_arrow_roundtrip_union_with_struct_child() -> DaftResult<()> {
        // Child "a" is Struct({x: Int32, y: Float64}), child "b" is Int32
        // Dense union: type_ids = [0, 1, 0, 1], offsets = [0, 0, 1, 1]
        // so "a" child has 2 rows, "b" child has 2 rows
        let struct_dtype = DataType::Struct(vec![
            Field::new("x", DataType::Int32),
            Field::new("y", DataType::Float64),
        ]);
        let struct_child = StructArray::new(
            Field::new("a", struct_dtype.clone()),
            vec![
                Int32Array::from_vec("x", vec![1, 3]).into_series(),
                Float64Array::from_vec("y", vec![1.0, 3.0]).into_series(),
            ],
            None,
        )
        .into_series();
        let scalar_child = Int32Array::from_vec("b", vec![10, 30]).into_series();

        let dtype = DataType::Union(
            vec![
                Field::new("a", struct_dtype),
                Field::new("b", DataType::Int32),
            ],
            vec![0, 1],
            UnionMode::Dense,
        );
        let arr = UnionArray::new(
            Field::new("test", dtype),
            vec![0i8, 1, 0, 1],
            vec![struct_child, scalar_child],
            Some(vec![0i32, 0, 1, 1]),
        );

        let arrow_arr = arr.to_arrow()?;
        let new_arr = UnionArray::from_arrow(arr.field().clone(), arrow_arr)?;

        assert_eq!(arr.field(), new_arr.field());
        assert_eq!(arr.ids(), new_arr.ids());
        assert_eq!(arr.offsets(), new_arr.offsets());
        assert_eq!(arr.children, new_arr.children);

        Ok(())
    }

    fn i32s(v: &[Option<i32>]) -> Series {
        Int32Array::from_iter(Field::new("a", DataType::Int32), v.iter().copied()).into_series()
    }

    fn f64s(v: &[Option<f64>]) -> Series {
        Float64Array::from_iter(Field::new("b", DataType::Float64), v.iter().copied()).into_series()
    }

    fn u_dtype(ids: Vec<i8>, mode: UnionMode) -> DataType {
        let f = Field::new;
        let fields = match ids.len() {
            1 => vec![f("a", DataType::Int32)],
            _ => vec![f("a", DataType::Int32), f("b", DataType::Float64)],
        };
        DataType::Union(fields, ids, mode)
    }

    fn assert_roundtrip(arr: &UnionArray) -> DaftResult<ArrayRef> {
        let arrow_arr = arr.to_arrow()?;
        assert!(arrow_arr.to_data().validate_full().is_ok());
        let rt = UnionArray::from_arrow(arr.field().clone(), arrow_arr.clone())?;
        assert_eq!(arr.field(), rt.field());
        assert_eq!(arr.ids(), rt.ids());
        assert_eq!(arr.offsets(), rt.offsets());
        for (a, b) in arr.children.iter().zip(&rt.children) {
            assert_eq!(a.field(), b.field());
            assert_eq!(a.to_arrow()?.to_data(), b.to_arrow()?.to_data());
        }
        Ok(arrow_arr)
    }

    fn assert_valid_nulls(arr: &UnionArray, expected: &[bool]) -> DaftResult<()> {
        let arrow_arr = arr.to_arrow()?;
        assert!(arrow_arr.to_data().validate_full().is_ok());
        let got: Vec<bool> = match arrow_arr.logical_nulls() {
            Some(n) => (0..arrow_arr.len()).map(|i| n.is_valid(i)).collect(),
            None => vec![true; arrow_arr.len()],
        };
        assert_eq!(got, expected);
        Ok(())
    }

    fn mk_u(dt: DataType, ids: Vec<i8>, ch: Vec<Series>, off: Option<Vec<i32>>) -> UnionArray {
        UnionArray::new(Field::new("u", dt), ids, ch, off)
    }

    #[test]
    fn test_to_arrow_rejects_dense_invalid_offsets() {
        let (child, dt) = (i32s(&[Some(1), None]), u_dtype(vec![0], UnionMode::Dense));
        for off in [1_000_000, -1, i32::MIN, 2, i32::MAX] {
            let u = mk_u(dt.clone(), vec![0], vec![child.clone()], Some(vec![off]));
            assert!(u.to_arrow().is_err(), "dense offset {off}");
        }
        assert!(
            mk_u(dt, vec![0], vec![i32s(&[])], Some(vec![0]))
                .to_arrow()
                .is_err()
        );
    }

    #[test]
    fn test_to_arrow_rejects_invalid_type_ids_modes_and_mutated_fields() {
        let (ch, d1) = (
            i32s(&[Some(1), Some(2)]),
            u_dtype(vec![0], UnionMode::Dense),
        );
        let (s1, s2) = (
            u_dtype(vec![0], UnionMode::Sparse),
            u_dtype(vec![0, 1], UnionMode::Sparse),
        );
        for bad in [1i8, -1, i8::MIN] {
            assert!(
                mk_u(d1.clone(), vec![bad], vec![ch.clone()], Some(vec![0]))
                    .to_arrow()
                    .is_err()
            );
        }
        for bad in [2i8, -1, i8::MIN] {
            let c = vec![ch.clone(), f64s(&[Some(1.0), Some(2.0)])];
            assert!(mk_u(s2.clone(), vec![bad, 0], c, None).to_arrow().is_err());
        }
        let mut missing_off = mk_u(s1, vec![0, 0], vec![ch.clone()], None);
        missing_off.field = Arc::new(Field::new("u", d1.clone()));
        assert!(missing_off.to_arrow().is_err());
        let mismatched = UnionArray {
            field: Arc::new(Field::new("u", d1)),
            children: vec![ch],
            ids: vec![0, 0],
            offsets: Some(vec![0]),
            id_map: [0; 128],
        };
        assert!(mismatched.to_arrow().is_err());
        let mut short_child = make_sparse_union();
        short_child.children[0] = i32s(&[Some(1), Some(2)]);
        assert!(short_child.to_arrow().is_err());
        let mut unexpected_off = make_dense_union();
        unexpected_off.field = Arc::new(Field::new("test", s2));
        assert!(unexpected_off.to_arrow().is_err());
        let mut non_union = make_dense_union();
        non_union.field = Arc::new(Field::new("u", DataType::Int32));
        assert!(matches!(non_union.to_arrow(), Err(DaftError::TypeError(_))));
        let mut wrong_count = make_dense_union();
        wrong_count.children.clear();
        assert!(wrong_count.to_arrow().is_err());
        let mut wrong_dtype = make_dense_union();
        wrong_dtype.children[0] = Float64Array::from_vec("a", vec![1.0, 2.0]).into_series();
        assert!(wrong_dtype.to_arrow().is_err());
    }

    #[test]
    fn test_to_arrow_valid_dense_and_sparse_unions_validate_and_logical_nulls() -> DaftResult<()> {
        let d_dt = u_dtype(vec![0, 1], UnionMode::Dense);
        let d_ch = vec![i32s(&[Some(1), None]), f64s(&[None, Some(20.0)])];
        let dense = mk_u(d_dt.clone(), vec![0, 1, 0, 1], d_ch, Some(vec![0, 0, 1, 1]));
        assert_valid_nulls(&dense, &[true, false, false, true])?;
        assert_valid_nulls(&dense.slice(1, 3)?, &[false, false])?;
        assert_valid_nulls(&dense.slice(0, 0)?, &[])?;
        assert_valid_nulls(
            &mk_u(d_dt, vec![], vec![i32s(&[]), f64s(&[])], Some(vec![])),
            &[],
        )?;
        let s_ch = vec![
            i32s(&[Some(1), None, None, Some(4)]),
            f64s(&[None, None, Some(30.0), Some(40.0)]),
        ];
        let sparse = mk_u(
            u_dtype(vec![0, 1], UnionMode::Sparse),
            vec![0, 1, 0, 1],
            s_ch,
            None,
        );
        assert_valid_nulls(&sparse, &[true, false, false, true])?;
        assert_valid_nulls(&sparse.slice(1, 4)?, &[false, false, true])?;
        Ok(())
    }

    #[test]
    fn test_to_arrow_non_contiguous_and_nonzero_type_ids() -> DaftResult<()> {
        let ch = vec![i32s(&[Some(1), None]), f64s(&[None, Some(20.0)])];
        for (tids, rids, bads) in [
            (vec![2, 5], vec![2, 5, 2, 5], vec![0, 3]),
            (vec![10, 0], vec![10, 0, 10, 0], vec![5]),
        ] {
            let dt = u_dtype(tids, UnionMode::Dense);
            let arr = mk_u(dt.clone(), rids, ch.clone(), Some(vec![0, 0, 1, 1]));
            assert_valid_nulls(&arr, &[true, false, false, true])?;
            assert_roundtrip(&arr)?;
            for bad in bads {
                assert!(
                    mk_u(dt.clone(), vec![bad], ch.clone(), Some(vec![0]))
                        .to_arrow()
                        .is_err()
                );
            }
        }
        let single = mk_u(
            u_dtype(vec![5], UnionMode::Dense),
            vec![5],
            vec![i32s(&[Some(42), None])],
            Some(vec![0]),
        );
        let arrow_arr = assert_roundtrip(&single)?;
        let val = arrow_arr
            .as_any()
            .downcast_ref::<arrow::array::UnionArray>()
            .unwrap()
            .value(0);
        assert_eq!(
            val.as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap()
                .value(0),
            42
        );
        // Do not assert Arrow 59.0.0 logical_nulls() here: upstream hardcodes type_id = 0 on 1-child dense unions.
        Ok(())
    }

    #[test]
    fn test_to_arrow_logical_extension_and_nested_children() -> DaftResult<()> {
        let ext = DataType::Extension(
            "test.ext".to_string(),
            Box::new(DataType::Int32),
            Some("meta".to_string()),
        );
        let map_dt = DataType::Map {
            key: Box::new(DataType::Utf8),
            value: Box::new(DataType::Int32),
        };
        let children = vec![
            Series::full_null("d", &DataType::Date, 1),
            Series::full_null("ts", &DataType::Timestamp(TimeUnit::Microseconds, None), 1),
            Series::full_null("dec", &DataType::Decimal128(10, 2), 1),
            Series::full_null("uid", &DataType::Uuid, 1),
            Series::from_arrow(
                Field::new("ext", ext),
                Arc::new(arrow::array::Int32Array::from(vec![Some(7)])),
            )?,
            Series::full_null(
                "fst",
                &DataType::FixedShapeTensor(Box::new(DataType::Int32), vec![2]),
                1,
            ),
            Series::full_null("m", &map_dt, 1),
            Series::full_null("n", &DataType::Null, 1),
        ];
        let fields: Vec<Field> = children.iter().map(|s| s.field().clone()).collect();
        let tids: Vec<i8> = (0..children.len() as i8).collect();
        let dt = DataType::Union(fields, tids.clone(), UnionMode::Dense);
        assert_roundtrip(&mk_u(dt, tids, children, Some(vec![0; 8])))?;
        Ok(())
    }
}
