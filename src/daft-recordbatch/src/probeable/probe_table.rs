use std::sync::Arc;

use common_error::{DaftError, DaftResult};
use daft_core::{
    array::ops::arrow::comparison::build_multi_array_is_equal_from_arrays,
    prelude::SchemaRef,
    utils::identity_hash_set::{IdentityBuildHasher, IndexHash},
};
use hashbrown::{HashMap, hash_map::RawEntryMut};

use super::{ArrowTableEntry, IndicesMapper, ProbeContent, Probeable, ProbeableBuilder};
use crate::{
    RecordBatch,
    probeable::probes::{LOWER_MASK, TABLE_IDX_SHIFT},
};

type Comparator = Box<dyn Fn(usize, usize) -> bool + Send + Sync>;

pub struct ProbeTable<T: ProbeContent> {
    schema: SchemaRef,
    hash_table: HashMap<IndexHash, T, IdentityBuildHasher>,
    tables: Vec<ArrowTableEntry>,
    nulls_equal: Vec<bool>,
    nans_equal: Vec<bool>,
}

impl<T: ProbeContent> ProbeTable<T> {
    const DEFAULT_SIZE: usize = 32;

    pub(crate) fn new(schema: SchemaRef, null_equal_aware: Option<&Vec<bool>>) -> DaftResult<Self> {
        let hash_table = HashMap::<IndexHash, T, IdentityBuildHasher>::with_capacity_and_hasher(
            Self::DEFAULT_SIZE,
            Default::default(),
        );
        if let Some(null_equal_aware) = null_equal_aware
            && null_equal_aware.len() != schema.len()
        {
            return Err(DaftError::InternalError(format!(
                "null_equal_aware should have the same length as the schema. Expected: {}, Found: {}",
                schema.len(),
                null_equal_aware.len()
            )));
        }
        let nulls_equal = null_equal_aware
            .cloned()
            .unwrap_or_else(|| vec![false; schema.len()]);
        let nans_equal = vec![false; schema.len()];
        Ok(Self {
            schema,
            hash_table,
            tables: vec![],
            nulls_equal,
            nans_equal,
        })
    }

    fn probe(
        &self,
        input: RecordBatch,
    ) -> DaftResult<impl Iterator<Item = Option<T::ProbeOutput<'_>>>> {
        debug_assert_eq!(self.schema.len(), input.schema.len());
        debug_assert!(
            self.schema
                .into_iter()
                .zip(input.schema.fields())
                .all(|(l, r)| l.dtype == r.dtype)
        );

        let hashes = input.hash_rows()?;

        let input_arrays = input
            .columns
            .iter()
            .map(|s| s.as_physical()?.as_materialized_series().to_arrow())
            .collect::<DaftResult<Vec<_>>>()?;

        // Comparators are built only for stored tables that a probe row's hash
        // actually matches (see `add_table`): one per stored table per probe
        // batch made probing O(T) per batch for a build side of T small
        // batches. The first is built eagerly so a key type that cannot be
        // compared fails here; all stored tables share the key schema, so the
        // lazily built ones cannot fail where it did not.
        let mut comparators: Vec<Option<Comparator>> = Vec::new();
        comparators.resize_with(self.tables.len(), || None);
        if let Some(first) = self.tables.first() {
            comparators[0] = Some(build_multi_array_is_equal_from_arrays(
                &first.0,
                &input_arrays,
                &self.nulls_equal,
                &self.nans_equal,
            )?);
        }

        // Collect needed: hashes is a local variable, so .iter() borrows it and
        // the returned iterator would reference a dropped value.
        #[allow(clippy::needless_collect)]
        let hash_vec: Vec<Option<u64>> = hashes.iter().collect();

        Ok(hash_vec
            .into_iter()
            .enumerate()
            .map(move |(idx, h)| match h {
                Some(h) => {
                    if let Some((_, indices)) = self.hash_table.raw_entry().from_hash(h, |other| {
                        h == other.hash && {
                            let other_table_idx = (other.idx >> TABLE_IDX_SHIFT) as usize;
                            let other_row_idx = (other.idx & LOWER_MASK) as usize;
                            let cmp = comparators[other_table_idx].get_or_insert_with(|| {
                                build_multi_array_is_equal_from_arrays(
                                    &self.tables[other_table_idx].0,
                                    &input_arrays,
                                    &self.nulls_equal,
                                    &self.nans_equal,
                                )
                                .expect("stored tables share the key schema of the first table")
                            });
                            cmp(other_row_idx, idx)
                        }
                    }) {
                        Some(indices.probe_out())
                    } else {
                        None
                    }
                }
                None => None,
            }))
    }

    fn add_table(&mut self, table: &RecordBatch) -> DaftResult<()> {
        // we have to cast to the join key schema
        debug_assert_eq!(table.schema, self.schema);
        let hashes = table.hash_rows()?;
        let table_idx = self.tables.len();
        let table_offset = table_idx << TABLE_IDX_SHIFT;

        debug_assert!(table_idx < (1 << (64 - TABLE_IDX_SHIFT)));
        debug_assert!(table.len() < (1 << TABLE_IDX_SHIFT));
        let current_arrays = table
            .columns
            .iter()
            .map(|s| s.as_physical()?.as_materialized_series().to_arrow())
            .collect::<DaftResult<Vec<_>>>()?;

        // Comparators against earlier tables are built only when a row's hash
        // matches a row of that table. Building one per earlier table up front
        // made a build side of T small batches cost O(T^2) comparator builds
        // (a broadcast join over a collected frame of ~1e5 batches ran for
        // hours). The self-comparator is built eagerly so a key type that
        // cannot be compared still fails here.
        let self_comparator = build_multi_array_is_equal_from_arrays(
            &current_arrays,
            &current_arrays,
            &self.nulls_equal,
            &self.nans_equal,
        )?;
        self.tables.push(ArrowTableEntry(current_arrays));

        let Self {
            hash_table,
            tables,
            nulls_equal,
            nans_equal,
            ..
        } = self;
        let current_arrays = &tables[table_idx].0;
        let mut comparators: Vec<Option<Comparator>> = Vec::new();
        comparators.resize_with(table_idx, || None);
        let mut build_error = None;

        for (i, h) in hashes.values().iter().enumerate() {
            let idx = table_offset | i;
            let entry = hash_table.raw_entry_mut().from_hash(*h, |other| {
                (*h == other.hash) && {
                    let j_table_idx = (other.idx >> TABLE_IDX_SHIFT) as usize;
                    let j_row_idx = (other.idx & LOWER_MASK) as usize;
                    if j_table_idx == table_idx {
                        return self_comparator(i, j_row_idx);
                    }
                    if comparators[j_table_idx].is_none() {
                        match build_multi_array_is_equal_from_arrays(
                            current_arrays,
                            &tables[j_table_idx].0,
                            nulls_equal,
                            nans_equal,
                        ) {
                            Ok(cmp) => comparators[j_table_idx] = Some(cmp),
                            Err(e) => {
                                build_error.get_or_insert(e);
                                return false;
                            }
                        }
                    }
                    comparators[j_table_idx]
                        .as_ref()
                        .is_some_and(|cmp| cmp(i, j_row_idx))
                }
            });
            match entry {
                RawEntryMut::Vacant(entry) => {
                    let mut val = T::default();
                    val.add_row(idx as u64);
                    entry.insert_hashed_nocheck(
                        *h,
                        IndexHash {
                            idx: idx as u64,
                            hash: *h,
                        },
                        val,
                    );
                }
                RawEntryMut::Occupied(mut entry) => {
                    entry.get_mut().add_row(idx as u64);
                }
            }
        }
        match build_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

impl<T: ProbeContent> Probeable for ProbeTable<T> {
    fn probe_indices(&'_ self, table: RecordBatch) -> DaftResult<IndicesMapper<'_>> {
        let iter = self.probe(table)?;
        let converted_iter = iter.map(|opt| T::to_indices(opt));
        Ok(IndicesMapper::new(
            Box::new(converted_iter),
            TABLE_IDX_SHIFT,
            LOWER_MASK,
        ))
    }

    fn probe_exists<'a>(
        &'a self,
        table: RecordBatch,
    ) -> DaftResult<Box<dyn Iterator<Item = bool> + 'a>> {
        let iter = self.probe(table)?;
        Ok(Box::new(iter.map(|output| output.is_some())))
    }
}

pub struct ProbeTableBuilder<T: ProbeContent>(pub ProbeTable<T>);

impl<T: ProbeContent> ProbeTableBuilder<T> {
    pub fn new(schema: SchemaRef, null_equal_aware: Option<&Vec<bool>>) -> DaftResult<Self> {
        Ok(Self(ProbeTable::new(schema, null_equal_aware)?))
    }
}

impl<T: ProbeContent> ProbeableBuilder for ProbeTableBuilder<T> {
    fn add_table(&mut self, table: &RecordBatch) -> DaftResult<()> {
        self.0.add_table(table)
    }

    fn build(self: Box<Self>) -> Arc<dyn Probeable> {
        Arc::new(self.0)
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, time::Instant};

    use daft_core::prelude::*;

    use super::*;
    use crate::probeable::{ProbeIndices, make_probeable_builder};

    fn batch(rows: &[(String, i64)]) -> RecordBatch {
        let g = Utf8Array::from_iter("g", rows.iter().map(|(s, _)| Some(s.as_str()))).into_series();
        let n = Int64Array::from_iter(
            Field::new("n", DataType::Int64),
            rows.iter().map(|(_, n)| Some(*n)),
        )
        .into_series();
        RecordBatch::from_nonempty_columns(vec![g, n]).unwrap()
    }

    fn nullable_batch(rows: &[(Option<&str>, Option<i64>)]) -> RecordBatch {
        let g = Utf8Array::from_iter("g", rows.iter().map(|(s, _)| *s)).into_series();
        let n = Int64Array::from_iter(
            Field::new("n", DataType::Int64),
            rows.iter().map(|(_, n)| *n),
        )
        .into_series();
        RecordBatch::from_nonempty_columns(vec![g, n]).unwrap()
    }

    fn schema() -> SchemaRef {
        Schema::new(vec![
            Field::new("g", DataType::Utf8),
            Field::new("n", DataType::Int64),
        ])
        .into()
    }

    /// Two-column keys over many small build batches, with keys repeated
    /// within and across batches and some hash-colliding prefixes: every probe
    /// row finds exactly the build rows a brute-force scan finds.
    #[test]
    fn probe_matches_brute_force_across_many_small_batches() {
        let key = |i: usize| (format!("k{}", i % 97), (i % 13) as i64);
        let build: Vec<Vec<(String, i64)>> = (0..400)
            .map(|b| (0..(1 + b % 3)).map(|r| key(b * 7 + r)).collect())
            .collect();
        let mut builder = ProbeTableBuilder::<ProbeIndices>::new(schema(), None).unwrap();
        for rows in &build {
            builder.add_table(&batch(rows)).unwrap();
        }
        let table = Box::new(builder).build();

        let probe_rows: Vec<(String, i64)> =
            (0..600).map(key).chain([("absent".into(), 0)]).collect();
        let got: Vec<BTreeSet<(u32, u64)>> = table
            .probe_indices(batch(&probe_rows))
            .unwrap()
            .make_iter()
            .map(|m| m.map(|it| it.collect()).unwrap_or_default())
            .collect();
        for (p, row) in probe_rows.iter().enumerate() {
            let want: BTreeSet<(u32, u64)> = build
                .iter()
                .enumerate()
                .flat_map(|(t, rows)| {
                    rows.iter()
                        .enumerate()
                        .filter(|(_, r)| *r == row)
                        .map(move |(i, _)| (t as u32, i as u64))
                })
                .collect();
            assert_eq!(got[p], want, "probe row {p}: {row:?}");
        }
        let exists: Vec<bool> = table.probe_exists(batch(&probe_rows)).unwrap().collect();
        assert_eq!(
            exists,
            got.iter().map(|s| !s.is_empty()).collect::<Vec<_>>()
        );
    }

    #[test]
    fn probe_respects_per_column_null_equality_across_batches() {
        let rows = [
            (Some("x"), Some(1)),
            (None, Some(2)),
            (Some("x"), None),
            (None, None),
        ];
        for (string_nulls_equal, int_nulls_equal) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let nulls_equal = vec![string_nulls_equal, int_nulls_equal];
            let mut builder =
                ProbeTableBuilder::<ProbeIndices>::new(schema(), Some(&nulls_equal)).unwrap();
            builder.add_table(&nullable_batch(&rows)).unwrap();
            builder.add_table(&nullable_batch(&rows)).unwrap();
            let table = Box::new(builder).build();

            let got: Vec<BTreeSet<(u32, u64)>> = table
                .probe_indices(nullable_batch(&rows))
                .unwrap()
                .make_iter()
                .map(|m| m.map(|it| it.collect()).unwrap_or_default())
                .collect();
            let expected: Vec<BTreeSet<(u32, u64)>> = [
                (true, 0),
                (string_nulls_equal, 1),
                (int_nulls_equal, 2),
                (string_nulls_equal && int_nulls_equal, 3),
            ]
            .into_iter()
            .map(|(matches, row)| {
                if matches {
                    BTreeSet::from([(0, row), (1, row)])
                } else {
                    BTreeSet::new()
                }
            })
            .collect();
            assert_eq!(got, expected, "null equality: {nulls_equal:?}");
        }
    }

    #[test]
    fn probe_handles_empty_batches_and_repeated_calls() {
        let empty =
            Box::new(ProbeTableBuilder::<ProbeIndices>::new(schema(), None).unwrap()).build();
        assert_eq!(
            empty
                .probe_exists(nullable_batch(&[(Some("x"), Some(1))]))
                .unwrap()
                .collect::<Vec<_>>(),
            vec![false]
        );

        let mut builder = ProbeTableBuilder::<ProbeIndices>::new(schema(), None).unwrap();
        for rows in [
            vec![],
            vec![(Some("x"), Some(1))],
            vec![],
            vec![(Some("x"), Some(1)), (Some("y"), Some(2))],
        ] {
            builder.add_table(&nullable_batch(&rows)).unwrap();
        }
        let table = Box::new(builder).build();
        for rows in [
            vec![(Some("y"), Some(2)), (Some("x"), Some(1))],
            vec![(Some("y"), Some(2)), (Some("x"), Some(1))],
        ] {
            let got: Vec<BTreeSet<(u32, u64)>> = table
                .probe_indices(nullable_batch(&rows))
                .unwrap()
                .make_iter()
                .map(|m| m.map(|it| it.collect()).unwrap_or_default())
                .collect();
            assert_eq!(
                got,
                vec![BTreeSet::from([(3, 1)]), BTreeSet::from([(1, 0), (3, 0)])]
            );
        }
    }

    /// Building from T one-row batches used to build a comparator against
    /// every earlier batch, O(T^2): 8,000 batches took ~11 s in release, so
    /// 40,000 would take minutes. Now comparators exist only for batches a
    /// hash actually matches, so this is linear and well under the bound.
    #[test]
    fn build_and_probe_scale_linearly_in_batch_count() {
        let n = 40_000;
        let start = Instant::now();
        let mut builder = make_probeable_builder(schema(), None, true).unwrap();
        for i in 0..n {
            builder
                .add_table(&batch(&[(format!("k{i}"), i as i64)]))
                .unwrap();
        }
        let table = builder.build();
        let probe_rows: Vec<(String, i64)> = (0..n).map(|i| (format!("k{i}"), i as i64)).collect();
        let matched = table
            .probe_exists(batch(&probe_rows))
            .unwrap()
            .filter(|b| *b)
            .count();
        assert_eq!(matched, n);
        assert!(
            start.elapsed().as_secs() < 30,
            "build + probe of {n} one-row batches took {:?}",
            start.elapsed()
        );
    }
}
