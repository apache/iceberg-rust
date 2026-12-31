// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, StructArray, make_array};
use arrow_buffer::NullBuffer;
use arrow_cast::cast;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};

use crate::arrow::schema::{schema_to_arrow_schema, try_get_field_id_from_metadata};
use crate::error::{Result, invalid_data};
use crate::spec::Schema as IcebergSchema;
use crate::{Error, ErrorKind};

/// Projects fields with the field IDs provided at construction from a batch's columns,
/// including fields nested in structs.
///
/// Columns are found by position rather than by field id or name,
/// so a batch must have the columns of the schema provided at construction in the same order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordBatchProjector {
    // A vector of vectors, where each inner vector represents the index path to access a specific field in a nested structure.
    // E.g. [[0], [1, 2]] means the first field is accessed directly from the first column,
    // while the second field is accessed from the second column and then from its third subcolumn (second column must be a struct column).
    field_indices: Vec<Vec<usize>>,
    // The schema reference after projection. This schema is derived from the original schema based on the given field IDs.
    projected_schema: SchemaRef,
}

impl RecordBatchProjector {
    /// Init ArrowFieldProjector
    ///
    /// This function will iterate through the field and fetch the field from the original schema according to the field ids.
    /// The function to fetch the field id from the field is provided by `field_id_fetch_func`, return None if the field need to be skipped.
    /// This function will iterate through the nested fields if the field is a struct, `searchable_field_func` can be used to control whether
    /// iterate into the nested fields.
    pub(crate) fn new<F1, F2>(
        original_schema: SchemaRef,
        field_ids: &[i32],
        field_id_fetch_func: F1,
        searchable_field_func: F2,
    ) -> Result<Self>
    where
        F1: Fn(&Field) -> Result<Option<i64>>,
        F2: Fn(&Field) -> bool,
    {
        let mut field_indices = Vec::with_capacity(field_ids.len());
        let mut fields = Vec::with_capacity(field_ids.len());
        for &id in field_ids {
            let mut field_index = vec![];
            let field = Self::fetch_field_index(
                original_schema.fields(),
                &mut field_index,
                id as i64,
                &field_id_fetch_func,
                &searchable_field_func,
            )?
            .ok_or_else(|| {
                Error::new(ErrorKind::Unexpected, "Field not found")
                    .with_context("field_id", id.to_string())
            })?;
            fields.push(field.clone());
            field_indices.push(field_index);
        }
        let delete_arrow_schema = Arc::new(Schema::new(fields));
        Ok(Self {
            field_indices,
            projected_schema: delete_arrow_schema,
        })
    }

    /// Create RecordBatchProjector using Iceberg schema.
    ///
    /// This constructor converts the Iceberg schema to Arrow schema with field ID metadata,
    /// then uses the standard field ID lookup for projection.
    ///
    /// # Arguments
    /// * `iceberg_schema` - The Iceberg schema for field ID mapping  
    /// * `target_field_ids` - The field IDs to project
    pub fn from_iceberg_schema(
        iceberg_schema: Arc<IcebergSchema>,
        target_field_ids: &[i32],
    ) -> Result<Self> {
        let arrow_schema_with_ids = Arc::new(schema_to_arrow_schema(&iceberg_schema)?);

        let field_id_fetch_func = |field: &Field| -> Result<Option<i64>> {
            Ok(try_get_field_id_from_metadata(field)?.map(|id| id as i64))
        };

        let searchable_field_func = |_field: &Field| -> bool { true };

        Self::new(
            arrow_schema_with_ids,
            target_field_ids,
            field_id_fetch_func,
            searchable_field_func,
        )
    }

    fn fetch_field_index<F1, F2>(
        fields: &Fields,
        index_vec: &mut Vec<usize>,
        target_field_id: i64,
        field_id_fetch_func: &F1,
        searchable_field_func: &F2,
    ) -> Result<Option<FieldRef>>
    where
        F1: Fn(&Field) -> Result<Option<i64>>,
        F2: Fn(&Field) -> bool,
    {
        for (pos, field) in fields.iter().enumerate() {
            let id = field_id_fetch_func(field)?;
            if let Some(id) = id
                && target_field_id == id
            {
                index_vec.push(pos);
                return Ok(Some(field.clone()));
            }
            if let DataType::Struct(inner) = field.data_type()
                && searchable_field_func(field)
                && let Some(res) = Self::fetch_field_index(
                    inner,
                    index_vec,
                    target_field_id,
                    field_id_fetch_func,
                    searchable_field_func,
                )?
            {
                index_vec.push(pos);
                return Ok(Some(res));
            }
        }
        Ok(None)
    }

    /// Return the reference of projected schema
    #[cfg(test)]
    pub(crate) fn projected_schema_ref(&self) -> &SchemaRef {
        &self.projected_schema
    }

    /// Do projection with record batch
    #[cfg(test)]
    pub(crate) fn project_batch(
        &self,
        batch: arrow_array::RecordBatch,
    ) -> Result<arrow_array::RecordBatch> {
        arrow_array::RecordBatch::try_new(
            self.projected_schema.clone(),
            self.project_column(batch.columns())?,
        )
        .map_err(|err| invalid_data!("{err}"))
    }

    /// Projects the fields this projector was built for from `batch`.
    ///
    /// `batch` holds a record batch's columns without its schema, in the order of the schema
    /// provided at construction.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::DataInvalid`] if a projected column is missing from `batch`, or a
    /// column on the way to it is not a struct.
    pub fn project_column(&self, batch: &[ArrayRef]) -> Result<Vec<ArrayRef>> {
        let mut columns = Vec::with_capacity(self.field_indices.len());
        for (index_vec, field) in self
            .field_indices
            .iter()
            .zip(self.projected_schema.fields())
        {
            let column = Self::get_column_by_field_index(batch, index_vec, field.name())?;
            let column = match (column.data_type(), field.data_type()) {
                (DataType::LargeBinary, DataType::Binary) => cast(&column, &DataType::Binary)
                    .map_err(|err| {
                        invalid_data!("Failed to cast column {} to Binary", field.name())
                            .with_source(err)
                    })?,
                _ => column,
            };
            columns.push(column);
        }
        Ok(columns)
    }

    fn get_column_by_field_index(
        batch: &[ArrayRef],
        field_index: &[usize],
        leaf_name: &str,
    ) -> Result<ArrayRef> {
        let mut rev_iterator = field_index.iter().rev();
        let column_idx = *rev_iterator
            .next()
            .expect("field index path is never empty");
        let mut array = Self::column_at(batch, column_idx, leaf_name)?;
        let mut ancestor_nulls = None;
        for child_idx in rev_iterator {
            let struct_array = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    invalid_data!(
                        "Cannot project field {leaf_name}: expected a struct column, got {}",
                        array.data_type()
                    )
                })?;
            ancestor_nulls = NullBuffer::union(ancestor_nulls.as_ref(), struct_array.nulls());
            array = Self::column_at(struct_array.columns(), *child_idx, leaf_name)?;
        }
        let Some(ancestor_nulls) = ancestor_nulls else {
            // Iceberg leaf types handled here have logical_nulls() == nulls(), so no null
            // materialization is needed when no ancestor contributes nulls.
            return Ok(Arc::clone(array));
        };
        let null_buffer = NullBuffer::union(Some(&ancestor_nulls), array.logical_nulls().as_ref());
        Ok(make_array(
            array.to_data().into_builder().nulls(null_buffer).build()?,
        ))
    }

    fn column_at<'a>(
        columns: &'a [ArrayRef],
        column_idx: usize,
        leaf_name: &str,
    ) -> Result<&'a ArrayRef> {
        columns.get(column_idx).ok_or_else(|| {
            invalid_data!(
                "Cannot project field {leaf_name}: column index {column_idx} is out of bounds for length {}",
                columns.len()
            )
        })
    }
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use arrow_array::{Array, ArrayRef, Int32Array, RecordBatch, StringArray, StructArray};
    use arrow_buffer::NullBuffer;
    use arrow_schema::{DataType, Field, Fields, Schema};

    use crate::arrow::record_batch_projector::RecordBatchProjector;
    use crate::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, StructType, Type};
    use crate::{Error, ErrorKind};

    fn nested_projector() -> (RecordBatchProjector, Field, Field) {
        let leaf_field = Field::new("leaf", DataType::Int32, true);
        let inner_field = Field::new(
            "inner",
            DataType::Struct(Fields::from(vec![leaf_field.clone()])),
            true,
        );
        let outer_field = Field::new(
            "outer",
            DataType::Struct(Fields::from(vec![inner_field.clone()])),
            true,
        );
        let schema = Arc::new(Schema::new(vec![outer_field]));
        let field_id_fetch_func = |field: &Field| -> crate::Result<Option<i64>> {
            match field.name().as_str() {
                "outer" => Ok(Some(1)),
                "inner" => Ok(Some(2)),
                "leaf" => Ok(Some(3)),
                _ => Ok(None),
            }
        };
        let projector =
            RecordBatchProjector::new(schema, &[3], field_id_fetch_func, |_| true).unwrap();
        (projector, inner_field, leaf_field)
    }

    #[test]
    fn test_record_batch_projector_nested_level() {
        let inner_fields = vec![
            Field::new("inner_field1", DataType::Int32, false),
            Field::new("inner_field2", DataType::Utf8, false),
        ];
        let fields = vec![
            Field::new("field1", DataType::Int32, false),
            Field::new(
                "field2",
                DataType::Struct(Fields::from(inner_fields.clone())),
                false,
            ),
        ];
        let schema = Arc::new(Schema::new(fields));

        let field_id_fetch_func = |field: &Field| match field.name().as_str() {
            "field1" => Ok(Some(1)),
            "field2" => Ok(Some(2)),
            "inner_field1" => Ok(Some(3)),
            "inner_field2" => Ok(Some(4)),
            _ => Err(Error::new(ErrorKind::Unexpected, "Field id not found")),
        };
        let projector =
            RecordBatchProjector::new(schema.clone(), &[1, 3], field_id_fetch_func, |_| true)
                .unwrap();

        assert_eq!(projector.field_indices.len(), 2);
        assert_eq!(projector.field_indices[0], vec![0]);
        assert_eq!(projector.field_indices[1], vec![0, 1]);

        let int_array = Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef;
        let inner_int_array = Arc::new(Int32Array::from(vec![4, 5, 6])) as ArrayRef;
        let inner_string_array = Arc::new(StringArray::from(vec!["x", "y", "z"])) as ArrayRef;
        let struct_array = Arc::new(StructArray::from(vec![
            (
                Arc::new(inner_fields[0].clone()),
                inner_int_array as ArrayRef,
            ),
            (
                Arc::new(inner_fields[1].clone()),
                inner_string_array as ArrayRef,
            ),
        ])) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![int_array, struct_array]).unwrap();

        let projected_batch = projector.project_batch(batch).unwrap();
        assert_eq!(projected_batch.num_columns(), 2);
        let projected_int_array = projected_batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let projected_inner_int_array = projected_batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();

        assert_eq!(projected_int_array.values(), &[1, 2, 3]);
        assert_eq!(projected_inner_int_array.values(), &[4, 5, 6]);
    }

    #[test]
    fn test_record_batch_projector_top_level_nullable_column() {
        let iceberg_schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let projector =
            RecordBatchProjector::from_iceberg_schema(Arc::new(iceberg_schema), &[1]).unwrap();
        let input = Arc::new(Int32Array::from(vec![Some(10), None, Some(30)])) as ArrayRef;

        let projected = projector
            .project_column(std::slice::from_ref(&input))
            .unwrap();
        assert!(Arc::ptr_eq(&projected[0], &input));
        let projected_array = projected[0].as_any().downcast_ref::<Int32Array>().unwrap();

        assert_eq!(projected_array.value(0), 10);
        assert_eq!(projected_array.null_count(), 1);
        assert!(projected_array.is_null(1));
        assert_eq!(projected_array.value(2), 30);
    }

    #[test]
    fn test_record_batch_projector_nested_nullable_leaf_without_parent_nulls() {
        let (projector, inner_field, leaf_field) = nested_projector();
        let leaf = Arc::new(Int32Array::from(vec![Some(10), None, Some(30)])) as ArrayRef;
        let inner = Arc::new(StructArray::new(
            Fields::from(vec![leaf_field]),
            vec![leaf.clone()],
            None,
        )) as ArrayRef;
        let outer = Arc::new(StructArray::new(
            Fields::from(vec![inner_field]),
            vec![inner],
            None,
        )) as ArrayRef;

        let projected = projector.project_column(&[outer]).unwrap();
        assert!(Arc::ptr_eq(&projected[0], &leaf));
    }

    #[test]
    fn test_record_batch_projector_nested_all_valid_slice_reuses_leaf() {
        let (projector, inner_field, leaf_field) = nested_projector();
        let leaf = Arc::new(Int32Array::from(vec![Some(0), Some(10), None, Some(30)])) as ArrayRef;
        let inner = Arc::new(StructArray::new(
            Fields::from(vec![leaf_field]),
            vec![leaf],
            None,
        )) as ArrayRef;
        let outer = StructArray::new(
            Fields::from(vec![inner_field]),
            vec![inner],
            Some(NullBuffer::from(vec![false, true, true, true])),
        )
        .slice(1, 3);
        assert_eq!(outer.null_count(), 0);
        assert!(outer.nulls().is_some());

        let sliced_inner = outer
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let sliced_leaf = sliced_inner.column(0).clone();
        let projected = projector
            .project_column(&[Arc::new(outer) as ArrayRef])
            .unwrap();
        assert!(Arc::ptr_eq(&projected[0], &sliced_leaf));
    }

    #[test]
    fn test_record_batch_projector_propagates_nested_parent_nulls() {
        let (projector, inner_field, leaf_field) = nested_projector();
        let leaf = Arc::new(Int32Array::from(vec![Some(10), Some(20), Some(30), None])) as ArrayRef;
        let inner = Arc::new(StructArray::new(
            Fields::from(vec![leaf_field]),
            vec![leaf],
            Some(NullBuffer::from(vec![true, true, false, true])),
        )) as ArrayRef;
        let outer = Arc::new(StructArray::new(
            Fields::from(vec![inner_field]),
            vec![inner],
            Some(NullBuffer::from(vec![true, false, true, true])),
        )) as ArrayRef;

        let projected = projector.project_column(&[outer]).unwrap();
        assert_eq!(
            projected[0].as_ref(),
            &Int32Array::from(vec![Some(10), None, None, None])
        );
    }

    #[test]
    fn test_field_not_found() {
        let inner_fields = vec![
            Field::new("inner_field1", DataType::Int32, false),
            Field::new("inner_field2", DataType::Utf8, false),
        ];

        let fields = vec![
            Field::new("field1", DataType::Int32, false),
            Field::new(
                "field2",
                DataType::Struct(Fields::from(inner_fields.clone())),
                false,
            ),
        ];
        let schema = Arc::new(Schema::new(fields));

        let field_id_fetch_func = |field: &Field| match field.name().as_str() {
            "field1" => Ok(Some(1)),
            "field2" => Ok(Some(2)),
            "inner_field1" => Ok(Some(3)),
            "inner_field2" => Ok(Some(4)),
            _ => Err(Error::new(ErrorKind::Unexpected, "Field id not found")),
        };
        let projector =
            RecordBatchProjector::new(schema.clone(), &[1, 5], field_id_fetch_func, |_| true);

        assert!(projector.is_err());
    }

    #[test]
    fn test_field_not_reachable() {
        let inner_fields = vec![
            Field::new("inner_field1", DataType::Int32, false),
            Field::new("inner_field2", DataType::Utf8, false),
        ];

        let fields = vec![
            Field::new("field1", DataType::Int32, false),
            Field::new(
                "field2",
                DataType::Struct(Fields::from(inner_fields.clone())),
                false,
            ),
        ];
        let schema = Arc::new(Schema::new(fields));

        let field_id_fetch_func = |field: &Field| match field.name().as_str() {
            "field1" => Ok(Some(1)),
            "field2" => Ok(Some(2)),
            "inner_field1" => Ok(Some(3)),
            "inner_field2" => Ok(Some(4)),
            _ => Err(Error::new(ErrorKind::Unexpected, "Field id not found")),
        };
        let projector =
            RecordBatchProjector::new(schema.clone(), &[3], field_id_fetch_func, |_| false);
        assert!(projector.is_err());

        let projector =
            RecordBatchProjector::new(schema.clone(), &[3], field_id_fetch_func, |_| true);
        assert!(projector.is_ok());
    }

    #[test]
    fn test_from_iceberg_schema() {
        let iceberg_schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(3, "age", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();

        let projector =
            RecordBatchProjector::from_iceberg_schema(Arc::new(iceberg_schema), &[1, 3]).unwrap();

        assert_eq!(projector.field_indices.len(), 2);
        assert_eq!(projector.projected_schema_ref().fields().len(), 2);
        assert_eq!(projector.projected_schema_ref().field(0).name(), "id");
        assert_eq!(projector.projected_schema_ref().field(1).name(), "age");
    }

    /// Projects `s.b` and `c` from `id: int, s: struct<a: int, b: int>, c: int`.
    fn struct_and_column_projector() -> RecordBatchProjector {
        let iceberg_schema = IcebergSchema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", PrimitiveType::Int).into(),
                NestedField::required(
                    2,
                    "s",
                    StructType::new(vec![
                        NestedField::required(3, "a", PrimitiveType::Int).into(),
                        NestedField::required(4, "b", PrimitiveType::Int).into(),
                    ]),
                )
                .into(),
                NestedField::required(5, "c", PrimitiveType::Int).into(),
            ])
            .build()
            .unwrap();
        RecordBatchProjector::from_iceberg_schema(Arc::new(iceberg_schema), &[4, 5]).unwrap()
    }

    #[rstest::rstest]
    #[case::short_batch(
        vec![
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            Arc::new(StructArray::from(vec![
                (
                    Arc::new(Field::new("a", DataType::Int32, false)),
                    Arc::new(Int32Array::from(vec![3])) as ArrayRef,
                ),
                (
                    Arc::new(Field::new("b", DataType::Int32, false)),
                    Arc::new(Int32Array::from(vec![4])) as ArrayRef,
                ),
            ])) as ArrayRef,
        ],
        "Cannot project field c: column index 2 is out of bounds for length 2"
    )]
    #[case::short_struct(
        vec![
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            Arc::new(StructArray::from(vec![(
                Arc::new(Field::new("a", DataType::Int32, false)),
                Arc::new(Int32Array::from(vec![3])) as ArrayRef,
            )])) as ArrayRef,
            Arc::new(Int32Array::from(vec![5])) as ArrayRef,
        ],
        "Cannot project field b: column index 1 is out of bounds for length 1"
    )]
    #[case::not_a_struct(
        vec![
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            Arc::new(Int32Array::from(vec![2])) as ArrayRef,
            Arc::new(Int32Array::from(vec![5])) as ArrayRef,
        ],
        "Cannot project field b: expected a struct column, got Int32"
    )]
    fn test_project_column_errors(#[case] columns: Vec<ArrayRef>, #[case] expected: &str) {
        let projector = struct_and_column_projector();

        let err = projector.project_column(&columns).unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert_eq!(err.message(), expected);
    }
}
