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

//! Reads with `ArrowReaderOptions::dictionary_field_ids`.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int8Type, Int32Type};
use arrow_array::{ArrayRef, DictionaryArray, Int32Array, RecordBatch, StringArray};
use arrow_cast::cast;
use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use arrow_select::concat::concat_batches;
use futures::TryStreamExt;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet::basic::ConvertedType;
use parquet::file::properties::WriterProperties;
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::SchemaDescriptor;
use rstest::rstest;
use tempfile::TempDir;

use super::{ArrowReaderBuilder, ArrowReaderOptions};
use crate::arrow::schema::dictionary_string_type;
use crate::expr::{Bind, Predicate, Reference};
use crate::io::FileIO;
use crate::scan::{FileScanTask, FileScanTaskDeleteFile, FileScanTaskStream};
use crate::spec::{
    DataContentType, DataFileFormat, Datum, Literal, NestedField, PartitionSpec, PrimitiveType,
    Schema, SchemaRef, Struct, StructType, Transform, Type,
};
use crate::test_utils::test_runtime;
use crate::{Error, ErrorKind, Result};

/// Data files hold fields 1 `id` and 2 `name`. Fields 3 `added`, 4 `defaulted`
/// (initial default "d"), 5 `region` and 6 `nested` (with string child 7) are absent.
fn table_schema() -> SchemaRef {
    let string = || Type::Primitive(PrimitiveType::String);
    let nested = StructType::new(vec![NestedField::optional(7, "inner", string()).into()]);
    Arc::new(
        Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(2, "name", string()).into(),
                NestedField::optional(3, "added", string()).into(),
                NestedField::optional(4, "defaulted", string())
                    .with_initial_default(Literal::string("d"))
                    .into(),
                NestedField::optional(5, "region", string()).into(),
                NestedField::optional(6, "nested", Type::Struct(nested)).into(),
            ])
            .build()
            .unwrap(),
    )
}

fn field(name: &str, data_type: DataType, nullable: bool, id: i32) -> Field {
    Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
        PARQUET_FIELD_ID_META_KEY.to_string(),
        id.to_string(),
    )]))
}

/// Five distinct values, with a null every seventh row.
fn names() -> Vec<Option<String>> {
    (0..300)
        .map(|i| (i % 7 != 0).then(|| format!("name-{}", i % 5)))
        .collect()
}

fn write_batch(path: &str, batch: &RecordBatch, props: WriterProperties) {
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

/// Writes ids 0..300 and `names()`, with the string column dictionary-encoded or plain.
fn write_data_file(dir: &TempDir, file: &str, dictionary: bool) -> String {
    let schema = Arc::new(ArrowSchema::new(vec![
        field("id", DataType::Int32, false, 1),
        field("name", DataType::Utf8, true, 2),
    ]));
    let batch = RecordBatch::try_new(schema, vec![
        Arc::new(Int32Array::from_iter_values(0..300)) as ArrayRef,
        Arc::new(StringArray::from(names())),
    ])
    .unwrap();
    let path = format!("{}/{file}", dir.path().to_str().unwrap());
    let props = WriterProperties::builder()
        .set_dictionary_enabled(dictionary)
        .set_max_row_group_row_count(Some(100))
        .build();
    write_batch(&path, &batch, props);
    path
}

fn task_with_schema(
    path: &str,
    schema: SchemaRef,
    project: Vec<i32>,
    predicate: Option<Predicate>,
) -> FileScanTask {
    FileScanTask::builder()
        .with_file_size_in_bytes(std::fs::metadata(path).unwrap().len())
        .with_start(0)
        .with_length(0)
        .with_data_file_path(path.to_string())
        .with_data_file_format(DataFileFormat::Parquet)
        .with_schema(schema.clone())
        .with_project_field_ids(project)
        .with_predicate(predicate.map(|p| p.bind(schema, true).unwrap()))
        .with_case_sensitive(true)
        .build()
        .unwrap()
}

fn task(path: &str, project: Vec<i32>, predicate: Option<Predicate>) -> FileScanTask {
    task_with_schema(path, table_schema(), project, predicate)
}

async fn read_batches(
    options: ArrowReaderOptions,
    tasks: Vec<FileScanTask>,
) -> Result<Vec<RecordBatch>> {
    let tasks = Box::pin(futures::stream::iter(tasks.into_iter().map(Ok))) as FileScanTaskStream;
    ArrowReaderBuilder::new(FileIO::new_with_fs(), test_runtime())
        .with_options(options)
        .build()
        .read(tasks)?
        .stream()
        .try_collect()
        .await
}

fn options(dictionary_field_ids: &[i32]) -> ArrowReaderOptions {
    ArrowReaderOptions::builder()
        .with_data_file_concurrency_limit(1)
        .with_dictionary_field_ids(dictionary_field_ids.iter().copied())
        .build()
}

/// All rows read, or `None` when the reader yields no batch.
async fn read(dictionary_field_ids: &[i32], tasks: Vec<FileScanTask>) -> Option<RecordBatch> {
    let batches = read_batches(options(dictionary_field_ids), tasks)
        .await
        .unwrap();
    let first = batches.first()?;
    Some(concat_batches(&first.schema(), &batches).unwrap())
}

/// The batch's columns with dictionaries cast back to `Utf8`.
fn as_utf8(batch: &RecordBatch) -> Vec<ArrayRef> {
    batch
        .columns()
        .iter()
        .map(|c| match c.data_type() {
            DataType::Dictionary(_, _) => cast(c, &DataType::Utf8).unwrap(),
            _ => Arc::clone(c),
        })
        .collect()
}

fn column_types(batch: &RecordBatch) -> Vec<DataType> {
    batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect()
}

/// A dictionary-encoded file and a plain-encoded file with the given projection and predicate.
fn mixed_encoding_tasks(
    dir: &TempDir,
    project: &[i32],
    predicate: Option<&Predicate>,
) -> Vec<FileScanTask> {
    [
        write_data_file(dir, "dict.parquet", true),
        write_data_file(dir, "plain.parquet", false),
    ]
    .iter()
    .map(|f| task(f, project.to_vec(), predicate.cloned()))
    .collect()
}

/// The innermost iceberg error, below the reader's per-task wrapping.
fn innermost(err: &Error) -> &Error {
    let mut current = err;
    while let Some(next) =
        std::error::Error::source(current).and_then(|source| source.downcast_ref::<Error>())
    {
        current = next;
    }
    current
}

async fn read_error(dictionary_field_ids: &[i32]) -> (ErrorKind, String) {
    let dir = TempDir::new().unwrap();
    let path = write_data_file(&dir, "data.parquet", true);
    let err = read_batches(options(dictionary_field_ids), vec![task(
        &path,
        vec![1, 2],
        None,
    )])
    .await
    .unwrap_err();
    let err = innermost(&err);
    (err.kind(), err.message().to_string())
}

#[tokio::test]
async fn dictionary_type_is_the_same_in_every_batch() {
    let dir = TempDir::new().unwrap();
    let batches = read_batches(
        options(&[2, 3, 4]),
        mixed_encoding_tasks(&dir, &[1, 2, 3, 4], None),
    )
    .await
    .unwrap();

    let types: HashSet<Vec<DataType>> = batches.iter().map(column_types).collect();
    assert_eq!(
        types,
        HashSet::from([vec![
            DataType::Int32,
            dictionary_string_type(),
            dictionary_string_type(),
            dictionary_string_type(),
        ]])
    );
}

#[tokio::test]
async fn dictionary_values_match_a_utf8_read() {
    let dir = TempDir::new().unwrap();
    let tasks = mixed_encoding_tasks(&dir, &[1, 2, 3, 4], None);

    let utf8 = read(&[], tasks.clone()).await.unwrap();
    let dictionary = read(&[2, 3, 4], tasks).await.unwrap();

    assert_eq!(as_utf8(&dictionary), utf8.columns().to_vec());
}

#[tokio::test]
async fn dictionary_unlisted_string_fields_stay_utf8() {
    let dir = TempDir::new().unwrap();
    let path = write_data_file(&dir, "dict.parquet", true);

    let batch = read(&[3], vec![task(&path, vec![1, 2, 3], None)])
        .await
        .unwrap();

    assert_eq!(column_types(&batch), vec![
        DataType::Int32,
        DataType::Utf8,
        dictionary_string_type()
    ]);
}

#[tokio::test]
async fn dictionary_field_that_is_not_projected_has_no_effect() {
    let dir = TempDir::new().unwrap();
    let path = write_data_file(&dir, "dict.parquet", true);

    let batch = read(&[2], vec![task(&path, vec![1], None)]).await.unwrap();

    assert_eq!(column_types(&batch), vec![DataType::Int32]);
}

#[tokio::test]
async fn dictionary_encoded_chunks_keep_their_dictionaries() {
    let dir = TempDir::new().unwrap();
    let path = write_data_file(&dir, "dict.parquet", true);
    let options = ArrowReaderOptions::builder()
        .with_batch_size(2)
        .with_dictionary_field_ids([2])
        .build();

    let batches = read_batches(options, vec![task(&path, vec![2], None)])
        .await
        .unwrap();

    let dictionary_sizes: HashSet<usize> = batches
        .iter()
        .map(|b| b.column(0).as_dictionary::<Int32Type>().values().len())
        .collect();
    assert_eq!(dictionary_sizes, HashSet::from([5]));
}

#[tokio::test]
async fn dictionary_identity_partition_constant() {
    let dir = TempDir::new().unwrap();
    let path = write_data_file(&dir, "data.parquet", true);
    let schema = table_schema();
    let spec = Arc::new(
        PartitionSpec::builder(schema.clone())
            .with_spec_id(1)
            .add_partition_field("region", "region", Transform::Identity)
            .unwrap()
            .build()
            .unwrap(),
    );
    let partitioned = || {
        FileScanTask::builder()
            .with_file_size_in_bytes(std::fs::metadata(&path).unwrap().len())
            .with_start(0)
            .with_length(0)
            .with_data_file_path(path.clone())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema.clone())
            .with_project_field_ids(vec![1, 5])
            .with_partition_spec(Some(spec.clone()))
            .with_partition(Some(Struct::from_iter([Some(Literal::string("eu"))])))
            .with_case_sensitive(true)
            .build()
            .unwrap()
    };

    let batch = read(&[5], vec![partitioned()]).await.unwrap();

    let expected = DictionaryArray::<Int32Type>::new(
        Int32Array::from(vec![0; 300]),
        Arc::new(StringArray::from(vec!["eu"])),
    );
    assert_eq!(batch.column(1).as_dictionary::<Int32Type>(), &expected);
}

/// The writer stores `Dictionary(Int8, Utf8)` in the embedded Arrow schema, but the
/// column chunk's dictionary has more entries than `Int8` keys can address.
#[tokio::test]
async fn dictionary_embedded_arrow_dictionary_type_is_normalized() {
    let dir = TempDir::new().unwrap();
    let path = format!("{}/int8.parquet", dir.path().to_str().unwrap());
    let int8_dictionary = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
    let schema = Arc::new(ArrowSchema::new(vec![field(
        "name",
        int8_dictionary,
        true,
        2,
    )]));
    let values: Vec<String> = (0..200).map(|i| format!("value-{i}")).collect();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), schema.clone(), None).unwrap();
    for chunk in values.chunks(100) {
        let column: DictionaryArray<Int8Type> = chunk.iter().map(String::as_str).collect();
        writer
            .write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(column)]).unwrap())
            .unwrap();
    }
    writer.close().unwrap();

    let batch = read(&[2], vec![task(&path, vec![2], None)]).await.unwrap();

    assert_eq!(column_types(&batch), vec![dictionary_string_type()]);
    assert_eq!(as_utf8(&batch), vec![
        Arc::new(StringArray::from(values)) as ArrayRef
    ]);
}

#[tokio::test]
async fn dictionary_unknown_field_id_is_rejected() {
    let (kind, message) = read_error(&[99]).await;
    assert_eq!(kind, ErrorKind::DataInvalid);
    assert!(message.contains("field id 99"), "{message}");
}

#[tokio::test]
async fn dictionary_non_string_field_id_is_rejected() {
    let (kind, message) = read_error(&[1]).await;
    assert_eq!(kind, ErrorKind::FeatureUnsupported);
    assert!(message.contains("id 1,"), "{message}");
    assert!(message.contains("only string fields"), "{message}");
}

#[tokio::test]
async fn dictionary_nested_field_id_is_rejected() {
    let (kind, message) = read_error(&[7]).await;
    assert_eq!(kind, ErrorKind::FeatureUnsupported);
    assert!(message.contains("id 7,"), "{message}");
    assert!(message.contains("only top-level fields"), "{message}");
}

#[rstest]
#[case::eq(Reference::new("name").equal_to(Datum::string("name-3")))]
#[case::not_eq(Reference::new("name").not_equal_to(Datum::string("name-3")))]
#[case::is_in(Reference::new("name").is_in([Datum::string("name-0"), Datum::string("name-4")]))]
#[case::not_in(Reference::new("name").is_not_in([Datum::string("name-0"), Datum::string("name-4")]))]
#[case::starts_with(Reference::new("name").starts_with(Datum::string("name-1")))]
#[case::is_null(Reference::new("name").is_null())]
#[case::not_null(Reference::new("name").is_not_null())]
#[case::gt(Reference::new("name").greater_than(Datum::string("name-2")))]
#[case::lt(Reference::new("name").less_than(Datum::string("name-2")))]
#[tokio::test]
async fn dictionary_predicates_select_the_same_rows(#[case] predicate: Predicate) {
    let dir = TempDir::new().unwrap();
    let tasks = mixed_encoding_tasks(&dir, &[1, 2], Some(&predicate));

    let utf8 = read(&[], tasks.clone()).await.map(|b| b.columns().to_vec());
    let dictionary_batch = read(&[2], tasks).await;
    if let Some(batch) = &dictionary_batch {
        assert_eq!(column_types(batch), vec![
            DataType::Int32,
            dictionary_string_type()
        ]);
    }

    assert_eq!(dictionary_batch.map(|b| as_utf8(&b)), utf8);
}

#[tokio::test]
async fn dictionary_predicate_with_unreferenced_dictionary_field_ids() {
    let dir = TempDir::new().unwrap();
    let predicate = Reference::new("name").greater_than(Datum::string("name-2"));
    let tasks = mixed_encoding_tasks(&dir, &[1, 2, 3], Some(&predicate));

    let utf8 = read(&[], tasks.clone()).await.unwrap();
    // Fields 3 and 4 are not referenced by the predicate; field 4 is also not projected.
    let dictionary = read(&[2, 3, 4], tasks).await.unwrap();

    assert_eq!(column_types(&dictionary), vec![
        DataType::Int32,
        dictionary_string_type(),
        dictionary_string_type(),
    ]);
    assert_eq!(as_utf8(&dictionary), utf8.columns().to_vec());
}

#[tokio::test]
async fn dictionary_predicate_with_page_index_and_bloom_filters_selects_the_same_rows() {
    let dir = TempDir::new().unwrap();
    let path = format!("{}/bloom.parquet", dir.path().to_str().unwrap());
    let schema = Arc::new(ArrowSchema::new(vec![
        field("id", DataType::Int32, false, 1),
        field("name", DataType::Utf8, true, 2),
    ]));
    // Row group 0 spans ["name-0", "name-4"] without "name-3" so min/max cannot prune it,
    // forcing the bloom filter to prune it; row group 1 holds the matching "name-3" rows.
    let rg0 = RecordBatch::try_new(schema.clone(), vec![
        Arc::new(Int32Array::from_iter_values(0..100)) as ArrayRef,
        Arc::new(StringArray::from_iter_values(
            (0..100).map(|i| if i % 2 == 0 { "name-0" } else { "name-4" }),
        )),
    ])
    .unwrap();
    let rg1 = RecordBatch::try_new(schema.clone(), vec![
        Arc::new(Int32Array::from_iter_values(100..200)) as ArrayRef,
        Arc::new(StringArray::from_iter_values((0..100).map(|i| {
            match i % 3 {
                0 => "name-0",
                1 => "name-3",
                _ => "name-4",
            }
        }))),
    ])
    .unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(true)
        .set_bloom_filter_enabled(true)
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), schema, Some(props)).unwrap();
    writer.write(&rg0).unwrap();
    writer.flush().unwrap();
    writer.write(&rg1).unwrap();
    let metadata = writer.close().unwrap();
    assert_eq!(metadata.num_row_groups(), 2);
    assert!(
        metadata
            .row_groups()
            .iter()
            .all(|rg| rg.column(1).bloom_filter_offset().is_some()),
        "fixture must write bloom filters for every row group"
    );

    let predicate = Reference::new("name").equal_to(Datum::string("name-3"));
    let read_with = |dictionary_field_ids: &'static [i32]| {
        let options = ArrowReaderOptions::builder()
            .with_row_selection_enabled(true)
            .with_bloom_filter_enabled(true)
            .with_dictionary_field_ids(dictionary_field_ids.iter().copied())
            .build();
        read_batches(options, vec![task(
            &path,
            vec![1, 2],
            Some(predicate.clone()),
        )])
    };

    let utf8 = read_with(&[]).await.unwrap();
    let dictionary = read_with(&[2]).await.unwrap();

    let utf8 = concat_batches(&utf8[0].schema(), &utf8).unwrap();
    let dictionary = concat_batches(&dictionary[0].schema(), &dictionary).unwrap();
    assert_eq!(dictionary.num_rows(), 33);
    assert_eq!(column_types(&dictionary), vec![
        DataType::Int32,
        dictionary_string_type()
    ]);
    assert_eq!(as_utf8(&dictionary), utf8.columns().to_vec());
}

#[tokio::test]
async fn dictionary_equality_deletes_on_a_string_column() {
    let dir = TempDir::new().unwrap();
    let path = write_data_file(&dir, "data.parquet", true);
    let delete_schema = Arc::new(ArrowSchema::new(vec![field(
        "name",
        DataType::Utf8,
        true,
        2,
    )]));
    let deletes = RecordBatch::try_new(delete_schema, vec![Arc::new(StringArray::from(vec![
        "name-1", "name-4",
    ])) as ArrayRef])
    .unwrap();
    let delete_path = format!("{}/eq-del.parquet", dir.path().to_str().unwrap());
    write_batch(&delete_path, &deletes, WriterProperties::builder().build());
    let delete = FileScanTaskDeleteFile::builder()
        .with_file_path(delete_path.clone())
        .with_file_size_in_bytes(std::fs::metadata(&delete_path).unwrap().len())
        .with_file_type(DataContentType::EqualityDeletes)
        .with_file_format(DataFileFormat::Parquet)
        .with_partition_spec_id(0)
        .with_equality_ids(Some(vec![2]))
        .build()
        .unwrap();
    let schema = table_schema();
    let with_delete = FileScanTask::builder()
        .with_file_size_in_bytes(std::fs::metadata(&path).unwrap().len())
        .with_start(0)
        .with_length(0)
        .with_data_file_path(path.clone())
        .with_data_file_format(DataFileFormat::Parquet)
        .with_schema(schema)
        .with_project_field_ids(vec![2])
        .with_deletes(vec![delete])
        .with_case_sensitive(true)
        .build()
        .unwrap();

    let batch = read(&[2], vec![with_delete]).await.unwrap();

    let expected: Vec<Option<String>> = names()
        .into_iter()
        .filter(|n| !matches!(n.as_deref(), Some("name-1" | "name-4")))
        .collect();
    assert_eq!(as_utf8(&batch), vec![
        Arc::new(StringArray::from(expected)) as ArrayRef
    ]);
}

#[tokio::test]
async fn dictionary_renamed_and_reordered_projection_matches_field_ids() {
    let dir = TempDir::new().unwrap();
    let path = format!("{}/reordered.parquet", dir.path().to_str().unwrap());
    let int8_dict = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
    let file_schema = Arc::new(ArrowSchema::new(vec![
        field("a", int8_dict, true, 1),
        field("b", DataType::Utf8, true, 2),
    ]));
    let a_values: DictionaryArray<Int8Type> = [Some("a0"), Some("a1"), None].into_iter().collect();
    let b_values = StringArray::from(vec![Some("b0"), Some("b1"), Some("b2")]);
    let batch = RecordBatch::try_new(file_schema, vec![
        Arc::new(a_values) as ArrayRef,
        Arc::new(b_values),
    ])
    .unwrap();
    write_batch(&path, &batch, WriterProperties::builder().build());

    let evolved_schema = Arc::new(
        Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::optional(1, "renamed_a", Type::Primitive(PrimitiveType::String))
                    .into(),
                NestedField::optional(2, "b", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap(),
    );

    let out = read(&[1, 2], vec![task_with_schema(
        &path,
        evolved_schema,
        vec![2, 1],
        None,
    )])
    .await
    .unwrap();

    let field_names: Vec<&str> = out
        .schema_ref()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(field_names, vec!["b", "renamed_a"]);
    assert_eq!(column_types(&out), vec![
        dictionary_string_type(),
        dictionary_string_type()
    ]);
    assert_eq!(as_utf8(&out), vec![
        Arc::new(StringArray::from(vec![Some("b0"), Some("b1"), Some("b2")])) as ArrayRef,
        Arc::new(StringArray::from(vec![Some("a0"), Some("a1"), None])),
    ]);
}

#[rstest]
#[case::different_name("added")]
#[case::reused_name("old_col")]
#[tokio::test]
async fn dictionary_absent_projected_column_uses_default_not_dropped_column(
    #[case] added_name: &str,
) {
    let dir = TempDir::new().unwrap();
    let path = format!("{}/dropped.parquet", dir.path().to_str().unwrap());
    let file_schema = Arc::new(ArrowSchema::new(vec![field(
        "old_col",
        dictionary_string_type(),
        true,
        1,
    )]));
    let dropped: DictionaryArray<Int32Type> =
        [Some("dropped-0"), Some("dropped-1"), Some("dropped-2")]
            .into_iter()
            .collect();
    let batch = RecordBatch::try_new(file_schema, vec![Arc::new(dropped) as ArrayRef]).unwrap();
    write_batch(&path, &batch, WriterProperties::builder().build());

    let evolved_schema = Arc::new(
        Schema::builder()
            .with_schema_id(2)
            .with_fields(vec![
                NestedField::optional(3, added_name, Type::Primitive(PrimitiveType::String))
                    .with_initial_default(Literal::string("d"))
                    .into(),
            ])
            .build()
            .unwrap(),
    );

    let out = read(&[3], vec![task_with_schema(
        &path,
        evolved_schema,
        vec![3],
        None,
    )])
    .await
    .unwrap();

    assert_eq!(out.schema().field(0).name(), added_name);
    assert_eq!(column_types(&out), vec![dictionary_string_type()]);
    assert_eq!(as_utf8(&out), vec![
        Arc::new(StringArray::from(vec!["d", "d", "d"])) as ArrayRef
    ]);
}

#[tokio::test]
async fn dictionary_parquet_json_logical_type_decodes_as_utf8_dictionary() {
    let dir = TempDir::new().unwrap();
    let json_values = [
        Some(r#"{"a":1}"#),
        Some(r#"{"a":2}"#),
        None,
        Some(r#"{"a":1}"#),
    ];
    let dict_props = || {
        WriterProperties::builder()
            .set_dictionary_enabled(true)
            .build()
    };
    let json_parquet_schema = || {
        SchemaDescriptor::new(Arc::new(
            parse_message_type("message schema { OPTIONAL BYTE_ARRAY name (JSON) = 2; }").unwrap(),
        ))
    };

    let write_and_check = |file: &str,
                           batch: &RecordBatch,
                           options: ArrowWriterOptions,
                           expected_converted_type: ConvertedType| {
        let path = format!("{}/{file}", dir.path().to_str().unwrap());
        let mut writer = ArrowWriter::try_new_with_options(
            File::create(&path).unwrap(),
            batch.schema(),
            options,
        )
        .unwrap();
        writer.write(batch).unwrap();
        let meta = writer.close().unwrap();
        assert_eq!(
            meta.file_metadata()
                .schema_descr()
                .column(0)
                .converted_type(),
            expected_converted_type
        );
        path
    };

    // Case 1: Parquet LogicalType::Json without embedded Arrow metadata.
    let plain_batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![field(
            "name",
            DataType::Utf8,
            true,
            2,
        )])),
        vec![Arc::new(StringArray::from(json_values.to_vec())) as ArrayRef],
    )
    .unwrap();
    let json_path = write_and_check(
        "json_logical.parquet",
        &plain_batch,
        ArrowWriterOptions::new()
            .with_properties(dict_props())
            .with_parquet_schema(json_parquet_schema())
            .with_skip_arrow_metadata(true),
        ConvertedType::JSON,
    );

    // Case 2: Parquet LogicalType::Json with embedded Arrow Dictionary(Int32, Utf8) schema.
    let dict_array: DictionaryArray<Int32Type> = json_values.into_iter().collect();
    let dict_batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![field(
            "name",
            dictionary_string_type(),
            true,
            2,
        )])),
        vec![Arc::new(dict_array) as ArrayRef],
    )
    .unwrap();
    let embedded_dict_json_path = write_and_check(
        "json_embedded_dict.parquet",
        &dict_batch,
        ArrowWriterOptions::new()
            .with_properties(dict_props())
            .with_parquet_schema(json_parquet_schema()),
        ConvertedType::JSON,
    );

    // Case 3: Parquet UTF8 column with custom extension metadata on the direct UTF8-hint path.
    let ext_field = Field::new("name", DataType::Utf8, true).with_metadata(HashMap::from([
        (PARQUET_FIELD_ID_META_KEY.to_string(), "2".to_string()),
        (
            EXTENSION_TYPE_NAME_KEY.to_string(),
            "custom.string_ext".to_string(),
        ),
        (EXTENSION_TYPE_METADATA_KEY.to_string(), "{}".to_string()),
    ]));
    let ext_batch =
        RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![ext_field])), vec![Arc::new(
            StringArray::from(json_values.to_vec()),
        )
            as ArrayRef])
        .unwrap();
    let ext_path = write_and_check(
        "utf8_ext.parquet",
        &ext_batch,
        ArrowWriterOptions::new().with_properties(dict_props()),
        ConvertedType::UTF8,
    );

    let batch_options = ArrowReaderOptions::builder()
        .with_batch_size(2)
        .with_data_file_concurrency_limit(1)
        .with_dictionary_field_ids([2])
        .build();
    let expected = Arc::new(StringArray::from(json_values.to_vec())) as ArrayRef;
    for path in [json_path, embedded_dict_json_path, ext_path] {
        let batches = read_batches(batch_options.clone(), vec![task(&path, vec![2], None)])
            .await
            .unwrap();
        assert_eq!(batches.len(), 2);
        let first_values = batches[0].column(0).as_dictionary::<Int32Type>().values();
        let second_values = batches[1].column(0).as_dictionary::<Int32Type>().values();
        assert_eq!(first_values.len(), 2);
        assert!(Arc::ptr_eq(first_values, second_values));

        let out = concat_batches(&batches[0].schema(), &batches).unwrap();
        let field = out.schema_ref().field(0);
        assert_eq!(field.data_type(), &dictionary_string_type());
        assert_eq!(out.column(0).data_type(), &dictionary_string_type());
        assert_eq!(field.extension_type_name(), None);
        assert_eq!(field.extension_type_metadata(), None);
        assert_eq!(as_utf8(&out), vec![expected.clone()]);
    }
}

#[tokio::test]
async fn dictionary_embedded_ordered_dictionary_is_normalized_for_schema_merge() {
    let dir = TempDir::new().unwrap();
    let ordered_path = format!("{}/ordered.parquet", dir.path().to_str().unwrap());
    let ordered_field = field("name", dictionary_string_type(), true, 2).with_dict_is_ordered(true);
    let ordered_schema = Arc::new(ArrowSchema::new(vec![ordered_field]));
    let dict_values: DictionaryArray<Int32Type> =
        [Some("alpha"), Some("beta"), None].into_iter().collect();
    let ordered_batch =
        RecordBatch::try_new(ordered_schema, vec![Arc::new(dict_values) as ArrayRef]).unwrap();
    write_batch(
        &ordered_path,
        &ordered_batch,
        WriterProperties::builder().build(),
    );

    let plain_path = write_data_file(&dir, "plain.parquet", false);

    let batches = read_batches(options(&[2]), vec![
        task(&ordered_path, vec![2], None),
        task(&plain_path, vec![2], None),
    ])
    .await
    .unwrap();

    assert!(batches.len() >= 2);
    for batch in &batches {
        let field = batch.schema_ref().field(0);
        assert_eq!(field.data_type(), &dictionary_string_type());
        assert_eq!(field.dict_is_ordered(), Some(false));
    }
    let merged = ArrowSchema::try_merge(batches.iter().map(|b| b.schema().as_ref().clone()));
    assert!(merged.is_ok(), "schema merge failed: {merged:?}");
}
