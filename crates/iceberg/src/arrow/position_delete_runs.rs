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

//! Decoding of `(file_path, pos)` record batches, shared by the position delete reader and writer.

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, RecordBatch};

use crate::Result;
use crate::error::invalid_data;

/// Groups contiguous rows of the same `file_path`, yielding each run's path and positions.
///
/// Rows may be in any order, so a path can have several runs, and positions can repeat.
///
/// # Errors
///
/// Returns [`ErrorKind::DataInvalid`](crate::ErrorKind::DataInvalid), before yielding any run, if
/// the first two columns are not `Utf8` and `Int64`, or hold a null or a negative position.
pub(crate) fn position_delete_runs(
    batch: &RecordBatch,
) -> Result<impl Iterator<Item = (&str, impl Iterator<Item = u64>)>> {
    let Some(paths) = batch.column(0).as_string_opt::<i32>() else {
        return Err(invalid_data!(
            "Could not downcast file paths array to StringArray"
        ));
    };
    let Some(positions) = batch.column(1).as_primitive_opt::<Int64Type>() else {
        return Err(invalid_data!(
            "Could not downcast positions array to Int64Array"
        ));
    };
    if paths.null_count() > 0 || positions.null_count() > 0 {
        return Err(invalid_data!("null values in position deletes"));
    }
    let positions = positions.values();
    if let Some(row) = positions.iter().position(|pos| *pos < 0) {
        return Err(invalid_data!(
            "negative position in position deletes for {}: {}",
            paths.value(row),
            positions[row]
        ));
    }

    let mut start = 0;
    Ok(std::iter::from_fn(move || {
        if start == paths.len() {
            return None;
        }
        let path = paths.value(start);
        let end = (start + 1..paths.len())
            .find(|row| paths.value(*row) != path)
            .unwrap_or(paths.len());
        let run = positions[start..end].iter().map(|pos| *pos as u64);
        start = end;
        Some((path, run))
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int32Array, Int64Array, LargeStringArray, StringArray};

    use super::*;
    use crate::ErrorKind;

    #[test]
    fn test_rejects_wrong_types_and_nulls() {
        let paths: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        let positions: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let large_paths: ArrayRef = Arc::new(LargeStringArray::from(vec!["a", "b"]));
        let int_positions: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
        let null_path: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None]));
        let null_position: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));

        for (paths, positions, message) in [
            (&large_paths, &positions, "file paths array"),
            (&paths, &int_positions, "positions array"),
            (&null_path, &positions, "null values"),
            (&paths, &null_position, "null values"),
        ] {
            let batch = RecordBatch::try_from_iter([
                ("file_path", paths.clone()),
                ("pos", positions.clone()),
            ])
            .unwrap();
            let error = position_delete_runs(&batch).err().unwrap();
            assert_eq!(error.kind(), ErrorKind::DataInvalid);
            assert!(error.message().contains(message), "{error}");
        }
    }
}
