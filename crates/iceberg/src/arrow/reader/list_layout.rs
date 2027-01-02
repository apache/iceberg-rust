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

//! Tells the two Parquet list layouts apart.
//!
//! A LIST group has one repeated field. In the current three-level layout that field is a
//! wrapper whose only child is the element. Older writers made the repeated field the element
//! itself (the two-level layout). The Parquet spec's backward-compatibility rules say which is
//! which:
//! <https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#backward-compatibility-rules>

use parquet::basic::{ConvertedType, Repetition};
use parquet::schema::types::Type as ParquetType;

/// Whether the repeated field of `list`, a LIST group with exactly one field, is the element
/// rather than a wrapper around it.
///
/// This follows the spec's rules in the order parquet-rs applies them (`visit_list`), which is
/// private there, so it is repeated here. Each rule is about the repeated field:
///
/// 1. Not a group, such as `repeated int32 array;`: it's the element.
/// 2. A group with several fields, such as `repeated group pair { a; b; }`: it's the element.
/// 3. A group with one repeated field, such as a list in a list: the spec calls it the element,
///    but parquet-rs reads its child as the inner list, so for the Arrow schema it's a wrapper.
///    parquet-rs also treats a repeated field annotated as a LIST as a wrapper.
/// 4. Otherwise, a group with one field named `array` or `<list>_tuple`: it's the element.
/// 5. Anything else, such as `repeated group list { optional int32 element; }`: it's a wrapper.
pub(super) fn repeated_field_is_element(list: &ParquetType) -> bool {
    let repeated = list.get_fields()[0].as_ref();
    // Rule 1.
    if repeated.is_primitive() {
        return true;
    }
    match repeated.get_fields() {
        // Rule 3.
        [child] if is_repeated(child) || is_list(repeated) => false,
        // Rules 4 and 5.
        [_] => repeated.name() == "array" || repeated.name() == format!("{}_tuple", list.name()),
        // Rule 2.
        _ => true,
    }
}

fn is_repeated(field: &ParquetType) -> bool {
    let info = field.get_basic_info();
    info.has_repetition() && info.repetition() == Repetition::REPEATED
}

/// Whether `field` is annotated as a LIST. A LIST logical type always comes with the LIST
/// converted type.
fn is_list(field: &ParquetType) -> bool {
    field.get_basic_info().converted_type() == ConvertedType::LIST
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::DataType;
    use parquet::arrow::parquet_to_arrow_schema;
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    use super::repeated_field_is_element;

    /// Checks the rule for the repeated field of `l`, a LIST group, and that parquet-rs agrees:
    /// it names the Arrow element after the repeated field when that is the element, and after
    /// its child when the repeated field is a wrapper.
    #[rstest::rstest]
    // Rule 1: not a group.
    #[case::primitive_array("repeated int32 array;", true)]
    #[case::primitive_list("repeated int32 list;", true)]
    #[case::primitive_element("repeated int32 element;", true)]
    // Rule 2: a group with several fields, whatever its name.
    #[case::several_fields("repeated group pair { optional int32 x; optional int32 y; }", true)]
    #[case::several_fields_list(
        "repeated group list { optional int32 x; optional int32 y; }",
        true
    )]
    // Rule 3: a group with one repeated field, or annotated as a LIST.
    #[case::repeated_child("repeated group array { repeated int32 item; }", false)]
    #[case::repeated_child_tuple("repeated group l_tuple { repeated int32 item; }", false)]
    #[case::list_in_list(
        "repeated group array (LIST) { repeated group list { optional int32 item; } }",
        false
    )]
    #[case::annotated_array("repeated group array (LIST) { repeated int32 item; }", false)]
    #[case::annotated_array_optional_child(
        "repeated group array (LIST) { optional int32 item; }",
        false
    )]
    // Rule 4: a group with one field, named `array` or `<list>_tuple`.
    #[case::array("repeated group array { optional int32 item; }", true)]
    #[case::tuple("repeated group l_tuple { optional int32 item; }", true)]
    #[case::array_of_struct(
        "repeated group array { optional group item { optional int32 a; } }",
        true
    )]
    // Rule 5: any other name, including near misses of rule 4.
    #[case::list("repeated group list { optional int32 item; }", false)]
    #[case::element("repeated group element { optional int32 item; }", false)]
    #[case::other_tuple("repeated group other_tuple { optional int32 item; }", false)]
    #[case::bare_tuple("repeated group tuple { optional int32 item; }", false)]
    #[case::arrays("repeated group arrays { optional int32 item; }", false)]
    #[case::capitalized("repeated group Array { optional int32 item; }", false)]
    #[case::capitalized_tuple("repeated group L_tuple { optional int32 item; }", false)]
    fn test_repeated_field_is_element(#[case] repeated: &str, #[case] is_element: bool) {
        let message = format!("message schema {{ optional group l (LIST) {{ {repeated} }} }}");
        let schema = SchemaDescriptor::new(Arc::new(parse_message_type(&message).unwrap()));
        let list = &schema.root_schema().get_fields()[0];
        assert_eq!(repeated_field_is_element(list), is_element);

        let repeated = &list.get_fields()[0];
        let expected_name = if is_element {
            repeated.name()
        } else {
            repeated.get_fields()[0].name()
        };
        let arrow = parquet_to_arrow_schema(&schema, None).unwrap();
        let DataType::List(element) = arrow.field(0).data_type() else {
            panic!("expected a list, got {}", arrow.field(0).data_type());
        };
        assert_eq!(element.name(), expected_name);
    }
}
