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

use crate::spec::{MappedField, NameMapping, NestedField, Schema, Type};

/// Maps every field of `schema` by its own name, as Java's `MappingUtil.create` does.
pub(crate) fn name_mapping_of(schema: &Schema) -> Arc<NameMapping> {
    let fields = schema.as_struct().fields();
    Arc::new(NameMapping::new(
        fields.iter().map(|field| mapped_field(field)).collect(),
    ))
}

fn mapped_field(field: &NestedField) -> MappedField {
    let nested = match field.field_type.as_ref() {
        Type::Struct(fields) => fields.fields().iter().map(|f| mapped_field(f)).collect(),
        Type::List(list) => vec![mapped_field(&list.element_field)],
        Type::Map(map) => vec![mapped_field(&map.key_field), mapped_field(&map.value_field)],
        Type::Primitive(_) | Type::Variant(_) => vec![],
    };
    MappedField::new(Some(field.id), vec![field.name.clone()], nested)
}
