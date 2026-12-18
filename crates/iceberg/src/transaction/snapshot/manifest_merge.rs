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

//! Merges the manifests of a snapshot when it is committed.

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap};

use super::{AttemptContext, new_manifest_writer};
use crate::error::{Result, invalid_data};
use crate::io::object_cache::ManifestKey;
use crate::spec::{
    DataFile, FormatVersion, ManifestContentType, ManifestFile, ManifestStatus, PartitionSpec,
    Schema, SchemaRef, TableMetadata,
};

/// Merges the manifests of one content type that a snapshot lists, as Java's
/// `ManifestMergeManager` does.
///
/// One manager lives for one logical execution of an action and is driven
/// once per attempt via [`ManifestMergeManager::merge`]. A merged manifest is
/// reused across attempts while the manifests it was merged from are
/// unchanged, keyed by their [`ManifestKey`]s, since its entries carry the
/// values they inherited from the manifest list.
pub(crate) struct ManifestMergeManager {
    content: ManifestContentType,
    /// The manifests of a bin → the manifest they were merged into.
    merged: HashMap<Vec<ManifestKey>, ManifestFile>,
    /// Format version the merges were written under; an upgrade invalidates
    /// them, as it does a rewrite of [`super::manifest_filter`].
    format_version: Option<FormatVersion>,
}

impl ManifestMergeManager {
    pub(crate) fn new(content: ManifestContentType) -> Self {
        Self {
            content,
            merged: HashMap::new(),
            format_version: None,
        }
    }

    /// Merges `manifests`, the commit's new manifests first, by the table's
    /// `commit.manifest-merge.enabled`, `commit.manifest.min-count-to-merge`
    /// and `commit.manifest.target-size-bytes`.
    ///
    /// As in Java, the manifests are grouped by partition spec, the greatest
    /// spec id first, and each group is packed into bins of the target size
    /// from its end, so that the bin left short is the one with the newest
    /// manifests. A bin of several manifests is merged into one, except the
    /// bin of the first manifest while it has fewer manifests than the minimum
    /// count.
    pub(crate) async fn merge(
        &mut self,
        ctx: &mut AttemptContext<'_>,
        manifests: Vec<ManifestFile>,
    ) -> Result<Vec<ManifestFile>> {
        debug_assert!(manifests.iter().all(|m| m.content == self.content));
        let properties = ctx.table.metadata().table_properties();
        if !properties.manifest_merge_enabled()? {
            return Ok(manifests);
        }
        let Some(first) = manifests.first().map(|m| m.manifest_path.clone()) else {
            return Ok(manifests);
        };
        let min_count = properties.manifest_min_merge_count()?;
        let target_size = properties.manifest_target_size_bytes()?;

        let format_version = ctx.format_version();
        if self.format_version != Some(format_version) {
            self.merged.clear();
            self.format_version = Some(format_version);
        }

        let mut groups: BTreeMap<Reverse<i32>, Vec<ManifestFile>> = BTreeMap::new();
        for manifest in manifests {
            groups
                .entry(Reverse(manifest.partition_spec_id))
                .or_default()
                .push(manifest);
        }

        let mut out = Vec::new();
        for (Reverse(spec_id), group) in groups {
            for bin in pack_end(group, target_size, |m| {
                u64::try_from(m.manifest_length).unwrap_or(0)
            }) {
                let holds_first = bin.iter().any(|m| m.manifest_path == first);
                if bin.len() == 1 || (holds_first && bin.len() < min_count) {
                    out.extend(bin);
                } else {
                    out.push(self.merged_manifest(ctx, spec_id, &bin).await?);
                }
            }
        }
        Ok(out)
    }

    /// Writes the manifests of `bin` as one manifest of the commit, as Java's
    /// `ManifestMergeManager.createManifest` does: the commit's own added and
    /// deleted entries keep their status, an entry that an earlier snapshot
    /// deleted is dropped, and every other entry is `Existing`.
    async fn merged_manifest(
        &mut self,
        ctx: &mut AttemptContext<'_>,
        spec_id: i32,
        bin: &[ManifestFile],
    ) -> Result<ManifestFile> {
        let key: Vec<ManifestKey> = bin.iter().map(ManifestKey::new).collect();
        if let Some(merged) = self.merged.get(&key) {
            return Ok(merged.clone());
        }

        let metadata = ctx.table.metadata();
        let spec = metadata.partition_spec_by_id(spec_id).ok_or_else(|| {
            invalid_data!(
                "Cannot find partition spec {spec_id} for manifest {}",
                bin[0].manifest_path
            )
        })?;
        let schema = schema_of_spec(metadata, spec);
        let path = ctx.next_manifest_path()?;
        let mut writer = new_manifest_writer(
            ctx.table,
            path,
            ctx.snapshot_id,
            self.content,
            schema.clone(),
            spec.clone(),
        )?;
        for manifest_file in bin {
            let manifest = ctx.table.manifest_reader().read(manifest_file).await?;
            for entry in manifest.entries() {
                let own = entry.snapshot_id() == Some(ctx.snapshot_id);
                if entry.status() == ManifestStatus::Deleted && !own {
                    continue;
                }
                let mut entry = (**entry).clone();
                retype(&mut entry.data_file, spec, &schema)?;
                match entry.status() {
                    ManifestStatus::Deleted => writer.add_delete_entry(entry)?,
                    ManifestStatus::Added if own => writer.add_entry(entry)?,
                    _ => writer.add_existing_entry(entry)?,
                }
            }
        }
        let merged = writer.write_manifest_file().await?;

        self.merged.insert(key, merged.clone());
        Ok(merged)
    }
}

/// The schema a merged manifest of `spec` is written under: the current one,
/// as Java writes it, or the newest that has every source column of `spec`
/// if the current one lacks one.
fn schema_of_spec(metadata: &TableMetadata, spec: &PartitionSpec) -> SchemaRef {
    let has_sources = |schema: &Schema| {
        spec.fields()
            .iter()
            .all(|f| schema.field_by_id(f.source_id).is_some())
    };
    if has_sources(metadata.current_schema()) {
        return metadata.current_schema().clone();
    }
    metadata
        .schemas_iter()
        .filter(|schema| has_sources(schema))
        .max_by_key(|schema| schema.schema_id())
        .unwrap_or(metadata.current_schema())
        .clone()
}

/// Gives `file`'s partition value and column bounds the types of `schema`.
///
/// A manifest written under an older schema holds them in that schema's
/// types, which a promotion such as `int` to `long` or `date` to `timestamp`
/// has since changed. A merged manifest is decoded under `schema`, so its
/// values must be encoded as `schema` types them.
fn retype(file: &mut DataFile, spec: &PartitionSpec, schema: &Schema) -> Result<()> {
    file.partition = spec.resolve(schema, file.partition.clone())?;
    for bounds in [&mut file.lower_bounds, &mut file.upper_bounds] {
        for (field_id, bound) in bounds.iter_mut() {
            let target = schema
                .field_by_id(*field_id)
                .and_then(|field| field.field_type.as_primitive_type());
            if let Some(promoted) = target.map(|t| bound.promote_to(t)).transpose()?.flatten() {
                *bound = promoted;
            }
        }
    }
    Ok(())
}

/// Packs `items` into bins of at most `target_weight` from their end, keeping
/// their order, as Java's `ListPacker.packEnd` with a lookback of 1 does. An
/// item heavier than the target is a bin of its own.
fn pack_end<T>(items: Vec<T>, target_weight: u64, weight: impl Fn(&T) -> u64) -> Vec<Vec<T>> {
    let mut bins: Vec<Vec<T>> = Vec::new();
    let mut bin_weight = 0_u64;
    for item in items.into_iter().rev() {
        let item_weight = weight(&item);
        match bins.last_mut() {
            Some(bin) if bin_weight.saturating_add(item_weight) <= target_weight => {
                bin.push(item);
                bin_weight += item_weight;
            }
            _ => {
                bins.push(vec![item]);
                bin_weight = item_weight;
            }
        }
    }
    bins.reverse();
    for bin in &mut bins {
        bin.reverse();
    }
    bins
}

#[cfg(test)]
mod tests {
    use super::pack_end;

    #[test]
    fn test_pack_end_leaves_the_first_bin_short() {
        // From the end: 3 + 4 fit in 8, 5 does not, then 5 + 2 fit, and 9 is
        // heavier than the target.
        let bins = pack_end(vec![9, 2, 5, 4, 3], 8, |w| *w);

        assert_eq!(bins, vec![vec![9], vec![2, 5], vec![4, 3]]);
    }
}
