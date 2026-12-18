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

//! Rewrites existing manifests to mark files as deleted.

use std::collections::{HashMap, HashSet};

use typed_builder::TypedBuilder;

use super::{AttemptContext, new_manifest_writer};
use crate::error::{Result, invalid_data};
use crate::io::object_cache::ManifestKey;
use crate::spec::{DataFile, DataFileFormat, FormatVersion, ManifestContentType, ManifestFile};

/// Identifies one entry to mark as `Deleted`, a data file or a delete file.
///
/// A path alone is not enough: a Puffin file may hold several deletion
/// vectors, each its own entry at a distinct blob offset. Data files and
/// non-DV delete files have no offset, so for them this is the path.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum RemovedFileIdentity {
    /// A data file, or a delete file that is not a deletion vector. The
    /// absolute path, as stored in the manifest entry. Comparison is textual,
    /// so a relative path would not match the entry it names.
    File(String),
    /// A deletion vector: one blob within a Puffin file.
    DeletionVector {
        path: String,
        content_offset: i64,
        content_size_in_bytes: i64,
    },
}

impl RemovedFileIdentity {
    /// Fails for a file that carries a blob range but is not a Puffin file, or
    /// carries only half a range: it cannot be the deletion vector the range
    /// says it is, and would otherwise match no entry.
    pub(crate) fn try_of(file: &DataFile) -> Result<Self> {
        match (file.content_offset(), file.content_size_in_bytes()) {
            (None, None) => Ok(Self::File(file.file_path().to_string())),
            (Some(content_offset), Some(content_size_in_bytes)) => {
                if file.file_format() != DataFileFormat::Puffin {
                    return Err(invalid_data!(
                        "Only a deletion vector in a Puffin file has a blob range, not a {:?} file: {}",
                        file.file_format(),
                        file.file_path()
                    ));
                }
                Ok(Self::DeletionVector {
                    path: file.file_path().to_string(),
                    content_offset,
                    content_size_in_bytes,
                })
            }
            _ => Err(invalid_data!(
                "content_offset and content_size_in_bytes must both be set or both be absent: {}",
                file.file_path()
            )),
        }
    }
}

impl std::fmt::Display for RemovedFileIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::File(path) => f.write_str(path),
            Self::DeletionVector {
                path,
                content_offset,
                content_size_in_bytes,
            } => write!(f, "{path}@{content_offset}+{content_size_in_bytes}"),
        }
    }
}

/// Removes a fixed set of files from the manifests of one content type.
///
/// One manager lives for one logical execution of an action and is driven
/// once per attempt via [`ManifestFilterManager::filter`]. A manifest that
/// references none of the files passes through untouched. One that does is
/// rewritten with those entries marked `Deleted` and the rest `Existing`.
///
/// A rewrite is reused across attempts while its inputs are unchanged. Its
/// entries carry the sequence numbers and row ids the source's entries
/// inherited from the manifest list when they were read, so the reuse key is
/// the source's [`ManifestKey`], not its path alone: a transaction-local
/// source manifest keeps its path across attempts but inherits new values
/// after a rebase.
///
/// The removal conditions are fixed by the builder; after `build` the only
/// way to change a manager is to drive it with `filter`.
#[derive(TypedBuilder)]
pub(crate) struct ManifestFilterManager {
    content: ManifestContentType,
    /// The files to remove, as the action named them. Fixed for the
    /// execution. Converted to identities on every attempt, so a malformed
    /// file is reported from [`Self::filter`] rather than matching nothing.
    #[builder(setter(transform = |files: &[DataFile]| files.to_vec()))]
    files_to_remove: Vec<DataFile>,
    /// Whether a file to remove that is not live in any manifest fails the
    /// attempt. Off lets a retry succeed after a concurrent commit removed the
    /// same file; the action decides which it needs.
    #[builder(default)]
    fail_missing_delete_paths: bool,
    /// Also marks `Deleted` any deletion vector whose referenced data file is
    /// among these, as Java's `removeDanglingDeletesFor` does. Only deletion
    /// vectors qualify: a position delete file's `referenced_data_file` is a
    /// hint, not a guarantee of its contents. Not required to be found, unlike
    /// `files_to_remove`. Only meaningful on the delete filter.
    #[builder(default, setter(transform = |removed_data_files: &[DataFile]| {
        removed_data_files.iter().map(|f| f.file_path().to_string()).collect()
    }))]
    dangling_dvs_for: HashSet<String>,
    /// Source manifest → rewritten result.
    #[builder(default, setter(skip))]
    filtered: HashMap<ManifestKey, FilteredManifest>,
    /// Format version the rewrites were written under. Per spec, v1 entries
    /// cannot inherit sequence numbers, so an upgrade invalidates them.
    #[builder(default, setter(skip))]
    format_version: Option<FormatVersion>,
}

/// One rewritten manifest and the files it marked as deleted.
#[derive(Clone)]
pub(crate) struct FilteredManifest {
    manifest: ManifestFile,
    removed_files: Vec<DataFile>,
    replaced: bool,
}

/// The result of one filter pass.
#[derive(TypedBuilder)]
pub(crate) struct Filtered {
    /// The resulting manifests, in input order.
    manifests: Vec<ManifestFile>,
    /// The files that were live and are now marked deleted, including their
    /// metrics as read from the source manifests.
    #[builder(default)]
    removed_files: Vec<DataFile>,
    /// Number of input manifests replaced by rewritten copies in this pass.
    #[builder(default)]
    replaced_manifests_count: usize,
}

impl Filtered {
    pub(crate) fn manifests(&self) -> &[ManifestFile] {
        &self.manifests
    }

    pub(crate) fn removed_files(&self) -> &[DataFile] {
        &self.removed_files
    }

    pub(crate) fn replaced_manifests_count(&self) -> usize {
        self.replaced_manifests_count
    }

    /// Splits into the manifests and the removed files, so the manifests can
    /// feed the next filter while the removed files are kept for the summary.
    pub(crate) fn into_parts(self) -> (Vec<ManifestFile>, Vec<DataFile>) {
        (self.manifests, self.removed_files)
    }
}

impl ManifestFilterManager {
    /// Applies the removals to `manifests`, rewriting those of this manager's
    /// content type that reference a file to remove.
    ///
    /// With `fail_missing_delete_paths`, fails if a file to remove is not live
    /// in any manifest: it was never in the table, or a concurrent commit
    /// already removed it. Otherwise such files are skipped.
    ///
    /// Rewritten manifests take their paths from `ctx`, which records them as
    /// owned before they are written, so a failed write still leaves its path
    /// tracked for cleanup.
    pub(crate) async fn filter(
        &mut self,
        ctx: &mut AttemptContext<'_>,
        manifests: Vec<ManifestFile>,
    ) -> Result<Filtered> {
        debug_assert!(
            self.dangling_dvs_for.is_empty() || self.content == ManifestContentType::Deletes,
            "dangling deletion vectors are only removed by the delete filter"
        );
        let format_version = ctx.format_version();
        // The delete filter must still scan when no delete file is named but a
        // removed data file may leave a DV dangling. DVs exist from v3, so on
        // older tables nothing can dangle.
        let may_have_dangling_dvs =
            !matches!(format_version, FormatVersion::V1 | FormatVersion::V2)
                && !self.dangling_dvs_for.is_empty();
        if self.files_to_remove.is_empty() && !may_have_dangling_dvs {
            return Ok(Filtered::builder().manifests(manifests).build());
        }
        let to_remove: HashSet<RemovedFileIdentity> = self
            .files_to_remove
            .iter()
            .map(RemovedFileIdentity::try_of)
            .collect::<Result<_>>()?;

        if self.format_version != Some(format_version) {
            self.filtered.clear();
            self.format_version = Some(format_version);
        }

        let mut out = Vec::with_capacity(manifests.len());
        let mut removed_files: Vec<DataFile> = Vec::new();
        let mut replaced_manifests_count = 0usize;

        // TODO: every manifest of this content type is read, one at a time.
        // Skip manifests with no live files and prune by partition summary
        // before reading, as Java's ManifestFilterManager does, and read the
        // rest concurrently as `validate_files_not_live` does.
        for source in manifests {
            if source.content != self.content {
                out.push(source);
                continue;
            }

            let key = ManifestKey::new(&source);
            let result = match self.filtered.get(&key) {
                Some(cached) => cached.clone(),
                None => {
                    let result = self.rewrite(ctx, &source, &to_remove).await?;
                    self.filtered.insert(key, result.clone());
                    result
                }
            };

            if result.replaced {
                replaced_manifests_count += 1;
            }
            removed_files.extend(result.removed_files);
            out.push(result.manifest);
        }

        if self.fail_missing_delete_paths {
            let found: HashSet<RemovedFileIdentity> = removed_files
                .iter()
                .map(RemovedFileIdentity::try_of)
                .collect::<Result<_>>()?;
            let mut missing: Vec<String> = to_remove
                .iter()
                .filter(|f| !found.contains(f))
                .map(ToString::to_string)
                .collect();
            if !missing.is_empty() {
                missing.sort_unstable();
                return Err(invalid_data!(
                    "Cannot remove files that are not live in the table: {}",
                    missing.join(", ")
                ));
            }
        }

        Ok(Filtered::builder()
            .manifests(out)
            .removed_files(removed_files)
            .replaced_manifests_count(replaced_manifests_count)
            .build())
    }

    /// Reads `source` and, if it references any file to remove, writes a copy
    /// with those entries marked `Deleted` and the rest `Existing`.
    ///
    /// An entry that cannot be identified (a blob range on a non-Puffin file)
    /// is invalid manifest metadata and fails the attempt.
    async fn rewrite(
        &self,
        ctx: &mut AttemptContext<'_>,
        source: &ManifestFile,
        to_remove: &HashSet<RemovedFileIdentity>,
    ) -> Result<FilteredManifest> {
        let manifest = ctx.table.manifest_reader().read(source).await?;

        let mut removed_files: Vec<DataFile> = Vec::new();
        for entry in manifest.entries() {
            if entry.is_alive() && self.removes(to_remove, entry.data_file())? {
                removed_files.push(entry.data_file().clone());
            }
        }
        if removed_files.is_empty() {
            return Ok(FilteredManifest {
                manifest: source.clone(),
                removed_files,
                replaced: false,
            });
        }

        let path = ctx.next_manifest_path()?;

        // Write under the source manifest's own schema and spec: its entries'
        // partition values and column bounds were encoded for that schema's
        // types, which the table's current schema may since have promoted.
        let source_metadata = manifest.metadata();
        let mut writer = new_manifest_writer(
            ctx.table,
            path,
            ctx.snapshot_id,
            self.content,
            source_metadata.schema().clone(),
            source_metadata.partition_spec().clone().into(),
        )?;
        for entry in manifest.entries() {
            if !entry.is_alive() {
                continue;
            }
            let entry = (**entry).clone();
            if self.removes(to_remove, entry.data_file())? {
                writer.add_delete_entry(entry)?;
            } else {
                writer.add_existing_entry(entry)?;
            }
        }
        let manifest = writer.write_manifest_file().await?;

        Ok(FilteredManifest {
            manifest,
            removed_files,
            replaced: true,
        })
    }

    fn removes(&self, to_remove: &HashSet<RemovedFileIdentity>, file: &DataFile) -> Result<bool> {
        Ok(to_remove.contains(&RemovedFileIdentity::try_of(file)?) || self.is_dangling_dv(file))
    }

    fn is_dangling_dv(&self, file: &DataFile) -> bool {
        file.file_format() == DataFileFormat::Puffin
            && file
                .referenced_data_file()
                .is_some_and(|data| self.dangling_dvs_for.contains(&data))
    }
}
