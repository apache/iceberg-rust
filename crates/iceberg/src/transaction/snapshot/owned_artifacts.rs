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

//! The metadata files a snapshot producer wrote, and their terminal cleanup.

use std::collections::{HashMap, HashSet};

use crate::spec::ManifestFile;
use crate::table::Table;
use crate::transaction::action::CommitStatus;

/// The metadata files one producer wrote across the attempts of one
/// execution: its manifests and every attempt's manifest list.
///
/// Data and delete files the action was given are not recorded here; the
/// producer does not own them.
#[derive(Default)]
pub(crate) struct OwnedArtifacts {
    /// Every path the producer allocated. A path is recorded before its file
    /// is written, so a file left by a failed write is covered too.
    paths: HashSet<String>,
    /// For each manifest list, the owned manifests it references. A manifest
    /// list also references manifests the producer carried forward; those are
    /// not owned and not recorded.
    manifests_by_list: HashMap<String, Vec<String>>,
}

impl OwnedArtifacts {
    /// Records a manifest the producer is about to write.
    pub(crate) fn record_manifest(&mut self, path: String) {
        self.paths.insert(path);
    }

    /// Records a manifest list the producer is about to write, together with
    /// the owned manifests among `manifests`, the entries it will hold.
    pub(crate) fn record_manifest_list(&mut self, path: String, manifests: &[ManifestFile]) {
        let owned = manifests
            .iter()
            .filter(|manifest| self.paths.contains(&manifest.manifest_path))
            .map(|manifest| manifest.manifest_path.clone())
            .collect();
        self.manifests_by_list.insert(path.clone(), owned);
        self.paths.insert(path);
    }

    /// Deletes the recorded files that the terminal result does not need.
    ///
    /// - [`CommitStatus::Failed`]: nothing was committed, so every file goes.
    /// - [`CommitStatus::Committed`]: `table` is the committed table. The
    ///   manifest list of the snapshot `snapshot_id` and the manifests it
    ///   references stay; files from other attempts go. If `table` does not
    ///   have that snapshot, or its manifest list is not one recorded here,
    ///   what the table references cannot be established and every file stays.
    /// - [`CommitStatus::Unknown`]: the commit may have been applied, so every
    ///   file stays.
    ///
    /// Best effort: a file that cannot be deleted is logged and left for
    /// orphan file cleanup.
    pub(crate) async fn cleanup(
        self,
        table: &Table,
        snapshot_id: Option<i64>,
        status: CommitStatus,
    ) {
        let retained = match status {
            CommitStatus::Failed => HashSet::new(),
            CommitStatus::Committed => match self.committed_paths(table, snapshot_id) {
                Some(retained) => retained,
                None => return,
            },
            CommitStatus::Unknown => return,
        };

        for path in &self.paths {
            if retained.contains(path.as_str()) {
                continue;
            }
            if let Err(error) = table.file_io().delete(path).await {
                tracing::warn!(
                    path,
                    %error,
                    "Failed to delete a metadata file that was not committed"
                );
            }
        }
    }

    /// The recorded files that the snapshot `snapshot_id` of `table`
    /// references, or `None` if that cannot be established.
    fn committed_paths(&self, table: &Table, snapshot_id: Option<i64>) -> Option<HashSet<&str>> {
        let snapshot = table.metadata().snapshot_by_id(snapshot_id?)?;
        let (manifest_list, manifests) = self
            .manifests_by_list
            .get_key_value(snapshot.manifest_list())?;
        Some(
            std::iter::once(manifest_list)
                .chain(manifests)
                .map(String::as_str)
                .collect(),
        )
    }

    /// Every path recorded so far.
    #[cfg(test)]
    pub(crate) fn paths(&self) -> &HashSet<String> {
        &self.paths
    }
}
