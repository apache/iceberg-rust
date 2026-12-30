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

use std::collections::HashMap;

use async_trait::async_trait;

use crate::error::invalid_data;
use crate::spec::{MAIN_BRANCH, SnapshotReference, SnapshotRetention, TableMetadataRef};
use crate::table::Table;
use crate::transaction::action::{ActionCommit, StatelessAction};
use crate::util::snapshot::ancestors_of;
use crate::{Result, TableRequirement, TableUpdate};

/// The snapshot a branch or tag should point to.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SnapshotTarget {
    /// The snapshot with this id.
    Snapshot(i64),
    /// The snapshot that is resolved from this branch or tag in the table loaded at commit,
    /// with the transaction's earlier actions applied.
    ///
    /// [`ManageSnapshotsAction`] adds no requirement on this ref, so on its own it does not
    /// detect a concurrent move of it.
    Ref(String),
}

/// A transaction action that manages snapshot references, like Java's `ManageSnapshots`.
///
/// Operations are validated and applied in order when the transaction commits, after the
/// actions added to the transaction before this one. [`SnapshotTarget::Ref`] therefore sees
/// their snapshots: tagging `main` after a fast append tags the appended snapshot.
///
/// The commit requires each ref it changes to still be on the snapshot it had when the table
/// was loaded, or to still not exist. If one is not, the transaction retries on the reloaded
/// table. It does not add any requirements on any [`SnapshotTarget::Ref`], so a concurrent
/// move of that ref is not detected.
#[derive(Debug, Clone)]
pub struct ManageSnapshotsAction {
    ops: Vec<RefOp>,
}

#[derive(Debug, Clone)]
enum RefOp {
    CreateTag {
        name: String,
        target: SnapshotTarget,
    },
    ReplaceTag {
        name: String,
        target: SnapshotTarget,
    },
    RemoveTag {
        name: String,
    },
    SetMaxRefAgeMs {
        name: String,
        max_ref_age_ms: i64,
    },
    CreateBranch {
        name: String,
        target: SnapshotTarget,
    },
    ReplaceBranch {
        name: String,
        target: SnapshotTarget,
    },
    FastForwardBranch {
        name: String,
        target: SnapshotTarget,
    },
    RenameBranch {
        name: String,
        new_name: String,
    },
    RemoveBranch {
        name: String,
    },
    SetMinSnapshotsToKeep {
        name: String,
        min_snapshots_to_keep: i32,
    },
    SetMaxSnapshotAgeMs {
        name: String,
        max_snapshot_age_ms: i64,
    },
}

impl ManageSnapshotsAction {
    pub(crate) fn new() -> Self {
        Self { ops: vec![] }
    }

    /// Creates the tag `name` at `target`.
    ///
    /// # Errors
    ///
    /// The commit fails if `name` is `main` or an existing ref, or `target` does not resolve to
    /// a snapshot of the table.
    pub fn create_tag(mut self, name: impl Into<String>, target: SnapshotTarget) -> Self {
        self.ops.push(RefOp::CreateTag {
            name: name.into(),
            target,
        });
        self
    }

    /// Moves the tag `name` to `target`, keeping its retention.
    ///
    /// # Errors
    ///
    /// The commit fails if `name` is not a tag or `target` does not resolve to a snapshot of the
    /// table.
    pub fn replace_tag(mut self, name: impl Into<String>, target: SnapshotTarget) -> Self {
        self.ops.push(RefOp::ReplaceTag {
            name: name.into(),
            target,
        });
        self
    }

    /// Removes the tag `name`.
    ///
    /// # Errors
    ///
    /// The commit fails if `name` is not a tag.
    pub fn remove_tag(mut self, name: impl Into<String>) -> Self {
        self.ops.push(RefOp::RemoveTag { name: name.into() });
        self
    }

    /// Sets the max age of the branch or tag `name`. Snapshot expiration removes the ref once
    /// its snapshot is older than this, measured from the snapshot's timestamp.
    ///
    /// # Errors
    ///
    /// The commit fails if `name` is `main`, which never expires, if the ref does not exist, or
    /// if `max_ref_age_ms` is not positive.
    pub fn set_max_ref_age_ms(mut self, name: impl Into<String>, max_ref_age_ms: i64) -> Self {
        self.ops.push(RefOp::SetMaxRefAgeMs {
            name: name.into(),
            max_ref_age_ms,
        });
        self
    }

    /// Creates the branch `name` at `target`.
    ///
    /// # Errors
    ///
    /// The commit fails if `name` is an existing ref or `target` does not resolve to a snapshot
    /// of the table.
    pub fn create_branch(mut self, name: impl Into<String>, target: SnapshotTarget) -> Self {
        self.ops.push(RefOp::CreateBranch {
            name: name.into(),
            target,
        });
        self
    }

    /// Moves the branch `name` to `target`, keeping its retention.
    ///
    /// # Errors
    ///
    /// The commit fails if `name` is not a branch or `target` does not resolve to a snapshot of
    /// the table.
    pub fn replace_branch(mut self, name: impl Into<String>, target: SnapshotTarget) -> Self {
        self.ops.push(RefOp::ReplaceBranch {
            name: name.into(),
            target,
        });
        self
    }

    /// Moves the branch `name` forward to `target`, keeping its retention. The branch is created
    /// if it does not exist.
    ///
    /// # Errors
    ///
    /// The commit fails if `name` is a tag, `target` does not resolve to a snapshot of the
    /// table, or the branch's snapshot is not an ancestor of `target`.
    pub fn fast_forward_branch(mut self, name: impl Into<String>, target: SnapshotTarget) -> Self {
        self.ops.push(RefOp::FastForwardBranch {
            name: name.into(),
            target,
        });
        self
    }

    /// Renames the branch `name` to `new_name`.
    ///
    /// # Errors
    ///
    /// The commit fails if `name` is `main` or not a branch, or `new_name` is an existing ref.
    pub fn rename_branch(mut self, name: impl Into<String>, new_name: impl Into<String>) -> Self {
        self.ops.push(RefOp::RenameBranch {
            name: name.into(),
            new_name: new_name.into(),
        });
        self
    }

    /// Removes the branch `name`.
    ///
    /// # Errors
    ///
    /// The commit fails if `name` is `main` or not a branch.
    pub fn remove_branch(mut self, name: impl Into<String>) -> Self {
        self.ops.push(RefOp::RemoveBranch { name: name.into() });
        self
    }

    /// Sets the minimum number of snapshots that snapshot expiration keeps on the branch `name`.
    ///
    /// # Errors
    ///
    /// The commit fails if `name` is not a branch or `min_snapshots_to_keep` is not positive.
    pub fn set_min_snapshots_to_keep(
        mut self,
        name: impl Into<String>,
        min_snapshots_to_keep: i32,
    ) -> Self {
        self.ops.push(RefOp::SetMinSnapshotsToKeep {
            name: name.into(),
            min_snapshots_to_keep,
        });
        self
    }

    /// Sets the max age of the snapshots that snapshot expiration keeps on the branch `name`.
    ///
    /// # Errors
    ///
    /// The commit fails if `name` is not a branch or `max_snapshot_age_ms` is not positive.
    pub fn set_max_snapshot_age_ms(
        mut self,
        name: impl Into<String>,
        max_snapshot_age_ms: i64,
    ) -> Self {
        self.ops.push(RefOp::SetMaxSnapshotAgeMs {
            name: name.into(),
            max_snapshot_age_ms,
        });
        self
    }
}

type Refs = HashMap<String, SnapshotReference>;

fn resolve(target: &SnapshotTarget, refs: &Refs, metadata: &TableMetadataRef) -> Result<i64> {
    match target {
        SnapshotTarget::Snapshot(snapshot_id) => {
            if metadata.snapshot_by_id(*snapshot_id).is_none() {
                return Err(invalid_data!("Snapshot does not exist: {snapshot_id}"));
            }
            Ok(*snapshot_id)
        }
        SnapshotTarget::Ref(name) => refs
            .get(name)
            .map(|reference| reference.snapshot_id)
            .ok_or_else(|| invalid_data!("Ref does not exist: {name}")),
    }
}

fn existing_tag<'a>(refs: &'a mut Refs, name: &str) -> Result<&'a mut SnapshotReference> {
    let reference = refs
        .get_mut(name)
        .ok_or_else(|| invalid_data!("Tag does not exist: {name}"))?;
    if reference.is_branch() {
        return Err(invalid_data!("Ref {name} is a branch not a tag"));
    }
    Ok(reference)
}

fn existing_branch<'a>(refs: &'a mut Refs, name: &str) -> Result<&'a mut SnapshotReference> {
    let reference = refs
        .get_mut(name)
        .ok_or_else(|| invalid_data!("Branch does not exist: {name}"))?;
    if !reference.is_branch() {
        return Err(invalid_data!("Ref {name} is a tag not a branch"));
    }
    Ok(reference)
}

fn new_branch(snapshot_id: i64) -> SnapshotReference {
    SnapshotReference::new(snapshot_id, SnapshotRetention::branch(None, None, None))
}

fn apply_op(op: &RefOp, refs: &mut Refs, metadata: &TableMetadataRef) -> Result<()> {
    match op {
        RefOp::CreateTag { name, target } => {
            if name == MAIN_BRANCH {
                return Err(invalid_data!(
                    "Cannot set {MAIN_BRANCH} to a tag, it must be a branch"
                ));
            }
            if refs.contains_key(name) {
                return Err(invalid_data!("Ref {name} already exists"));
            }
            let snapshot_id = resolve(target, refs, metadata)?;
            refs.insert(
                name.clone(),
                SnapshotReference::new(snapshot_id, SnapshotRetention::Tag {
                    max_ref_age_ms: None,
                }),
            );
        }
        RefOp::ReplaceTag { name, target } => {
            let snapshot_id = resolve(target, refs, metadata)?;
            existing_tag(refs, name)?.snapshot_id = snapshot_id;
        }
        RefOp::RemoveTag { name } => {
            existing_tag(refs, name)?;
            refs.remove(name);
        }
        RefOp::SetMaxRefAgeMs {
            name,
            max_ref_age_ms: value,
        } => {
            if name == MAIN_BRANCH {
                return Err(invalid_data!(
                    "Cannot set max reference age on {MAIN_BRANCH}, it never expires"
                ));
            }
            if *value <= 0 {
                return Err(invalid_data!(
                    "Max reference age must be greater than 0, was {value}"
                ));
            }
            let reference = refs
                .get_mut(name)
                .ok_or_else(|| invalid_data!("Ref does not exist: {name}"))?;
            match &mut reference.retention {
                SnapshotRetention::Branch { max_ref_age_ms, .. }
                | SnapshotRetention::Tag { max_ref_age_ms } => *max_ref_age_ms = Some(*value),
            }
        }
        RefOp::CreateBranch { name, target } => {
            if refs.contains_key(name) {
                return Err(invalid_data!("Ref {name} already exists"));
            }
            let snapshot_id = resolve(target, refs, metadata)?;
            refs.insert(name.clone(), new_branch(snapshot_id));
        }
        RefOp::ReplaceBranch { name, target } => {
            let snapshot_id = resolve(target, refs, metadata)?;
            existing_branch(refs, name)?.snapshot_id = snapshot_id;
        }
        RefOp::FastForwardBranch { name, target } => {
            let snapshot_id = resolve(target, refs, metadata)?;
            if !refs.contains_key(name) {
                refs.insert(name.clone(), new_branch(snapshot_id));
                return Ok(());
            }
            let branch = existing_branch(refs, name)?;
            if !ancestors_of(metadata, snapshot_id)
                .any(|snapshot| snapshot.snapshot_id() == branch.snapshot_id)
            {
                return Err(invalid_data!(
                    "Cannot fast-forward: {name} is not an ancestor of snapshot {snapshot_id}"
                ));
            }
            branch.snapshot_id = snapshot_id;
        }
        RefOp::RenameBranch { name, new_name } => {
            if name == MAIN_BRANCH {
                return Err(invalid_data!("Cannot rename {MAIN_BRANCH} branch"));
            }
            let branch = existing_branch(refs, name)?.clone();
            if refs.contains_key(new_name) {
                return Err(invalid_data!("Ref {new_name} already exists"));
            }
            refs.remove(name);
            refs.insert(new_name.clone(), branch);
        }
        RefOp::RemoveBranch { name } => {
            if name == MAIN_BRANCH {
                return Err(invalid_data!("Cannot remove {MAIN_BRANCH} branch"));
            }
            existing_branch(refs, name)?;
            refs.remove(name);
        }
        RefOp::SetMinSnapshotsToKeep {
            name,
            min_snapshots_to_keep: value,
        } => {
            if *value <= 0 {
                return Err(invalid_data!(
                    "Min snapshots to keep must be greater than 0, was {value}"
                ));
            }
            if let SnapshotRetention::Branch {
                min_snapshots_to_keep,
                ..
            } = &mut existing_branch(refs, name)?.retention
            {
                *min_snapshots_to_keep = Some(*value);
            }
        }
        RefOp::SetMaxSnapshotAgeMs {
            name,
            max_snapshot_age_ms: value,
        } => {
            if *value <= 0 {
                return Err(invalid_data!(
                    "Max snapshot age must be greater than 0 ms, was {value}"
                ));
            }
            if let SnapshotRetention::Branch {
                max_snapshot_age_ms,
                ..
            } = &mut existing_branch(refs, name)?.retention
            {
                *max_snapshot_age_ms = Some(*value);
            }
        }
    }
    Ok(())
}

#[async_trait]
impl StatelessAction for ManageSnapshotsAction {
    async fn commit(&self, table: &Table) -> Result<ActionCommit> {
        let metadata = table.metadata_ref();
        let base = &metadata.refs;
        let mut refs = base.clone();
        for op in &self.ops {
            apply_op(op, &mut refs, &metadata)?;
        }

        let mut changed: Vec<&String> = base
            .keys()
            .chain(refs.keys())
            .filter(|name| base.get(*name) != refs.get(*name))
            .collect();
        changed.sort();
        changed.dedup();
        if changed.is_empty() {
            return Ok(ActionCommit::new(vec![], vec![]));
        }

        let mut updates = vec![];
        let mut requirements = vec![TableRequirement::UuidMatch {
            uuid: metadata.uuid(),
        }];
        for name in changed {
            updates.push(match refs.get(name) {
                Some(reference) => TableUpdate::SetSnapshotRef {
                    ref_name: name.clone(),
                    reference: reference.clone(),
                },
                None => TableUpdate::RemoveSnapshotRef {
                    ref_name: name.clone(),
                },
            });
            // A concurrent change to this ref, including its creation, fails the commit attempt.
            requirements.push(TableRequirement::RefSnapshotIdMatch {
                r#ref: name.clone(),
                snapshot_id: base.get(name).map(|reference| reference.snapshot_id),
            });
        }
        Ok(ActionCommit::new(updates, requirements))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};

    use crate::catalog::{MockCatalog, UpdateTableResult};
    use crate::spec::{MAIN_BRANCH, SnapshotReference, SnapshotRetention};
    use crate::table::Table;
    use crate::test_utils::{append_to, commit_with_fresh_state, data_file};
    use crate::transaction::manage_snapshots::{ManageSnapshotsAction, SnapshotTarget};
    use crate::transaction::tests::{make_v2_minimal_table, make_v2_table, with_retry_properties};
    use crate::transaction::{ApplyTransactionAction, Transaction};
    use crate::{ErrorKind, TableRequirement, TableUpdate};

    // The snapshots of `make_v2_table`; `main` points to `CURRENT_SNAPSHOT`.
    const OLD_SNAPSHOT: i64 = 3051729675574597004;
    const CURRENT_SNAPSHOT: i64 = 3055729675574597004;

    fn action() -> ManageSnapshotsAction {
        ManageSnapshotsAction::new()
    }

    fn main_ref() -> SnapshotTarget {
        SnapshotTarget::Ref(MAIN_BRANCH.to_string())
    }

    fn tag(snapshot_id: i64, max_ref_age_ms: Option<i64>) -> SnapshotReference {
        SnapshotReference::new(snapshot_id, SnapshotRetention::Tag { max_ref_age_ms })
    }

    fn set(name: &str, reference: SnapshotReference) -> TableUpdate {
        TableUpdate::SetSnapshotRef {
            ref_name: name.to_string(),
            reference,
        }
    }

    fn requirements(table: &Table, refs: &[(&str, Option<i64>)]) -> Vec<TableRequirement> {
        let mut requirements = vec![TableRequirement::UuidMatch {
            uuid: table.metadata().uuid(),
        }];
        for (name, snapshot_id) in refs {
            requirements.push(TableRequirement::RefSnapshotIdMatch {
                r#ref: name.to_string(),
                snapshot_id: *snapshot_id,
            });
        }
        requirements
    }

    async fn commit(
        table: &Table,
        action: ManageSnapshotsAction,
    ) -> (Vec<TableUpdate>, Vec<TableRequirement>) {
        let mut commit = commit_with_fresh_state(action, table).await.unwrap();
        (commit.take_updates(), commit.take_requirements())
    }

    async fn commit_err(table: &Table, action: ManageSnapshotsAction) -> (ErrorKind, String) {
        let err = commit_with_fresh_state(action, table).await.err().unwrap();
        (err.kind(), err.message().to_string())
    }

    fn branch(snapshot_id: i64, max_ref_age_ms: Option<i64>) -> SnapshotReference {
        SnapshotReference::new(
            snapshot_id,
            SnapshotRetention::branch(None, None, max_ref_age_ms),
        )
    }

    fn with_ref(table: Table, name: &str, reference: SnapshotReference) -> Table {
        let builder = table.metadata().clone().into_builder(None);
        let metadata = builder.set_ref(name, reference).unwrap().build().unwrap();
        table
            .into_builder()
            .metadata(metadata.metadata)
            .build()
            .unwrap()
    }

    /// `make_v2_table` with `refs` added.
    fn table_with(refs: Vec<(&str, SnapshotReference)>) -> Table {
        refs.into_iter()
            .fold(make_v2_table(), |table, (name, reference)| {
                with_ref(table, name, reference)
            })
    }

    /// `make_v2_table` with the tag `v1` and the branch `dev`, both on `OLD_SNAPSHOT`. The tag
    /// has a max ref age of 1000 ms.
    fn table_with_refs() -> Table {
        table_with(vec![
            ("v1", tag(OLD_SNAPSHOT, Some(1000))),
            ("dev", branch(OLD_SNAPSHOT, None)),
        ])
    }

    #[tokio::test]
    async fn test_create_tag_at_snapshot() {
        let table = make_v2_table();
        let action = action().create_tag("v1", SnapshotTarget::Snapshot(OLD_SNAPSHOT));
        assert_eq!(
            commit(&table, action).await,
            (
                vec![set("v1", tag(OLD_SNAPSHOT, None))],
                requirements(&table, &[("v1", None)])
            )
        );
    }

    #[tokio::test]
    async fn test_create_tag_at_ref() {
        let table = make_v2_table();
        let action = action().create_tag("v1", main_ref());
        assert_eq!(
            commit(&table, action).await,
            (
                vec![set("v1", tag(CURRENT_SNAPSHOT, None))],
                requirements(&table, &[("v1", None)])
            )
        );
    }

    #[tokio::test]
    async fn test_create_tag_rejects_existing_ref() {
        let action = action().create_tag("dev", SnapshotTarget::Snapshot(OLD_SNAPSHOT));
        assert_eq!(
            commit_err(&table_with_refs(), action).await,
            (ErrorKind::DataInvalid, "Ref dev already exists".to_string())
        );
    }

    #[tokio::test]
    async fn test_create_tag_rejects_main() {
        let action = action().create_tag(MAIN_BRANCH, SnapshotTarget::Snapshot(OLD_SNAPSHOT));
        assert_eq!(
            commit_err(&make_v2_table(), action).await,
            (
                ErrorKind::DataInvalid,
                "Cannot set main to a tag, it must be a branch".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_create_tag_rejects_unknown_snapshot() {
        let action = action().create_tag("v1", SnapshotTarget::Snapshot(1));
        assert_eq!(
            commit_err(&make_v2_table(), action).await,
            (
                ErrorKind::DataInvalid,
                "Snapshot does not exist: 1".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_create_tag_rejects_unknown_ref() {
        let action = action().create_tag("v1", SnapshotTarget::Ref("missing".to_string()));
        assert_eq!(
            commit_err(&make_v2_table(), action).await,
            (
                ErrorKind::DataInvalid,
                "Ref does not exist: missing".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_create_tag_with_max_ref_age_emits_one_update() {
        let table = make_v2_table();
        let action = action()
            .create_tag("v1", main_ref())
            .set_max_ref_age_ms("v1", 1000);
        assert_eq!(
            commit(&table, action).await,
            (
                vec![set("v1", tag(CURRENT_SNAPSHOT, Some(1000)))],
                requirements(&table, &[("v1", None)])
            )
        );
    }

    #[tokio::test]
    async fn test_create_then_remove_tag_emits_nothing() {
        let action = action().create_tag("v1", main_ref()).remove_tag("v1");
        assert_eq!(commit(&make_v2_table(), action).await, (vec![], vec![]));
    }

    #[tokio::test]
    async fn test_changed_refs_are_emitted_in_name_order() {
        let table = make_v2_table();
        let action = action()
            .create_tag("z", SnapshotTarget::Snapshot(OLD_SNAPSHOT))
            .create_tag("a", main_ref());
        assert_eq!(
            commit(&table, action).await,
            (
                vec![
                    set("a", tag(CURRENT_SNAPSHOT, None)),
                    set("z", tag(OLD_SNAPSHOT, None))
                ],
                requirements(&table, &[("a", None), ("z", None)])
            )
        );
    }

    #[tokio::test]
    async fn test_create_tag_at_tag_created_by_earlier_operation() {
        let table = make_v2_table();
        let action = action()
            .create_tag("a", SnapshotTarget::Snapshot(OLD_SNAPSHOT))
            .create_tag("b", SnapshotTarget::Ref("a".to_string()));
        assert_eq!(
            commit(&table, action).await,
            (
                vec![
                    set("a", tag(OLD_SNAPSHOT, None)),
                    set("b", tag(OLD_SNAPSHOT, None))
                ],
                requirements(&table, &[("a", None), ("b", None)])
            )
        );
    }

    #[tokio::test]
    async fn test_replace_tag_at_tag_moved_by_earlier_operation() {
        let table = table_with(vec![
            ("a", tag(OLD_SNAPSHOT, None)),
            ("b", tag(OLD_SNAPSHOT, None)),
        ]);
        let action = action()
            .replace_tag("a", main_ref())
            .replace_tag("b", SnapshotTarget::Ref("a".to_string()));
        assert_eq!(
            commit(&table, action).await,
            (
                vec![
                    set("a", tag(CURRENT_SNAPSHOT, None)),
                    set("b", tag(CURRENT_SNAPSHOT, None))
                ],
                requirements(&table, &[
                    ("a", Some(OLD_SNAPSHOT)),
                    ("b", Some(OLD_SNAPSHOT))
                ])
            )
        );
    }

    #[tokio::test]
    async fn test_replace_tag_at_its_current_snapshot_emits_nothing() {
        let action = action().replace_tag("v1", SnapshotTarget::Snapshot(OLD_SNAPSHOT));
        assert_eq!(commit(&table_with_refs(), action).await, (vec![], vec![]));
    }

    #[tokio::test]
    async fn test_replace_tag_keeps_retention() {
        let table = table_with_refs();
        let action = action().replace_tag("v1", main_ref());
        assert_eq!(
            commit(&table, action).await,
            (
                vec![set("v1", tag(CURRENT_SNAPSHOT, Some(1000)))],
                requirements(&table, &[("v1", Some(OLD_SNAPSHOT))])
            )
        );
    }

    #[tokio::test]
    async fn test_replace_tag_rejects_missing_tag() {
        let action = action().replace_tag("v1", main_ref());
        assert_eq!(
            commit_err(&make_v2_table(), action).await,
            (ErrorKind::DataInvalid, "Tag does not exist: v1".to_string())
        );
    }

    #[tokio::test]
    async fn test_replace_tag_rejects_branch() {
        let action = action().replace_tag("dev", main_ref());
        assert_eq!(
            commit_err(&table_with_refs(), action).await,
            (
                ErrorKind::DataInvalid,
                "Ref dev is a branch not a tag".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_remove_tag() {
        let table = table_with_refs();
        assert_eq!(
            commit(&table, action().remove_tag("v1")).await,
            (
                vec![TableUpdate::RemoveSnapshotRef {
                    ref_name: "v1".to_string()
                }],
                requirements(&table, &[("v1", Some(OLD_SNAPSHOT))])
            )
        );
    }

    #[tokio::test]
    async fn test_remove_tag_rejects_missing_tag() {
        assert_eq!(
            commit_err(&make_v2_table(), action().remove_tag("v1")).await,
            (ErrorKind::DataInvalid, "Tag does not exist: v1".to_string())
        );
    }

    #[tokio::test]
    async fn test_remove_tag_rejects_branch() {
        assert_eq!(
            commit_err(&make_v2_table(), action().remove_tag(MAIN_BRANCH)).await,
            (
                ErrorKind::DataInvalid,
                "Ref main is a branch not a tag".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_set_max_ref_age_ms_on_existing_tag() {
        let table = table_with_refs();
        assert_eq!(
            commit(&table, action().set_max_ref_age_ms("v1", 5)).await,
            (
                vec![set("v1", tag(OLD_SNAPSHOT, Some(5)))],
                requirements(&table, &[("v1", Some(OLD_SNAPSHOT))])
            )
        );
    }

    #[tokio::test]
    async fn test_set_max_ref_age_ms_on_branch() {
        let table = table_with_refs();
        assert_eq!(
            commit(&table, action().set_max_ref_age_ms("dev", 5)).await,
            (
                vec![set("dev", branch(OLD_SNAPSHOT, Some(5)))],
                requirements(&table, &[("dev", Some(OLD_SNAPSHOT))])
            )
        );
    }

    #[tokio::test]
    async fn test_set_max_ref_age_ms_rejects_main() {
        assert_eq!(
            commit_err(
                &make_v2_table(),
                action().set_max_ref_age_ms(MAIN_BRANCH, 5)
            )
            .await,
            (
                ErrorKind::DataInvalid,
                "Cannot set max reference age on main, it never expires".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_set_max_ref_age_ms_rejects_non_positive_age() {
        for age in [0, -1] {
            assert_eq!(
                commit_err(&table_with_refs(), action().set_max_ref_age_ms("v1", age)).await,
                (
                    ErrorKind::DataInvalid,
                    format!("Max reference age must be greater than 0, was {age}")
                )
            );
        }
    }

    #[tokio::test]
    async fn test_set_max_ref_age_ms_rejects_missing_ref() {
        assert_eq!(
            commit_err(&make_v2_table(), action().set_max_ref_age_ms("v1", 5)).await,
            (ErrorKind::DataInvalid, "Ref does not exist: v1".to_string())
        );
    }

    /// A catalog that serves `tables` to successive `load_table` calls and applies each of the
    /// `commits` expected `update_table` calls to the last of them.
    fn catalog_serving(tables: Vec<Table>, commits: usize) -> MockCatalog {
        let mut catalog = MockCatalog::new();
        let latest = tables.last().unwrap().clone();
        let loads = AtomicU32::new(0);
        catalog
            .expect_load_table()
            .times(tables.len())
            .returning_st(move |_| {
                let table = tables[loads.fetch_add(1, Ordering::SeqCst) as usize].clone();
                Box::pin(async move { Ok(table) })
            });
        catalog
            .expect_update_table()
            .times(commits)
            .returning_st(move |commit| {
                let latest = latest.clone();
                Box::pin(async move { UpdateTableResult::from_table(&commit.apply(latest)?) })
            });
        catalog
    }

    /// `TableCommit::apply` derives the next metadata location from the current one.
    fn committable(table: Table) -> Table {
        with_retry_properties(table, "3")
            .into_builder()
            .metadata_location(
                "memory:///table/metadata/00000-9c12d441-03fe-4693-9a96-a0705ddf69c1.metadata.json",
            )
            .build()
            .unwrap()
    }

    fn kept_branch(snapshot_id: i64) -> SnapshotReference {
        SnapshotReference::new(
            snapshot_id,
            SnapshotRetention::branch(Some(2), Some(3), Some(4)),
        )
    }

    fn remove(name: &str) -> TableUpdate {
        TableUpdate::RemoveSnapshotRef {
            ref_name: name.to_string(),
        }
    }

    #[tokio::test]
    async fn test_create_branch_at_ref() {
        let table = make_v2_table();
        assert_eq!(
            commit(&table, action().create_branch("dev", main_ref())).await,
            (
                vec![set("dev", branch(CURRENT_SNAPSHOT, None))],
                requirements(&table, &[("dev", None)])
            )
        );
    }

    #[tokio::test]
    async fn test_create_branch_at_snapshot() {
        let table = make_v2_table();
        let action = action().create_branch("dev", SnapshotTarget::Snapshot(OLD_SNAPSHOT));
        assert_eq!(
            commit(&table, action).await,
            (
                vec![set("dev", branch(OLD_SNAPSHOT, None))],
                requirements(&table, &[("dev", None)])
            )
        );
    }

    #[tokio::test]
    async fn test_create_branch_rejects_existing_ref() {
        assert_eq!(
            commit_err(&table_with_refs(), action().create_branch("v1", main_ref())).await,
            (ErrorKind::DataInvalid, "Ref v1 already exists".to_string())
        );
    }

    #[tokio::test]
    async fn test_replace_branch_keeps_retention() {
        let table = table_with(vec![("dev", kept_branch(CURRENT_SNAPSHOT))]);
        let action = action().replace_branch("dev", SnapshotTarget::Snapshot(OLD_SNAPSHOT));
        assert_eq!(
            commit(&table, action).await,
            (
                vec![set("dev", kept_branch(OLD_SNAPSHOT))],
                requirements(&table, &[("dev", Some(CURRENT_SNAPSHOT))])
            )
        );
    }

    #[tokio::test]
    async fn test_replace_branch_moves_main() {
        let table = make_v2_table();
        let mut expected = table.metadata().refs[MAIN_BRANCH].clone();
        expected.snapshot_id = OLD_SNAPSHOT;
        let action = action().replace_branch(MAIN_BRANCH, SnapshotTarget::Snapshot(OLD_SNAPSHOT));
        assert_eq!(
            commit(&table, action).await,
            (
                vec![set(MAIN_BRANCH, expected)],
                requirements(&table, &[(MAIN_BRANCH, Some(CURRENT_SNAPSHOT))])
            )
        );
    }

    #[tokio::test]
    async fn test_replace_branch_rejects_missing_branch() {
        assert_eq!(
            commit_err(&make_v2_table(), action().replace_branch("dev", main_ref())).await,
            (
                ErrorKind::DataInvalid,
                "Branch does not exist: dev".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_replace_branch_rejects_tag() {
        assert_eq!(
            commit_err(
                &table_with_refs(),
                action().replace_branch("v1", main_ref())
            )
            .await,
            (
                ErrorKind::DataInvalid,
                "Ref v1 is a tag not a branch".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_fast_forward_branch_keeps_retention() {
        let table = table_with(vec![("dev", kept_branch(OLD_SNAPSHOT))]);
        assert_eq!(
            commit(&table, action().fast_forward_branch("dev", main_ref())).await,
            (
                vec![set("dev", kept_branch(CURRENT_SNAPSHOT))],
                requirements(&table, &[("dev", Some(OLD_SNAPSHOT))])
            )
        );
    }

    #[tokio::test]
    async fn test_fast_forward_branch_creates_missing_branch() {
        let table = make_v2_table();
        assert_eq!(
            commit(&table, action().fast_forward_branch("dev", main_ref())).await,
            (
                vec![set("dev", branch(CURRENT_SNAPSHOT, None))],
                requirements(&table, &[("dev", None)])
            )
        );
    }

    #[tokio::test]
    async fn test_fast_forward_branch_to_its_current_snapshot_emits_nothing() {
        let action = action().fast_forward_branch("dev", SnapshotTarget::Snapshot(OLD_SNAPSHOT));
        assert_eq!(commit(&table_with_refs(), action).await, (vec![], vec![]));
    }

    #[tokio::test]
    async fn test_fast_forward_branch_rejects_target_behind_branch() {
        let action =
            action().fast_forward_branch(MAIN_BRANCH, SnapshotTarget::Snapshot(OLD_SNAPSHOT));
        assert_eq!(
            commit_err(&make_v2_table(), action).await,
            (
                ErrorKind::DataInvalid,
                format!("Cannot fast-forward: main is not an ancestor of snapshot {OLD_SNAPSHOT}")
            )
        );
    }

    #[tokio::test]
    async fn test_fast_forward_branch_rejects_tag() {
        assert_eq!(
            commit_err(
                &table_with_refs(),
                action().fast_forward_branch("v1", main_ref())
            )
            .await,
            (
                ErrorKind::DataInvalid,
                "Ref v1 is a tag not a branch".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_rename_branch() {
        let table = table_with(vec![("dev", kept_branch(OLD_SNAPSHOT))]);
        assert_eq!(
            commit(&table, action().rename_branch("dev", "feature")).await,
            (
                vec![remove("dev"), set("feature", kept_branch(OLD_SNAPSHOT))],
                requirements(&table, &[("dev", Some(OLD_SNAPSHOT)), ("feature", None)])
            )
        );
    }

    #[tokio::test]
    async fn test_rename_branch_rejects_missing_branch() {
        assert_eq!(
            commit_err(&make_v2_table(), action().rename_branch("dev", "feature")).await,
            (
                ErrorKind::DataInvalid,
                "Branch does not exist: dev".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_rename_branch_rejects_tag() {
        assert_eq!(
            commit_err(&table_with_refs(), action().rename_branch("v1", "feature")).await,
            (
                ErrorKind::DataInvalid,
                "Ref v1 is a tag not a branch".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_rename_branch_rejects_main() {
        assert_eq!(
            commit_err(&make_v2_table(), action().rename_branch(MAIN_BRANCH, "dev")).await,
            (
                ErrorKind::DataInvalid,
                "Cannot rename main branch".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_rename_branch_rejects_existing_new_name() {
        assert_eq!(
            commit_err(&table_with_refs(), action().rename_branch("dev", "v1")).await,
            (ErrorKind::DataInvalid, "Ref v1 already exists".to_string())
        );
    }

    #[tokio::test]
    async fn test_remove_branch() {
        let table = table_with_refs();
        assert_eq!(
            commit(&table, action().remove_branch("dev")).await,
            (
                vec![remove("dev")],
                requirements(&table, &[("dev", Some(OLD_SNAPSHOT))])
            )
        );
    }

    #[tokio::test]
    async fn test_remove_branch_rejects_missing_branch() {
        assert_eq!(
            commit_err(&make_v2_table(), action().remove_branch("dev")).await,
            (
                ErrorKind::DataInvalid,
                "Branch does not exist: dev".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_remove_branch_rejects_tag() {
        assert_eq!(
            commit_err(&table_with_refs(), action().remove_branch("v1")).await,
            (
                ErrorKind::DataInvalid,
                "Ref v1 is a tag not a branch".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_remove_branch_rejects_main() {
        assert_eq!(
            commit_err(&make_v2_table(), action().remove_branch(MAIN_BRANCH)).await,
            (
                ErrorKind::DataInvalid,
                "Cannot remove main branch".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_set_branch_retention() {
        let table = table_with_refs();
        let action = action()
            .set_min_snapshots_to_keep("dev", 2)
            .set_max_snapshot_age_ms("dev", 3);
        let expected = SnapshotReference::new(
            OLD_SNAPSHOT,
            SnapshotRetention::branch(Some(2), Some(3), None),
        );
        assert_eq!(
            commit(&table, action).await,
            (
                vec![set("dev", expected)],
                requirements(&table, &[("dev", Some(OLD_SNAPSHOT))])
            )
        );
    }

    #[tokio::test]
    async fn test_set_min_snapshots_to_keep_rejects_non_positive_count() {
        for count in [0, -1] {
            assert_eq!(
                commit_err(
                    &table_with_refs(),
                    action().set_min_snapshots_to_keep("dev", count)
                )
                .await,
                (
                    ErrorKind::DataInvalid,
                    format!("Min snapshots to keep must be greater than 0, was {count}")
                )
            );
        }
    }

    #[tokio::test]
    async fn test_set_min_snapshots_to_keep_rejects_tag() {
        assert_eq!(
            commit_err(
                &table_with_refs(),
                action().set_min_snapshots_to_keep("v1", 2)
            )
            .await,
            (
                ErrorKind::DataInvalid,
                "Ref v1 is a tag not a branch".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_set_max_snapshot_age_ms_rejects_non_positive_age() {
        for age in [0, -1] {
            assert_eq!(
                commit_err(
                    &table_with_refs(),
                    action().set_max_snapshot_age_ms("dev", age)
                )
                .await,
                (
                    ErrorKind::DataInvalid,
                    format!("Max snapshot age must be greater than 0 ms, was {age}")
                )
            );
        }
    }

    #[tokio::test]
    async fn test_set_max_snapshot_age_ms_rejects_tag() {
        assert_eq!(
            commit_err(
                &table_with_refs(),
                action().set_max_snapshot_age_ms("v1", 3)
            )
            .await,
            (
                ErrorKind::DataInvalid,
                "Ref v1 is a tag not a branch".to_string()
            )
        );
    }

    #[tokio::test]
    async fn test_tag_after_append_tags_the_appended_snapshot_in_one_commit() {
        let base = committable(make_v2_minimal_table());
        let catalog = catalog_serving(vec![base.clone()], 1);

        let tx = Transaction::new(&base);
        let tx = tx
            .fast_append()
            .add_data_files(vec![data_file(&base, "test/a.parquet", 1)])
            .apply(tx)
            .unwrap();
        let tx = tx
            .manage_snapshots()
            .create_tag("v1", main_ref())
            .apply(tx)
            .unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let appended = table.metadata().current_snapshot_id().unwrap();
        assert_eq!(table.metadata().refs.get("v1"), Some(&tag(appended, None)));
    }

    #[tokio::test]
    async fn test_tag_before_append_tags_the_previous_snapshot() {
        let base = committable(make_v2_minimal_table());
        let base = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;
        let previous = base.metadata().current_snapshot_id().unwrap();
        let catalog = catalog_serving(vec![base.clone()], 1);

        let tx = Transaction::new(&base);
        let tx = tx
            .manage_snapshots()
            .create_tag("v1", main_ref())
            .apply(tx)
            .unwrap();
        let tx = tx
            .fast_append()
            .add_data_files(vec![data_file(&base, "test/b.parquet", 1)])
            .apply(tx)
            .unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        assert_ne!(table.metadata().current_snapshot_id(), Some(previous));
        assert_eq!(table.metadata().refs.get("v1"), Some(&tag(previous, None)));
    }

    #[tokio::test]
    async fn test_two_actions_on_one_tag_send_both_updates_and_the_first_requirement() {
        let base = committable(make_v2_table());
        let sent = Arc::new(Mutex::new(None));
        let mut catalog = MockCatalog::new();
        let loaded = base.clone();
        catalog.expect_load_table().returning_st(move |_| {
            let table = loaded.clone();
            Box::pin(async move { Ok(table) })
        });
        let (captured, result) = (sent.clone(), base.clone());
        catalog
            .expect_update_table()
            .returning_st(move |mut commit| {
                *captured.lock().unwrap() =
                    Some((commit.take_updates(), commit.take_requirements()));
                let result = result.clone();
                Box::pin(async move { UpdateTableResult::from_table(&result) })
            });

        let tx = Transaction::new(&base);
        let tx = tx
            .manage_snapshots()
            .create_tag("v1", SnapshotTarget::Snapshot(OLD_SNAPSHOT))
            .apply(tx)
            .unwrap();
        let tx = tx
            .manage_snapshots()
            .replace_tag("v1", main_ref())
            .apply(tx)
            .unwrap();
        tx.commit(&catalog).await.unwrap();

        assert_eq!(
            sent.lock().unwrap().take(),
            Some((
                vec![
                    set("v1", tag(OLD_SNAPSHOT, None)),
                    set("v1", tag(CURRENT_SNAPSHOT, None)),
                ],
                requirements(&base, &[("v1", None)]),
            ))
        );
    }

    /// A concurrent writer commits between the first attempt's load and its commit, so the
    /// append is rebased and the tag must follow it.
    #[tokio::test]
    async fn test_tag_after_append_follows_the_append_across_a_retry() {
        let base = committable(make_v2_minimal_table());
        let concurrent = append_to(&base, vec![data_file(&base, "test/b.parquet", 1)]).await;
        let catalog = catalog_serving(vec![base.clone(), concurrent.clone()], 2);

        let tx = Transaction::new(&base);
        let tx = tx
            .fast_append()
            .add_data_files(vec![data_file(&base, "test/a.parquet", 1)])
            .apply(tx)
            .unwrap();
        let tx = tx
            .manage_snapshots()
            .create_tag("v1", main_ref())
            .apply(tx)
            .unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let appended = table.metadata().current_snapshot().unwrap();
        assert_eq!(
            appended.parent_snapshot_id(),
            concurrent.metadata().current_snapshot_id()
        );
        assert_eq!(
            table.metadata().refs.get("v1"),
            Some(&tag(appended.snapshot_id(), None))
        );
    }

    /// A concurrent writer commits to `main` between the first attempt's load and its commit.
    #[tokio::test]
    async fn test_replace_branch_moves_main_across_a_retry() {
        let base = committable(make_v2_minimal_table());
        let first = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;
        let target = first.metadata().current_snapshot_id().unwrap();
        let second = append_to(&first, vec![data_file(&first, "test/b.parquet", 1)]).await;
        let concurrent = append_to(&second, vec![data_file(&second, "test/c.parquet", 1)]).await;
        let catalog = catalog_serving(vec![second.clone(), concurrent], 2);

        let tx = Transaction::new(&second);
        let tx = tx
            .manage_snapshots()
            .replace_branch(MAIN_BRANCH, SnapshotTarget::Snapshot(target))
            .apply(tx)
            .unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        assert_eq!(
            table.metadata().refs.get(MAIN_BRANCH),
            Some(&branch(target, None))
        );
    }

    /// A concurrent writer commits to `main` between the first attempt's load and its commit, so
    /// the append is rebased and the branch must follow it.
    #[tokio::test]
    async fn test_fast_forward_branch_after_append_follows_the_append_across_a_retry() {
        let base = committable(make_v2_minimal_table());
        let base = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;
        let first = base.metadata().current_snapshot_id().unwrap();
        let base = with_ref(base, "dev", branch(first, None));
        let concurrent = append_to(&base, vec![data_file(&base, "test/b.parquet", 1)]).await;
        let catalog = catalog_serving(vec![base.clone(), concurrent.clone()], 2);

        let tx = Transaction::new(&base);
        let tx = tx
            .fast_append()
            .add_data_files(vec![data_file(&base, "test/c.parquet", 1)])
            .apply(tx)
            .unwrap();
        let tx = tx
            .manage_snapshots()
            .fast_forward_branch("dev", main_ref())
            .apply(tx)
            .unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let appended = table.metadata().current_snapshot().unwrap();
        assert_eq!(
            appended.parent_snapshot_id(),
            concurrent.metadata().current_snapshot_id()
        );
        assert_eq!(
            table.metadata().refs.get("dev"),
            Some(&branch(appended.snapshot_id(), None))
        );
    }

    /// A concurrent writer moves the branch past the target between the first attempt's load and
    /// its commit.
    #[tokio::test]
    async fn test_fast_forward_branch_fails_on_retry_when_the_branch_moved_past_the_target() {
        let base = committable(make_v2_minimal_table());
        let base = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;
        let first = base.metadata().current_snapshot_id().unwrap();
        let base = with_ref(base, "dev", branch(first, None));
        let base = append_to(&base, vec![data_file(&base, "test/b.parquet", 1)]).await;
        let target = base.metadata().current_snapshot_id().unwrap();
        let concurrent = append_to(&base, vec![data_file(&base, "test/c.parquet", 1)]).await;
        let latest = concurrent.metadata().current_snapshot_id().unwrap();
        let concurrent = with_ref(concurrent, "dev", branch(latest, None));
        let catalog = catalog_serving(vec![base.clone(), concurrent], 1);

        let tx = Transaction::new(&base);
        let tx = tx
            .manage_snapshots()
            .fast_forward_branch("dev", SnapshotTarget::Snapshot(target))
            .apply(tx)
            .unwrap();
        let err = tx.commit(&catalog).await.unwrap_err();

        assert_eq!(
            (err.kind(), err.message().to_string()),
            (
                ErrorKind::DataInvalid,
                format!("Cannot fast-forward: dev is not an ancestor of snapshot {target}")
            )
        );
    }
}
