// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::served_storage::{StorageFile, StorageMetadata};
use std::path::Path;

pub(super) const FORMAT: &[u8] = b"TS-SLAB-IDENTITY-2\n";

#[cfg(test)]
#[path = "durable_namespace_tests.rs"]
mod tests;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Binding {
    Root {
        token: String,
    },
    Quarantine {
        token: String,
        name: String,
        arrived_ms: u64,
    },
    Lazy {
        token: String,
    },
    LegacyAmbiguous,
    Absent,
}

impl Default for Binding {
    fn default() -> Self {
        Self::Absent
    }
}

impl Binding {
    fn object(&self) -> Option<&str> {
        match self {
            Self::Root { token } | Self::Quarantine { token, .. } => Some(token),
            _ => None,
        }
    }
    fn validate(&self, id: u64) -> Result<(), String> {
        match self {
            Self::Root { token } | Self::Lazy { token } => valid_token(token),
            Self::Quarantine { token, name, .. } => {
                valid_token(token)?;
                valid_name(id, name)
            }
            _ => Ok(()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct History {
    pub id: u64,
    pub token: String,
    pub name: String,
    pub arrived_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Action {
    Install,
    BindLazy,
    DestroyRoot,
    Quarantine,
    Restore,
    Purge { entry: History },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Intent {
    pub id: u64,
    pub nonce: String,
    pub before: Binding,
    pub after: Binding,
    pub before_descriptor: Option<BlockStoreSlabDescriptor>,
    pub action: Action,
    pub created_reservation_owner: Option<u64>,
}

impl Intent {
    /// The shard that owns this slab: what its descriptor named when the plan was made, or, for a
    /// slab this plan creates, the owner its new reservation records. `None` for an unowned slab.
    pub(super) fn owner(&self) -> Option<u64> {
        self.before_descriptor
            .as_ref()
            .and_then(|descriptor| descriptor.owner_shard_id)
            .or(self.created_reservation_owner)
    }

    pub(super) fn capture_new_reservation(
        &mut self,
        root: &Path,
        owner: Option<u64>,
    ) -> Result<(), BlockStoreError> {
        let path = owned_writer::reservation_path(root, self.id);
        if owner.is_some() && !crate::served_storage::try_exists(&path)? {
            if crate::served_storage::try_exists(path.with_extension("writing"))? {
                return Err(invalid("unresolved ownership reservation staging file"));
            }
            self.created_reservation_owner = owner;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Catalog {
    pub highwater: Option<u64>,
    pub current: BTreeMap<u64, Binding>,
    pub history: BTreeMap<String, History>,
    pub pending: BTreeMap<u64, Intent>,
}

impl Catalog {
    /// Whether a file under this slab's root name is one of this store's incarnations.
    ///
    /// A file at a slab name with no root binding is not the store's: it is never read, moved or
    /// deleted, and its id is fenced from allocation at open. Every per-slab walk over the store
    /// root filters through this.
    pub(super) fn binds_root(&self, id: u64) -> bool {
        matches!(self.current.get(&id), Some(Binding::Root { .. }))
    }
}

#[derive(Debug)]
pub(super) struct Slot {
    pub(super) id: u64,
    pub(super) binding: Binding,
}

#[derive(Debug)]
pub(super) struct DiskCatalog {
    pub(super) highwater: Option<u64>,
    pub(super) current: Vec<Slot>,
    pub(super) history: Vec<History>,
    pub(super) pending: Vec<Intent>,
}

fn valid_token(token: &str) -> Result<(), String> {
    if token.len() == 32 && token.bytes().all(|c| c.is_ascii_hexdigit()) {
        Ok(())
    } else {
        Err("invalid physical incarnation token".into())
    }
}

fn valid_name(id: u64, name: &str) -> Result<(), String> {
    if Path::new(name).file_name().and_then(|n| n.to_str()) == Some(name)
        && !name.contains(['/', '\\'])
        && delayed_destroy_slab_id_from_name(std::ffi::OsStr::new(name)) == Some(id)
    {
        Ok(())
    } else {
        Err("invalid quarantine locator".into())
    }
}

fn invalid(reason: impl Into<String>) -> BlockStoreError {
    std::io::Error::new(std::io::ErrorKind::InvalidData, reason.into()).into()
}

#[cfg(test)]
thread_local! {
    static SLAB_TOKEN_SEQUENCE: std::cell::Cell<Option<u128>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn with_slab_token_sequence<T>(phase: u64, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<u128>);

    impl Drop for Restore {
        fn drop(&mut self) {
            SLAB_TOKEN_SEQUENCE.set(self.0);
        }
    }

    // Reserve a separate range for each mirrored fixture operation.
    let _restore = Restore(SLAB_TOKEN_SEQUENCE.replace(Some(u128::from(phase) << 64)));
    run()
}

pub(super) fn token() -> String {
    #[cfg(test)]
    if let Some(value) = SLAB_TOKEN_SEQUENCE.get() {
        assert_ne!(value as u64, u64::MAX, "fixture exhausted its slab token range");
        SLAB_TOKEN_SEQUENCE.set(Some(value + 1));
        return format!("{value:032x}");
    }
    uuid::Uuid::new_v4().simple().to_string()
}
pub(super) fn marker(root: &Path) -> PathBuf {
    root.join(".block_segment_identity_v2")
}
pub(super) fn objects(root: &Path) -> PathBuf {
    root.join(".block_segment_identity")
}
pub(super) fn object(root: &Path, id: u64, token: &str) -> PathBuf {
    objects(root).join(format!("{id:020}.{token}.seg"))
}
fn temporary(root: &Path, plan: &Intent) -> PathBuf {
    root.join(format!(
        ".block_segment_install.{}.{:020}.tmp",
        plan.nonce, plan.id
    ))
}

impl Catalog {
    pub(super) fn delayed_reports(
        &self,
        root: &Path,
    ) -> Result<Vec<BlockStoreDelayedDestroySlabReport>, BlockStoreError> {
        let mut reports = Vec::new();
        for (&id, binding) in &self.current {
            if let Binding::Quarantine { name, .. } = binding {
                let path = delayed_destroy_dir(root).join(name);
                let metadata = crate::served_storage::metadata(&path)?;
                reports.push(BlockStoreDelayedDestroySlabReport {
                    block_slab_id: id,
                    physical_bytes: metadata.len(),
                    modified_unix_ms: file_modified_unix_ms(&path),
                });
            }
        }
        Ok(reports)
    }

    pub(super) fn apply_lifecycle(&self, slabs: &mut SlabCatalog) -> bool {
        let mut changed = false;
        for mut row in slabs.values_mut() {
            changed |= self.apply_lifecycle_row(row.block_slab_id, &mut row);
        }
        changed
    }

    pub(super) fn apply_lifecycle_row(
        &self,
        id: u64,
        row: &mut BlockStoreSlabDescriptor,
    ) -> bool {
        let old = (row.state, row.updated_unix_ms);
        match self.current.get(&id) {
            Some(Binding::Root { .. }) => {
                if row.state != BlockStoreSlabState::Active {
                    row.state = BlockStoreSlabState::Sealed;
                }
            }
            Some(Binding::Quarantine { arrived_ms, .. }) => {
                row.state = BlockStoreSlabState::DelayedDestroy;
                row.updated_unix_ms = Some(*arrived_ms);
            }
            Some(Binding::Lazy { .. }) => row.state = BlockStoreSlabState::Sealed,
            Some(Binding::LegacyAmbiguous) => row.state = BlockStoreSlabState::DelayedDestroy,
            _ if self.highwater.is_some_and(|high| id <= high) => {
                row.state = BlockStoreSlabState::Purged
            }
            _ => {}
        }
        old != (row.state, row.updated_unix_ms)
    }

    pub(super) fn to_wire(
        &self,
    ) -> Result<super::durable_namespace_wire::WireCatalog, BlockStoreError> {
        self.validate().map_err(invalid)?;
        let disk = DiskCatalog {
            highwater: self.highwater,
            current: self
                .current
                .iter()
                .map(|(&id, binding)| Slot {
                    id,
                    binding: binding.clone(),
                })
                .collect(),
            history: self.history.values().cloned().collect(),
            pending: self.pending.values().cloned().collect(),
        };
        Ok(super::durable_namespace_wire::catalog_to_wire(&disk))
    }

    pub(super) fn from_wire(
        wire: super::durable_namespace_wire::WireCatalog,
    ) -> Result<Self, String> {
        let disk = super::durable_namespace_wire::catalog_from_wire(wire)?;
        let mut catalog = Self::default();
        catalog.highwater = disk.highwater;
        for slot in disk.current {
            if catalog.current.insert(slot.id, slot.binding).is_some() {
                return Err("duplicate incarnation slot".into());
            }
        }
        for entry in disk.history {
            if catalog.history.insert(entry.name.clone(), entry).is_some() {
                return Err("duplicate quarantine identity".into());
            }
        }
        for intent in disk.pending {
            if catalog.pending.insert(intent.id, intent).is_some() {
                return Err("duplicate namespace intent".into());
            }
        }
        catalog.validate()?;
        Ok(catalog)
    }

    pub(super) fn validate(&self) -> Result<(), String> {
        if self
            .highwater
            .is_some_and(|id| id > MAX_ADDRESSABLE_BLOCK_SLAB_ID)
        {
            return Err("identity high-water mark is out of range".into());
        }
        for (&id, binding) in &self.current {
            if id > MAX_ADDRESSABLE_BLOCK_SLAB_ID {
                return Err("incarnation slab ID is out of range".into());
            }
            if self.highwater.is_none_or(|high| id > high) {
                return Err("incarnation exceeds its durable high-water mark".into());
            }
            binding.validate(id)?;
            if let Binding::Quarantine {
                token,
                name,
                arrived_ms,
            } = binding
            {
                let entry = self
                    .history
                    .get(name)
                    .ok_or("current quarantine has no identity")?;
                if entry.id != id || &entry.token != token || entry.arrived_ms != *arrived_ms {
                    return Err("current quarantine identity disagrees".into());
                }
            }
        }
        for (name, entry) in &self.history {
            if name != &entry.name || entry.id > MAX_ADDRESSABLE_BLOCK_SLAB_ID {
                return Err("invalid quarantine identity key".into());
            }
            if self.highwater.is_none_or(|high| entry.id > high) {
                return Err("history exceeds its durable high-water mark".into());
            }
            valid_name(entry.id, name)?;
            valid_token(&entry.token)?;
        }
        for (&id, intent) in &self.pending {
            if intent.created_reservation_owner.is_some()
                && !matches!(intent.action, Action::Install)
            {
                return Err("ownership reservation is not an install intent".into());
            }
            if id != intent.id || id > MAX_ADDRESSABLE_BLOCK_SLAB_ID {
                return Err("invalid namespace intent key".into());
            }
            if self.highwater.is_none_or(|high| id > high) {
                return Err("intent exceeds its durable high-water mark".into());
            }
            valid_token(&intent.nonce)?;
            intent.before.validate(id)?;
            intent.after.validate(id)?;
            if self.current.get(&id).cloned().unwrap_or_default() != intent.before {
                return Err("namespace intent lost its committed predecessor".into());
            }
            let coherent = match (&intent.action, &intent.before, &intent.after) {
                (Action::Install, _, Binding::Root { .. }) => true,
                (Action::BindLazy, _, Binding::Lazy { .. }) => true,
                (Action::DestroyRoot, Binding::Root { .. }, Binding::Absent) => true,
                (
                    Action::Quarantine,
                    Binding::Root { token: old },
                    Binding::Quarantine {
                        token: new, name, ..
                    },
                ) => {
                    old == new
                        && name
                            == &format!("block_segment_{id:020}.seg.deleted.{new}.{}", intent.nonce)
                }
                (
                    Action::Restore,
                    Binding::Quarantine { token: old, .. },
                    Binding::Root { token: new },
                ) => old == new,
                (Action::Purge { entry }, before, after) => {
                    self.history.get(&entry.name) == Some(entry)
                        && entry.id == id
                        && match before {
                            Binding::Quarantine { name, .. } if name == &entry.name => {
                                *after == Binding::Absent
                            }
                            _ => before == after,
                        }
                }
                _ => false,
            };
            if !coherent {
                return Err("incoherent namespace transition".into());
            }
            if intent
                .before_descriptor
                .as_ref()
                .is_some_and(|row| row.block_slab_id != id)
            {
                return Err("namespace intent descriptor belongs to another slab".into());
            }
        }
        Ok(())
    }

    fn referenced_objects(&self) -> BTreeSet<(u64, String)> {
        let mut keep = BTreeSet::new();
        for (&id, binding) in &self.current {
            if let Some(token) = binding.object() {
                keep.insert((id, token.into()));
            }
        }
        for entry in self.history.values() {
            keep.insert((entry.id, entry.token.clone()));
        }
        for intent in self.pending.values() {
            for binding in [&intent.before, &intent.after] {
                if let Some(token) = binding.object() {
                    keep.insert((intent.id, token.into()));
                }
            }
        }
        keep
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct IoCounts {
    pub publications: u64,
    pub metadata_syncs: u64,
    pub directory_syncs: u64,
    pub data_syncs: u64,
    pub links: u64,
}
#[cfg(test)]
thread_local! { static COUNTS: std::cell::Cell<IoCounts> = const { std::cell::Cell::new(IoCounts { publications: 0, metadata_syncs: 0, directory_syncs: 0, data_syncs: 0, links: 0 }) }; }
#[cfg(test)]
pub(super) fn counts() -> IoCounts {
    COUNTS.with(|counts| counts.replace(IoCounts::default()))
}

#[cfg(test)]
pub(super) fn adopt_legacy_fixture(store: &BlockStore) {
    // Scale fixtures seed files directly instead of issuing N whole-catalog
    // installs. Give that setup the same identity proof as a cold legacy open.
    let (slabs, previous) = {
        let inner = store.catalog();
        assert!(inner.namespace.pending.is_empty());
        assert!(inner.read_pins.is_empty());
        (inner.slabs.snapshot(), inner.namespace.clone())
    };
    let mut catalog = migrate(&store.read_view.root, &slabs, Some(&previous), false).unwrap();
    catalog.current.extend(previous.current);
    catalog.history.extend(previous.history);
    catalog.highwater = catalog.highwater.max(previous.highwater);
    let mut tickets = catalog
        .current
        .keys()
        .map(|id| store.slab_operation(*id).unwrap())
        .collect::<Vec<_>>();
    for ticket in &mut tickets {
        ticket.advance(store);
    }
    let mut inner = store.catalog();
    std::sync::Arc::make_mut(&mut inner.pin_revision);
    inner.namespace = catalog;
    inner.persist_slab_manifest_counted().unwrap();
    for ticket in &tickets {
        ticket
            .bind_durable(store, &inner.namespace.current[&ticket.completion().slab()])
            .unwrap();
        ticket.confirm_namespace(store).unwrap();
    }
    drop(inner);
    let catalog = store.catalog().namespace.clone();
    cleanup_objects(
        &store.read_view.root,
        &catalog,
        orphan_objects(&store.read_view.root).unwrap(),
    )
    .unwrap();
}
#[cfg(test)]
pub(super) fn note_publication() {
    COUNTS.with(|counts| {
        let mut value = counts.get();
        value.publications += 1;
        counts.set(value);
    });
}
#[cfg(test)]
pub(super) fn note_metadata_sync() {
    COUNTS.with(|counts| {
        let mut value = counts.get();
        value.metadata_syncs += 1;
        counts.set(value);
    });
}

pub(super) fn sync_dir(root: &Path) -> Result<(), BlockStoreError> {
    let file = crate::served_storage::open_read(root)?;
    #[cfg(test)]
    {
        COUNTS.with(|counts| {
            let mut value = counts.get();
            value.directory_syncs += 1;
            counts.set(value);
        });
        slab_operations::error("identity_directory_sync")?;
    }
    paths::note_directory_sync();
    file.sync_all()?;
    Ok(())
}

#[cfg(test)]
pub(super) fn note_owned_directory_barrier() {
    COUNTS.with(|counts| {
        let mut value = counts.get();
        value.directory_syncs += 1;
        counts.set(value);
    });
}

pub(super) fn sync_names(
    root: &Path,
    root_changed: bool,
    trash_changed: bool,
) -> Result<(), BlockStoreError> {
    #[cfg(test)]
    if root_changed || trash_changed {
        slab_operations::error("namespace_sync")?;
    }
    if root_changed {
        sync_dir(root)?;
    }
    if trash_changed {
        sync_dir(&delayed_destroy_dir(root))?;
    }
    Ok(())
}

/// `sync_names`, plus the directory of every shard in `owners` when names changed: a slab named
/// into or out of a shard's directory is durable only once that directory is synced.
pub(super) fn sync_names_for(
    root: &Path,
    owners: impl IntoIterator<Item = Option<u64>>,
    root_changed: bool,
    trash_changed: bool,
) -> Result<(), BlockStoreError> {
    sync_names(root, root_changed, trash_changed)?;
    if root_changed {
        let shards = owners.into_iter().flatten().collect::<BTreeSet<_>>();
        for shard in shards {
            let dir = super::paths::shard_dir(root, shard);
            if crate::served_storage::try_exists(&dir)? {
                sync_dir(&dir)?;
            }
        }
    }
    Ok(())
}

/// `sync_names` over every shard directory, for recovery at open, where any shard's names may
/// have changed.
pub(super) fn sync_names_all(
    root: &Path,
    root_changed: bool,
    trash_changed: bool,
) -> Result<(), BlockStoreError> {
    sync_names(root, root_changed, trash_changed)?;
    if root_changed {
        for dir in super::paths::shard_dirs(root)? {
            sync_dir(&dir)?;
        }
    }
    Ok(())
}

fn hard_link(from: &Path, to: &Path) -> Result<(), BlockStoreError> {
    #[cfg(test)]
    COUNTS.with(|counts| {
        let mut value = counts.get();
        value.links += 1;
        counts.set(value);
    });
    crate::served_storage::hard_link(from, to)?;
    Ok(())
}

fn same_file(a: &Path, b: &Path) -> Result<bool, BlockStoreError> {
    let a = crate::served_storage::symlink_metadata(a)?;
    let b = crate::served_storage::symlink_metadata(b)?;
    same_file_metadata(&a, &b)
}

fn same_file_metadata(a: &StorageMetadata, b: &StorageMetadata) -> Result<bool, BlockStoreError> {
    if !a.is_file() || !b.is_file() {
        return Err(invalid("incarnation alias is not a regular file"));
    }
    // Device and inode on local disk; the object holding the file on an object store.
    #[cfg(unix)]
    {
        Ok(a.identity() == b.identity())
    }
    #[cfg(not(unix))]
    {
        let _ = (a, b);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "durable slab identity requires stable file identity support",
        )
        .into())
    }
}

pub(super) fn require_open_alias(root: &Path, id: u64, token: &str, file: &StorageFile) -> Result<(), BlockStoreError> {
    verified_open_alias_metadata(root, id, token, file).map(|_| ())
}

pub(super) fn verified_open_alias_metadata(
    root: &Path,
    id: u64,
    token: &str,
    file: &StorageFile,
) -> Result<StorageMetadata, BlockStoreError> {
    let metadata = file.metadata()?;
    if same_file_metadata(&crate::served_storage::symlink_metadata(object(root, id, token))?, &metadata)? {
        Ok(metadata)
    } else {
        Err(invalid("opened slab does not match its committed incarnation"))
    }
}

fn require_alias(root: &Path, id: u64, token: &str, path: &Path) -> Result<(), BlockStoreError> {
    if same_file(&object(root, id, token), path)? {
        Ok(())
    } else {
        Err(invalid(
            "physical alias does not match its committed incarnation",
        ))
    }
}

fn remove_alias(root: &Path, id: u64, token: &str, path: &Path) -> Result<bool, BlockStoreError> {
    if !crate::served_storage::try_exists(path)? {
        return Ok(false);
    }
    // An intent whose candidate was never written has no anchor, so nothing at this path can be
    // its alias: a file there belongs to someone else and is left as it is.
    if !crate::served_storage::try_exists(object(root, id, token))? {
        return Ok(false);
    }
    require_alias(root, id, token, path)?;
    crate::served_storage::remove(path)?;
    Ok(true)
}

fn ensure_alias(
    root: &Path,
    plan: &Intent,
    token: &str,
    path: &Path,
) -> Result<bool, BlockStoreError> {
    let anchor = object(root, plan.id, token);
    if crate::served_storage::try_exists(path)? {
        if same_file(&anchor, path)? {
            return Ok(false);
        }
        let allowed = match (&plan.action, plan.after.object()) {
            (Action::Install, Some(candidate)) if path == slab_path_of(root, plan.owner(), plan.id) => {
                same_file(&object(root, plan.id, candidate), path)?
            }
            _ => false,
        };
        if !allowed {
            return Err(invalid("recovery encountered an unrelated physical alias"));
        }
    }
    let temp = temporary(root, plan);
    if crate::served_storage::try_exists(&temp)? {
        remove_alias(root, plan.id, token, &temp)?;
    }
    ensure_slab_dir(root, path)?;
    hard_link(&anchor, &temp)?;
    crate::served_storage::rename(&temp, path)?;
    Ok(true)
}

fn clean_temporary(root: &Path, plan: &Intent) -> Result<bool, BlockStoreError> {
    let path = temporary(root, plan);
    if !crate::served_storage::try_exists(&path)? {
        return Ok(false);
    }
    let tokens = [
        plan.before.object(),
        plan.after.object(),
        match &plan.action {
            Action::Purge { entry } => Some(entry.token.as_str()),
            _ => None,
        },
    ];
    for token in tokens.into_iter().flatten() {
        let anchor = object(root, plan.id, token);
        if crate::served_storage::try_exists(&anchor)? && same_file(&anchor, &path)? {
            crate::served_storage::remove(path)?;
            return Ok(true);
        }
    }
    Err(invalid("unrecognized pending namespace temporary"))
}

fn rollback(
    root: &Path,
    plan: &Intent,
    tally: &mut BlockStoreReadTally,
) -> Result<(bool, bool), BlockStoreError> {
    let mut root_changed = clean_temporary(root, plan)?;
    let mut trash_changed = false;
    match &plan.before {
        Binding::Root { token } => {
            root_changed |= ensure_alias(root, plan, token, &slab_path_of(root, plan.owner(), plan.id))?
        }
        Binding::Quarantine { token, name, .. } => {
            let changed = ensure_alias(root, plan, token, &delayed_destroy_dir(root).join(name))?;
            root_changed |= changed;
            trash_changed |= changed;
            if let Some(candidate) = plan.after.object() {
                root_changed |= remove_alias(root, plan.id, candidate, &slab_path_of(root, plan.owner(), plan.id))?;
            }
        }
        _ => {
            if let Some(candidate) = plan.after.object() {
                root_changed |= remove_alias(root, plan.id, candidate, &slab_path_of(root, plan.owner(), plan.id))?;
            }
        }
    }
    if let Action::Quarantine = &plan.action {
        if let Binding::Quarantine { token, name, .. } = &plan.after {
            trash_changed |=
                remove_alias(root, plan.id, token, &delayed_destroy_dir(root).join(name))?;
        }
    }
    if let Action::Purge { entry } = &plan.action {
        let changed = ensure_alias(
            root,
            plan,
            &entry.token,
            &delayed_destroy_dir(root).join(&entry.name),
        )?;
        root_changed |= changed;
        trash_changed |= changed;
    }
    if let Some(owner) = plan.created_reservation_owner {
        let expected = super::record::encode_slab_owner(plan.id, owner);
        let published = owned_writer::reservation_path(root, plan.id);
        // An id this intent allocated (no prior binding) keeps its published reservation: the
        // id stays recorded as allocated to its owner, and the next roll moves past it. Only an
        // install over an existing binding hands its reservation back, along with the binding.
        let allocated = matches!(plan.before, Binding::Absent);
        let staged = [
            (published.clone(), false),
            (published.with_extension("writing"), true),
        ];
        for (path, partial) in staged.into_iter().filter(|(_, partial)| *partial || !allocated) {
            match read_block_store_file(&path, tally)
                .map(|read| read.into_bytes_charged_to_the_process_only())
            {
                Ok(bytes) if bytes == expected || (partial && expected.starts_with(&bytes)) => {
                    crate::served_storage::remove(path)?;
                    root_changed = true;
                }
                Ok(_) => {
                    return Err(invalid(
                        "pending ownership reservation has unrelated contents",
                    ))
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    // A prior attempt may have changed names but failed its directory barrier.
    // Retried recovery owes that barrier even when the aliases already match.
    match plan.action {
        Action::Install | Action::DestroyRoot => root_changed = true,
        Action::Quarantine | Action::Restore => {
            root_changed = true;
            trash_changed = true;
        }
        Action::Purge { .. } => trash_changed = true,
        Action::BindLazy => {}
    }
    Ok((root_changed, trash_changed))
}

fn migrate_anchor(root: &Path, id: u64, path: &Path) -> Result<String, BlockStoreError> {
    if !crate::served_storage::symlink_metadata(path)?.is_file() {
        return Err(invalid("legacy slab is not a regular file"));
    }
    let token = token();
    #[cfg(test)]
    COUNTS.with(|counts| {
        let mut value = counts.get();
        value.data_syncs += 1;
        counts.set(value);
    });
    crate::served_storage::open_read(path)?.sync_all()?;
    hard_link(path, &object(root, id, &token))?;
    Ok(token)
}

/// Older owned writers stored the slab at the root while recording its owner in a reservation.
/// Publish the shard-directory name before dropping the root name so an interrupted move can resume.
fn migrate_legacy_owned_slab_paths(root: &Path) -> Result<(), BlockStoreError> {
    for id in owned_writer::owned_format_ids(root)? {
        let old_path = slab_path_of(root, None, id);
        let metadata = match crate::served_storage::symlink_metadata(&old_path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        if !metadata.is_file() {
            return Err(invalid("legacy owned slab is not a regular file"));
        }
        let owner = owned_writer::stored_slab_owner(root, id)?
            .ok_or_else(|| invalid("legacy owned slab reservation disappeared"))?;
        owned_writer::validate_legacy_slab_owner(&old_path, id, owner)?;
        let new_path = slab_path_of(root, Some(owner), id);
        let shard_dir = new_path.parent().expect("owned slab has a shard directory");
        crate::served_storage::create_dir_all(shard_dir)?;
        if !crate::served_storage::try_exists(&new_path)? {
            hard_link(&old_path, &new_path)?;
        }
        if !same_file(&old_path, &new_path)? {
            return Err(invalid("legacy owned slab conflicts with the shard-directory file"));
        }
        sync_dir(shard_dir)?;
        sync_dir(root)?;
        crate::served_storage::remove(&old_path)?;
        sync_dir(root)?;
    }
    Ok(())
}

fn migrate(
    root: &Path,
    slabs: &BTreeMap<u64, BlockStoreSlabDescriptor>,
    trusted: Option<&Catalog>,
    trusted_legacy_descriptors: bool,
) -> Result<Catalog, BlockStoreError> {
    crate::served_storage::create_dir_all(objects(root))?;
    let mut catalog = Catalog::default();
    let roots = slab_ids_at(root)?.into_iter().collect::<BTreeSet<_>>();
    let mut legacy_paths = Vec::new();
    let mut trash = BTreeMap::<u64, Vec<History>>::new();
    let trash_entries = match crate::served_storage::list(delayed_destroy_dir(root)) {
        Ok(entries) => Some(entries),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    for entry in trash_entries.into_iter().flatten() {
        let entry = entry?;
        if let Some(id) = delayed_destroy_slab_id_from_name(&entry.file_name()) {
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| invalid("non-UTF8 legacy quarantine locator"))?;
            valid_name(id, &name).map_err(invalid)?;
            if roots.contains(&id) {
                let Some(Binding::Root { token }) =
                    trusted.and_then(|catalog| catalog.current.get(&id))
                else {
                    return Err(invalid(
                        "legacy root and quarantine have ambiguous incarnation authority",
                    ));
                };
                require_alias(root, id, token, &super::slab_ids::locate_slab_file(root, id))?;
            }
            legacy_paths.push((id, name, entry.path()));
        }
    }
    let mut counts = BTreeMap::<u64, usize>::new();
    for (id, _, _) in &legacy_paths {
        *counts.entry(*id).or_default() += 1;
    }
    for &id in &roots {
        let token = migrate_anchor(root, id, &super::slab_ids::locate_slab_file(root, id))?;
        catalog.current.insert(id, Binding::Root { token });
    }
    for (id, name, path) in legacy_paths {
        let token = migrate_anchor(root, id, &path)?;
        let arrived_ms = slabs
            .get(&id)
            .filter(|_| trusted_legacy_descriptors && counts.get(&id) == Some(&1))
            .filter(|row| row.state == BlockStoreSlabState::DelayedDestroy)
            .and_then(|row| row.updated_unix_ms)
            .unwrap_or_else(now_unix_ms);
        let history = History {
            id,
            token,
            name: name.clone(),
            arrived_ms,
        };
        trash.entry(id).or_default().push(history.clone());
        catalog.history.insert(name, history);
    }
    for (&id, entries) in &trash {
        if roots.contains(&id) {
            continue;
        }
        if entries.len() == 1 {
            let entry = &entries[0];
            catalog.current.insert(
                id,
                Binding::Quarantine {
                    token: entry.token.clone(),
                    name: entry.name.clone(),
                    arrived_ms: entry.arrived_ms,
                },
            );
        } else {
            catalog.current.insert(id, Binding::LegacyAmbiguous);
        }
    }
    for (&id, row) in slabs {
        if !catalog.current.contains_key(&id) && row.state != BlockStoreSlabState::Purged {
            catalog.current.insert(id, Binding::LegacyAmbiguous);
        }
    }
    catalog.highwater = slabs
        .keys()
        .copied()
        .chain(roots.iter().copied())
        .chain(trash.keys().copied())
        .max();
    sync_dir(&objects(root))?;
    catalog.validate().map_err(invalid)?;
    Ok(catalog)
}

fn ensure_committed_alias(
    root: &Path,
    id: u64,
    token: &str,
    path: &Path,
) -> Result<bool, BlockStoreError> {
    let anchor = object(root, id, token);
    if !crate::served_storage::symlink_metadata(&anchor)?.is_file() {
        return Err(invalid("committed incarnation anchor is not regular"));
    }
    if crate::served_storage::try_exists(path)? {
        require_alias(root, id, token, path)?;
        return Ok(false);
    }
    hard_link(&anchor, path)?;
    Ok(true)
}

fn verify_committed(root: &Path, catalog: &Catalog) -> Result<(bool, bool), BlockStoreError> {
    let mut root_changed = false;
    let mut trash_changed = false;
    // A root file with no binding is not this store's and is left as it is; see
    // `Catalog::binds_root`.
    for (&id, binding) in &catalog.current {
        if let Binding::Root { token } = binding {
            root_changed |= ensure_committed_alias(root, id, token, &super::slab_ids::locate_slab_file(root, id))?;
        }
    }
    for entry in catalog.history.values() {
        trash_changed |= ensure_committed_alias(
            root,
            entry.id,
            &entry.token,
            &delayed_destroy_dir(root).join(&entry.name),
        )?;
    }
    Ok((root_changed, trash_changed))
}

/// Rebuild the namespace catalog and the slab descriptors of an identity-enabled store whose
/// manifest is missing or unreadable, from anchor-proven files only.
///
/// A root or quarantine file is bound only when it is the same inode as an anchor for its id, so
/// its identity is proven rather than assumed. A root file with no anchor at all is not the
/// store's and stays unbound (`Catalog::binds_root`). A root file whose id HAS anchors, none of
/// which it matches, is refused: the anchor may be the only copy of that slab, and the open's
/// cleanup would otherwise remove it. An anchor with no file is not bound either, since it can be
/// the remainder of a purge that crashed before removing it. Quarantine arrivals restart their
/// grace window.
fn rebuild_from_anchors(
    root: &Path,
    tally: &mut BlockStoreReadTally,
) -> Result<(BTreeMap<u64, BlockStoreSlabDescriptor>, Catalog), BlockStoreError> {
    let mut anchors = BTreeMap::<u64, Vec<String>>::new();
    if crate::served_storage::metadata(objects(root)).is_ok_and(|metadata| metadata.is_dir()) {
        for (id, token) in orphan_objects(root)? {
            anchors.entry(id).or_default().push(token);
        }
    }
    let proven = |id: u64, path: &Path| -> Result<Option<String>, BlockStoreError> {
        for token in anchors.get(&id).into_iter().flatten() {
            if same_file(&object(root, id, token), path)? {
                return Ok(Some(token.clone()));
            }
        }
        Ok(None)
    };
    let mut catalog = Catalog::default();
    let roots = slab_ids_at(root)?;
    for &id in &roots {
        match proven(id, &super::slab_ids::locate_slab_file(root, id))? {
            Some(token) => {
                catalog.current.insert(id, Binding::Root { token });
            }
            None if anchors.contains_key(&id) => {
                return Err(invalid(
                    "a slab file does not match any anchor recorded for its id",
                ));
            }
            None => {}
        }
    }
    let mut trash = BTreeMap::<u64, Vec<History>>::new();
    let entries = match crate::served_storage::list(delayed_destroy_dir(root)) {
        Ok(entries) => Some(entries),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    for entry in entries.into_iter().flatten() {
        let entry = entry?;
        let Some(id) = delayed_destroy_slab_id_from_name(&entry.file_name()) else { continue };
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| invalid("non-UTF8 quarantine locator"))?;
        valid_name(id, &name).map_err(invalid)?;
        let Some(token) = proven(id, &entry.path())? else { continue };
        let history = History { id, token, name: name.clone(), arrived_ms: now_unix_ms() };
        trash.entry(id).or_default().push(history.clone());
        catalog.history.insert(name, history);
    }
    for (&id, entries) in &trash {
        if catalog.current.contains_key(&id) {
            continue;
        }
        let binding = match entries.as_slice() {
            [entry] => Binding::Quarantine {
                token: entry.token.clone(),
                name: entry.name.clone(),
                arrived_ms: entry.arrived_ms,
            },
            _ => Binding::LegacyAmbiguous,
        };
        catalog.current.insert(id, binding);
    }
    // Every id seen on disk is fenced from allocation, bound or not.
    catalog.highwater = roots
        .iter()
        .copied()
        .chain(trash.keys().copied())
        .chain(anchors.keys().copied())
        .max();
    let bound = roots.into_iter().filter(|id| catalog.binds_root(*id)).collect::<Vec<_>>();
    let mut slabs = slab_manifest::rebuild_slab_manifest_of(root, bound, tally)?.snapshot();
    slabs.retain(|id, _| catalog.current.contains_key(id));
    catalog.validate().map_err(invalid)?;
    Ok((slabs, catalog))
}

fn cleanup_objects(
    root: &Path,
    catalog: &Catalog,
    candidates: impl IntoIterator<Item = (u64, String)>,
) -> Result<(), BlockStoreError> {
    let referenced = catalog.referenced_objects();
    let mut changed = false;
    for (id, token) in candidates {
        if referenced.contains(&(id, token.clone())) {
            continue;
        }
        // Missing candidates may have been unlinked by a failed sync attempt.
        changed = true;
        let path = object(root, id, &token);
        match crate::served_storage::remove(path) {
            Ok(()) => changed = true,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    if changed {
        sync_dir(&objects(root))?;
    }
    Ok(())
}

fn cleanup_with_debt(
    store: &BlockStore,
    catalog: &Catalog,
    candidates: BTreeSet<(u64, String)>,
) -> Result<(), BlockStoreError> {
    let result = cleanup_objects(&store.read_view.root, catalog, candidates.iter().cloned());
    let mut inner = store.catalog();
    if result.is_err() {
        inner.namespace_garbage.extend(candidates);
    } else {
        for entry in candidates {
            inner.namespace_garbage.remove(&entry);
        }
    }
    result
}

fn orphan_objects(root: &Path) -> Result<Vec<(u64, String)>, BlockStoreError> {
    let mut candidates = Vec::new();
    for entry in crate::served_storage::list(objects(root))? {
        let entry = entry?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| invalid("non-UTF8 incarnation object"))?;
        let Some(body) = name.strip_suffix(".seg") else {
            return Err(invalid("unknown file in incarnation object directory"));
        };
        let Some((id, token)) = body.split_once('.') else {
            return Err(invalid("invalid incarnation object name"));
        };
        let id = id
            .parse::<u64>()
            .map_err(|_| invalid("invalid incarnation object ID"))?;
        valid_token(token).map_err(invalid)?;
        if id > MAX_ADDRESSABLE_BLOCK_SLAB_ID || !entry.file_type()?.is_file() {
            return Err(invalid("invalid incarnation object"));
        }
        candidates.push((id, token.to_owned()));
    }
    Ok(candidates)
}

pub(super) fn open(
    root: &Path,
    index: &slab_index::PhysicalIndex,
    tally: &mut BlockStoreReadTally,
    stats: &mut BlockStoreStats,
    awaiting_export_census: bool,
) -> Result<(BTreeMap<u64, BlockStoreSlabDescriptor>, Catalog, bool), BlockStoreError> {
    #[cfg(not(unix))]
    return Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "durable slab identity requires stable file identity support",
    )
    .into());
    let recovered = index.recover()?;
    let head = match read_block_store_file(&marker(root), tally) {
        Ok(bytes) => Some(bytes.into_bytes_charged_to_the_process_only()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    let enabled = head.is_some();
    let indexed = head.as_deref().filter(|bytes| *bytes != FORMAT);
    let old_path = slab_manifest_path(root);
    let has_legacy = crate::served_storage::try_exists(&old_path)?;
    let (mut slabs, mut catalog, legacy) = if let Some(state) = recovered {
        (state.rows, state.catalog, false)
    } else if let Some(bytes) = indexed {
        let state = slab_index::load(root, bytes, tally)?;
        (state.rows, state.catalog, true)
    } else {
        if !enabled {
            if awaiting_export_census {
                return Err(invalid("managed export store has no durable slab identity metadata"));
            }
            // Existing anchors without either recovery authority must never be
            // swept by an accidental standalone open of an engine store.
            if crate::served_storage::try_exists(objects(root))? && !orphan_objects(root)?.is_empty() && !has_legacy {
                return Err(invalid("physical anchors have no matching Index metadata"));
            }
            migrate_legacy_owned_slab_paths(root)?;
        }
        let raw = match read_block_store_file(&slab_manifest_path(root), tally) {
            Ok(bytes) => Some(bytes.into_bytes_charged_to_the_process_only()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        let decoded = raw
            .as_deref()
            .map(super::slab_manifest_wire::decode_slab_manifest_with_identity)
            .transpose();
        match decoded {
            Ok(Some((manifest, Some(catalog)))) => (
                manifest
                    .slabs
                    .into_iter()
                    .map(|row| (row.block_slab_id, row))
                    .collect(),
                catalog,
                true,
            ),
            Ok(Some((manifest, None))) if !enabled => {
                let slabs = manifest
                    .slabs
                    .into_iter()
                    .map(|row| (row.block_slab_id, row))
                    .collect::<BTreeMap<_, _>>();
                let catalog = migrate(root, &slabs, None, true)?;
                (slabs, catalog, true)
            }
            Ok(None) | Err(_) if !enabled => {
                let slabs = slab_manifest::rebuild_slab_manifest_at(root, tally)?.snapshot();
                let catalog = migrate(root, &slabs, None, false)?;
                (slabs, catalog, true)
            }
            // The manifest of an identity-enabled store is gone or unreadable. Losing that one file
            // must not lose the store: every incarnation it bound is still provable from its anchor.
            // A manifest that decodes but carries no identity catalog is still refused below.
            Ok(None) | Err(_) if awaiting_export_census => {
                return Err(invalid("managed export store has no readable authoritative slab catalog"));
            }
            Ok(None) | Err(_) => {
                let (slabs, catalog) = rebuild_from_anchors(root, tally)?;
                (slabs, catalog, true)
            }
            _ => {
                return Err(invalid(
                    "authoritative incarnation manifest is missing, corrupt, or downgraded",
                ))
            }
        }
    };
    let plans = catalog.pending.values().cloned().collect::<Vec<_>>();
    let mut root_changed = false;
    let mut trash_changed = false;
    for plan in &plans {
        let (a, b) = rollback(root, plan, tally)?;
        root_changed |= a;
        trash_changed |= b;
        // An owned row goes back to its shard's meta, which the shard adopts at load.
        match &plan.before_descriptor {
            Some(row) if row.owner_shard_id.is_none() => {
                slabs.insert(plan.id, row.clone());
            }
            _ => {
                slabs.remove(&plan.id);
            }
        }
    }
    catalog.pending.clear();
    // The open holds only rows no shard owns. A slab reserved for a shard gets its row from the
    // shard's meta when the shard adopts it, not from the store's manifest.
    let reserved = super::owned_writer::owned_format_ids(root)?;
    slabs.retain(|id, row| row.owner_shard_id.is_none() && !reserved.contains(id));
    let (a, b) = verify_committed(root, &catalog)?;
    root_changed |= a;
    trash_changed |= b;
    sync_names_all(root, root_changed, trash_changed)?;
    let empty = !has_legacy && plans.is_empty() && slabs.is_empty()
        && catalog == Catalog::default() && !awaiting_export_census;
    let publish = !empty && (legacy || !plans.is_empty());
    if publish {
        index.publish(&slabs, &catalog, stats)?;
    }
    // A committed Index record supersedes either legacy format. Only retire
    // legacy files after the durable append or a successful restart from it.
    if index.ready() || empty {
        slab_index::retire_legacy(root)?;
        if has_legacy {
            crate::served_storage::remove(&old_path)?;
            sync_dir(root)?;
        }
    }
    // The slab catalog does not describe stored Index exports. Do not sweep unclassified
    // anchors on a raw managed open, before the separate export census can examine them.
    if !awaiting_export_census {
        cleanup_objects(root, &catalog, orphan_objects(root)?)?;
    }
    Ok((slabs, catalog, publish))
}

pub(super) struct Batch {
    pub plans: BTreeMap<u64, Intent>,
    owners: BTreeMap<u64, slab_operations::Completion>,
}

impl Batch {
    /// The owning shard of each slab this batch names, for the directory syncs it owes.
    pub(super) fn plan_owners(&self) -> Vec<Option<u64>> {
        self.plans.values().map(Intent::owner).collect()
    }
}

fn invalidate_memos(inner: &mut BlockStoreInner, changes: usize) {
    inner.quarantine_epoch = inner
        .quarantine_epoch
        .checked_add(u64::try_from(changes).expect("namespace change count overflow"))
        .expect("quarantine epoch exhausted");
    inner.delayed_destroy_earliest_unix_ms = None;
    inner.quarantine_known_empty = false;
}

impl BlockStore {
    pub(super) fn retry_namespace_debt(&self) -> Result<(), BlockStoreError> {
        let ids = {
            let inner = self.catalog();
            inner
                .namespace
                .pending
                .keys()
                .copied()
                .chain(inner.namespace_garbage.iter().map(|(id, _)| *id))
                .collect::<BTreeSet<_>>()
        };
        let tickets = ids
            .into_iter()
            .filter_map(|id| self.try_slab_operation(id))
            .collect::<Vec<_>>();
        self.recover_namespace(&tickets)
    }

    // Caller holds the legacy cursor gate; no catalog guard may be held here.
    pub(super) fn create_legacy_root(&self, id: u64) -> Result<(), BlockStoreError> {
        let mut ticket = self.slab_operation(id)?;
        self.recover_namespace(std::slice::from_ref(&ticket))?;
        let binding = self
            .catalog()
            .namespace
            .current
            .get(&id)
            .cloned()
            .unwrap_or_default();
        if let Binding::Root { token } = &binding {
            require_alias(
                &self.read_view.root,
                id,
                token,
                &slab_path_of(&self.read_view.root, None, id),
            )?;
            ticket.bind_durable(self, &binding)?;
            return ticket.confirm_namespace(self);
        }
        if binding != Binding::Absent {
            return Err(invalid(
                "legacy cursor cannot adopt a retired or lazy incarnation",
            ));
        }
        let plan = self.namespace_plan(id, Action::Install)?;
        let batch = self.prepare_namespace(vec![plan], std::slice::from_mut(&mut ticket))?;
        drop(batch.write_candidate(self, &ticket, &[])?);
        batch.execute(self, &ticket)?;
        sync_names(&self.read_view.root, true, false)?;
        let mut inner = self.catalog();
        let previous = inner.block_slab_id;
        if previous != id {
            if let Some(mut row) = inner.slabs.get_mut(&previous) {
                if row.owner_shard_id.is_none() && row.state == BlockStoreSlabState::Active {
                    row.state = BlockStoreSlabState::Sealed;
                    row.updated_unix_ms = Some(now_unix_ms());
                }
            }
        }
        set_slab_state(&mut inner.slabs, id, BlockStoreSlabState::Active);
        batch.commit(&mut inner, std::slice::from_ref(&ticket))?;
        drop(inner);
        batch.cleanup(self, std::slice::from_ref(&ticket))
    }

    pub(super) fn recover_namespace(
        &self,
        tickets: &[slab_operations::Ticket],
    ) -> Result<(), BlockStoreError> {
        let owners = tickets
            .iter()
            .map(|ticket| (ticket.completion().slab(), ticket))
            .collect::<BTreeMap<_, _>>();
        let plans = {
            let inner = self.catalog();
            owners
                .keys()
                .filter_map(|id| inner.namespace.pending.get(id).cloned())
                .collect::<Vec<_>>()
        };
        let debt = {
            let inner = self.catalog();
            owners
                .keys()
                .flat_map(|id| {
                    inner
                        .namespace_garbage
                        .range((*id, String::new())..)
                        .take_while(move |(other, _)| other == id)
                        .cloned()
                })
                .collect::<BTreeSet<_>>()
        };
        if plans.is_empty() {
            if debt.is_empty() {
                return Ok(());
            }
            let catalog = self.catalog().namespace.clone();
            return cleanup_with_debt(self, &catalog, debt);
        }
        let root = &self.read_view.root;
        let mut tally = BlockStoreReadTally::start();
        invalidate_memos(&mut self.catalog(), plans.len());
        let mut root_changed = false;
        let mut trash_changed = false;
        for plan in &plans {
            if !owners
                .get(&plan.id)
                .is_some_and(|ticket| ticket.authorizes(self, plan.id))
            {
                return Err(invalid("pending recovery lost its physical owner"));
            }
            let (a, b) = rollback(root, plan, &mut tally)?;
            root_changed |= a;
            trash_changed |= b;
        }
        sync_names_all(root, root_changed, trash_changed)?;
        let mut retired = Vec::new();
        let mut inner = self.catalog();
        invalidate_memos(&mut inner, plans.len());
        for plan in &plans {
            if inner.namespace.pending.get(&plan.id) != Some(plan) {
                return Err(invalid("pending recovery completion is stale"));
            }
            inner.slabs.restore_descriptor(plan.id, plan.before_descriptor.as_ref(), &mut retired);
            inner.namespace.pending.remove(&plan.id);
        }
        if let Err(error) = inner.persist_slab_manifest_counted() {
            for plan in &plans {
                inner.namespace.pending.insert(plan.id, plan.clone());
            }
            return Err(error);
        }
        for plan in &plans {
            let ticket = owners[&plan.id];
            ticket.bind_durable(self, &plan.before)?;
            ticket.confirm_namespace(self)?;
        }
        let catalog = inner.namespace.clone();
        drop(inner);
        let mut candidates = debt;
        candidates.extend(
            plans
                .iter()
                .filter_map(|plan| plan.after.object().map(|token| (plan.id, token.to_owned()))),
        );
        cleanup_with_debt(self, &catalog, candidates)
    }

    pub(super) fn namespace_plan(
        &self,
        id: u64,
        action: Action,
    ) -> Result<Intent, BlockStoreError> {
        let inner = self.catalog();
        let before = inner
            .namespace
            .current
            .get(&id)
            .cloned()
            .unwrap_or_default();
        let nonce = token();
        let after = match &action {
            Action::Install => Binding::Root {
                token: match &before {
                    Binding::Lazy { token } => token.clone(),
                    _ => token(),
                },
            },
            Action::BindLazy => Binding::Lazy {
                token: match &before {
                    Binding::Lazy { token } => token.clone(),
                    _ => token(),
                },
            },
            Action::DestroyRoot => {
                if !matches!(before, Binding::Root { .. }) {
                    return Err(invalid("destruction has no committed root incarnation"));
                }
                Binding::Absent
            }
            Action::Quarantine => {
                let Binding::Root { token } = &before else {
                    return Err(invalid("collection has no committed root incarnation"));
                };
                Binding::Quarantine {
                    token: token.clone(),
                    name: format!("block_segment_{id:020}.seg.deleted.{token}.{nonce}"),
                    arrived_ms: now_unix_ms(),
                }
            }
            Action::Restore => {
                let Binding::Quarantine { token, .. } = &before else {
                    return Err(invalid("restore has no committed quarantine incarnation"));
                };
                Binding::Root {
                    token: token.clone(),
                }
            }
            Action::Purge { entry } => match &before {
                Binding::Quarantine { name, .. } if name == &entry.name => Binding::Absent,
                _ => before.clone(),
            },
        };
        Ok(Intent {
            id,
            nonce,
            before,
            after,
            before_descriptor: inner.slabs.get(&id).map(|descriptor| descriptor.clone()),
            action,
            created_reservation_owner: None,
        })
    }

    pub(super) fn prepare_namespace(
        &self,
        plans: Vec<Intent>,
        tickets: &mut [slab_operations::Ticket],
    ) -> Result<Batch, BlockStoreError> {
        if plans.is_empty() {
            return Ok(Batch {
                plans: BTreeMap::new(),
                owners: BTreeMap::new(),
            });
        }
        let owners = tickets
            .iter()
            .enumerate()
            .map(|(index, ticket)| (ticket.completion().slab(), index))
            .collect::<BTreeMap<_, _>>();
        let mut seen = BTreeSet::new();
        for plan in &plans {
            if !seen.insert(plan.id) {
                return Err(invalid("duplicate slab in namespace batch"));
            }
            let ticket = owners
                .get(&plan.id)
                .and_then(|index| tickets.get_mut(*index))
                .ok_or_else(|| invalid("namespace plan lacks its physical owner"))?;
            if !ticket.authorizes(self, plan.id) {
                return Err(invalid("namespace owner is stale"));
            }
            ticket.advance(self);
        }
        let mut inner = self.catalog();
        for plan in &plans {
            if inner.namespace.pending.contains_key(&plan.id) {
                return Err(invalid("namespace recovery is required before retry"));
            }
            if inner
                .namespace
                .current
                .get(&plan.id)
                .cloned()
                .unwrap_or_default()
                != plan.before
            {
                return Err(invalid("namespace plan predecessor changed"));
            }
        }
        for plan in &plans {
            inner.namespace.highwater = Some(
                inner
                    .namespace
                    .highwater
                    .map_or(plan.id, |high| high.max(plan.id)),
            );
            inner.namespace.pending.insert(plan.id, plan.clone());
        }
        inner.namespace.validate().map_err(invalid)?;
        inner.persist_slab_manifest_counted()?;
        Ok(Batch {
            owners: tickets
                .iter()
                .filter(|ticket| seen.contains(&ticket.completion().slab()))
                .map(|ticket| (ticket.completion().slab(), ticket.completion()))
                .collect(),
            plans: plans.into_iter().map(|plan| (plan.id, plan)).collect(),
        })
    }
}

impl Batch {
    fn checked_plan(
        &self,
        store: &BlockStore,
        ticket: &slab_operations::Ticket,
    ) -> Result<&Intent, BlockStoreError> {
        let id = ticket.completion().slab();
        if !ticket.authorizes(store, id)
            || !self
                .owners
                .get(&id)
                .is_some_and(|owner| owner.current(store))
        {
            return Err(invalid("namespace batch lost its captured physical owner"));
        }
        self.plans
            .get(&id)
            .ok_or_else(|| invalid("namespace owner has no batch intent"))
    }

    pub(super) fn cleanup(
        &self,
        store: &BlockStore,
        tickets: &[slab_operations::Ticket],
    ) -> Result<(), BlockStoreError> {
        let catalog = store.catalog().namespace.clone();
        let owners = tickets
            .iter()
            .map(|ticket| (ticket.completion().slab(), ticket))
            .collect::<BTreeMap<_, _>>();
        let mut candidates = BTreeSet::new();
        for plan in self.plans.values() {
            self.checked_plan(
                store,
                owners
                    .get(&plan.id)
                    .ok_or_else(|| invalid("object cleanup lost its physical owner"))?,
            )?;
            for binding in [&plan.before, &plan.after] {
                if let Some(token) = binding.object() {
                    candidates.insert((plan.id, token.to_owned()));
                }
            }
            if let Action::Purge { entry } = &plan.action {
                candidates.insert((plan.id, entry.token.clone()));
            }
        }
        cleanup_with_debt(store, &catalog, candidates)
    }

    pub(super) fn write_candidate(
        &self,
        store: &BlockStore,
        ticket: &slab_operations::Ticket,
        bytes: &[u8],
    ) -> Result<StorageFile, BlockStoreError> {
        let plan = self.checked_plan(store, ticket)?;
        let id = plan.id;
        let root = &store.read_view.root;
        let Binding::Root { token } = &plan.after else {
            return Err(invalid("candidate target is not a root"));
        };
        // A store opened before its root existed has no anchor directory yet; the first
        // incarnation it binds creates it, as an open of an empty root would have.
        crate::served_storage::create_dir_all(objects(root))?;
        let mut file = crate::served_storage::create_new_read_write(object(root, id, token))?;
        file.write_all(bytes)?;
        #[cfg(test)]
        {
            COUNTS.with(|counts| {
                let mut value = counts.get();
                value.data_syncs += 1;
                counts.set(value);
            });
            slab_operations::error("identity_data_sync")?;
        }
        file.sync_all()?;
        sync_dir(&objects(root))?;
        Ok(file)
    }

    pub(super) fn execute(
        &self,
        store: &BlockStore,
        ticket: &slab_operations::Ticket,
    ) -> Result<(), BlockStoreError> {
        let plan = self.checked_plan(store, ticket)?;
        let id = plan.id;
        let root = &store.read_view.root;
        let path = || slab_path_of(root, plan.owner(), id);
        #[cfg(test)]
        slab_operations::error("identity_before_rename")?;
        #[cfg(test)]
        slab_operations::phase("identity_before_transition", id);
        match &plan.action {
            Action::BindLazy => {}
            Action::DestroyRoot => {
                let Binding::Root { token } = &plan.before else {
                    return Err(invalid("invalid destruction source"));
                };
                #[cfg(test)]
                slab_operations::error("unlink")?;
                remove_alias(root, id, token, &path())?;
            }
            Action::Install => {
                let Binding::Root { token } = &plan.after else {
                    return Err(invalid("invalid install target"));
                };
                let path = path();
                if crate::served_storage::try_exists(&path)? {
                    let Binding::Root { token: old } = &plan.before else {
                        return Err(invalid("unbound root blocks installation"));
                    };
                    require_alias(root, id, old, &path)?;
                }
                let temp = temporary(root, plan);
                ensure_slab_dir(root, &path)?;
                hard_link(&object(root, id, token), &temp)?;
                crate::served_storage::rename(temp, path)?;
            }
            Action::Quarantine => {
                let Binding::Root { token } = &plan.before else {
                    return Err(invalid("invalid collection source"));
                };
                let Binding::Quarantine { name, .. } = &plan.after else {
                    return Err(invalid("invalid collection target"));
                };
                let destination = delayed_destroy_dir(root).join(name);
                if crate::served_storage::try_exists(&destination)? {
                    return Err(invalid("quarantine locator already exists"));
                }
                let source = path();
                require_alias(root, id, token, &source)?;
                crate::served_storage::rename(source, destination)?;
            }
            Action::Restore => {
                let Binding::Quarantine { token, name, .. } = &plan.before else {
                    return Err(invalid("invalid restore source"));
                };
                let path = path();
                if crate::served_storage::try_exists(&path)? {
                    return Err(invalid("restore destination is occupied"));
                }
                let source = delayed_destroy_dir(root).join(name);
                require_alias(root, id, token, &source)?;
                ensure_slab_dir(root, &path)?;
                crate::served_storage::rename(source, path)?;
            }
            Action::Purge { entry } => {
                #[cfg(test)]
                {
                    slab_operations::phase("before_unlink", id);
                    slab_operations::phase("after_irreversible", id);
                    slab_operations::error("unlink")?;
                }
                remove_alias(
                    root,
                    id,
                    &entry.token,
                    &delayed_destroy_dir(root).join(&entry.name),
                )?;
            }
        }
        #[cfg(test)]
        slab_operations::error("identity_after_rename")?;
        #[cfg(test)]
        slab_operations::phase("identity_after_transition", id);
        Ok(())
    }

    fn advance_pin_roots(&self, inner: &mut BlockStoreInner, rollback: bool) {
        let cache = inner.pin_snapshot.as_mut();
        let current = cache.filter(|cache| Arc::ptr_eq(&cache.revision, &inner.pin_revision));
        // Fence outstanding builders even when the existing tree is private.
        Arc::make_mut(&mut inner.pin_revision);
        let Some(cache) = current else { return };
        // Bound work under the catalog lock. Readers holding the root
        // tree itself still require a new snapshot on the next miss.
        const MAX_EDITS: usize = 64;
        if self.plans.len() > MAX_EDITS {
            return;
        }
        let Some(roots) = Arc::get_mut(&mut cache.roots) else { return };
        // Extended sets have their own copy of the old roots. They cannot
        // answer even a pure addition until the live IDs are checked again.
        if cache.extra.is_some() {
            cache.aliases.retain(|(_, extended)| extended.is_none());
        }
        for plan in self.plans.values() {
            let before = matches!(&plan.before, Binding::Root { .. });
            let after = matches!(&plan.after, Binding::Root { .. });
            if before == after {
                continue;
            }
            let present = if rollback { before } else { after };
            if present {
                roots.insert(plan.id);
            } else {
                roots.remove(&plan.id);
                // A removed root might still occur in any shard's live set.
                cache.aliases.clear();
            }
        }
        cache.revision = Arc::clone(&inner.pin_revision);
    }

    pub(super) fn commit(
        &self,
        inner: &mut catalog_publication::CatalogGuard<'_>,
        tickets: &[slab_operations::Ticket],
    ) -> Result<(), BlockStoreError> {
        if self.plans.is_empty() {
            return Ok(());
        }
        let store = inner.store();
        let owners = tickets
            .iter()
            .map(|ticket| (ticket.completion().slab(), ticket))
            .collect::<BTreeMap<_, _>>();
        for plan in self.plans.values() {
            let ticket = owners
                .get(&plan.id)
                .ok_or_else(|| invalid("namespace completion lacks its owner"))?;
            if self.checked_plan(store, ticket)? != plan
                || inner.namespace.pending.get(&plan.id) != Some(plan)
            {
                return Err(invalid("namespace completion is stale"));
            }
        }
        // An empty scan can start after admission but before a rename. Completion
        // must invalidate it too, not only the admission-side generation bump.
        // Compaction pins contain IDs only. Replacing a root in place
        // changes its read token but leaves that ID pinned. The namespace
        // and its read memos still publish every incarnation change.
        let roots_changed = self.plans.values().any(|plan| {
            matches!(&plan.before, Binding::Root { .. })
                != matches!(&plan.after, Binding::Root { .. })
        });
        if roots_changed {
            self.advance_pin_roots(inner, false);
        }
        invalidate_memos(inner, self.plans.len());
        for plan in self.plans.values() {
            let mut after = plan.after.clone();
            if let Binding::Quarantine { arrived_ms, .. } = &mut after {
                if matches!(plan.action, Action::Quarantine) {
                    *arrived_ms = (*arrived_ms).max(now_unix_ms());
                }
            }
            match (&plan.action, &after) {
                (
                    Action::Quarantine,
                    Binding::Quarantine {
                        token,
                        name,
                        arrived_ms,
                    },
                ) => {
                    inner.namespace.history.insert(
                        name.clone(),
                        History {
                            id: plan.id,
                            token: token.clone(),
                            name: name.clone(),
                            arrived_ms: *arrived_ms,
                        },
                    );
                    if let Some(mut descriptor) = inner.slabs.get_mut(&plan.id) {
                        descriptor.updated_unix_ms = Some(*arrived_ms);
                    }
                }
                (Action::Restore, _) => {
                    if let Binding::Quarantine { name, .. } = &plan.before {
                        inner.namespace.history.remove(name);
                    }
                }
                (Action::Purge { entry }, _) => {
                    inner.namespace.history.remove(&entry.name);
                }
                _ => {}
            }
            if after == Binding::Absent {
                inner.namespace.current.remove(&plan.id);
            } else {
                inner.namespace.current.insert(plan.id, after);
            }
            inner.namespace.pending.remove(&plan.id);
        }
        inner.namespace.validate().map_err(invalid)?;
        if let Err(error) = inner.persist_slab_manifest_counted() {
            // Publication can release the catalog guard before rollback.
            if roots_changed {
                self.advance_pin_roots(inner, true);
            }
            let mut retired = Vec::new();
            for plan in self.plans.values() {
                if plan.before == Binding::Absent {
                    inner.namespace.current.remove(&plan.id);
                } else {
                    inner.namespace.current.insert(plan.id, plan.before.clone());
                }
                inner.namespace.pending.insert(plan.id, plan.clone());
                match (&plan.action, &plan.before, &plan.after) {
                    (Action::Quarantine, _, Binding::Quarantine { name, .. }) => {
                        inner.namespace.history.remove(name);
                    }
                    (
                        Action::Restore,
                        Binding::Quarantine {
                            token,
                            name,
                            arrived_ms,
                        },
                        _,
                    ) => {
                        inner.namespace.history.insert(
                            name.clone(),
                            History {
                                id: plan.id,
                                token: token.clone(),
                                name: name.clone(),
                                arrived_ms: *arrived_ms,
                            },
                        );
                    }
                    (Action::Purge { entry }, _, _) => {
                        inner
                            .namespace
                            .history
                            .insert(entry.name.clone(), entry.clone());
                    }
                    _ => {}
                }
                inner.slabs.restore_descriptor(plan.id, plan.before_descriptor.as_ref(), &mut retired);
            }
            inner.unlocked(|| {
                drop(retired);
                Ok(())
            })?;
            return Err(error);
        }
        for plan in self.plans.values() {
            let ticket = owners
                .get(&plan.id)
                .ok_or_else(|| invalid("namespace owner disappeared"))?;
            let binding = inner
                .namespace
                .current
                .get(&plan.id)
                .cloned()
                .unwrap_or_default();
            ticket.bind_durable(store, &binding)?;
            ticket.confirm_namespace(store)?;
        }
        Ok(())
    }
}
