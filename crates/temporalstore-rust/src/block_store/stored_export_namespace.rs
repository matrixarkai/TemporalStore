// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Local storage binding for the stored-export cold census.

use std::io;
use std::path::Path;

const NAME: &str = ".stored-export-index-owner";

/// Discover that raw collection needs an Index namespace before it can admit.
/// Unknown metadata is not evidence of a standalone slab store.
pub(super) fn needs_census(block_root: &Path) -> bool {
    match crate::served_storage::symlink_metadata(block_root.join(NAME)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        _ => true,
    }
}

// Check the actual local directory before a served root can redirect the lookup.
pub(crate) fn local_binding_may_exist(root: &Path) -> bool {
    !matches!(std::fs::symlink_metadata(root.join(NAME)),
        Err(error) if error.kind() == io::ErrorKind::NotFound)
}

#[cfg(target_os = "linux")]
mod local {
    use super::*;
    use rustix::fs::{self, AtFlags, FlockOperation, Mode, OFlags, RenameFlags};
    use std::collections::{BTreeMap, BTreeSet};
    use std::fs::File;
    use std::io::{Read, Write};
    use std::os::unix::fs::MetadataExt;
    use std::sync::{Arc, Mutex};

    const BODY: &[u8] = b"temporalstore-stored-exports-v1\n";

    #[cfg(test)]
    thread_local! {
        static REMOVE_BARRIER_FAULT: std::cell::RefCell<Option<(u64, String)>> = const { std::cell::RefCell::new(None) };
    }

    #[cfg(test)]
    pub(crate) fn with_remove_barrier_fault<R>(shard: u64, id: &str, f: impl FnOnce() -> R) -> (R, bool) {
        struct Clear;
        impl Drop for Clear {
            fn drop(&mut self) { REMOVE_BARRIER_FAULT.with(|cell| { cell.take(); }); }
        }
        REMOVE_BARRIER_FAULT.with(|cell| {
            assert!(cell.borrow().is_none(), "cannot nest a stored export barrier fault");
            cell.replace(Some((shard, id.to_owned())));
        });
        let _clear = Clear;
        let result = f();
        (result, REMOVE_BARRIER_FAULT.with(|cell| cell.borrow().is_none()))
    }

    fn directory_flags() -> OFlags {
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC
    }

    fn same_directory(left: &File, right: &File) -> io::Result<bool> {
        let left = left.metadata()?;
        let right = right.metadata()?;
        Ok((left.dev(), left.ino()) == (right.dev(), right.ino()))
    }

    /// Holds the actual directory objects, not a path that can be redirected later.
    #[derive(Debug)]
    pub(crate) struct LocalStoredExportNamespace {
        blocks: File,
        index: File,
        owner_lock: Option<File>,
        removed: Mutex<BTreeMap<u64, Arc<RemovedExport>>>,
        uncertified_publications: Mutex<BTreeSet<u64>>,
    }

    #[derive(Debug)]
    struct RemovedExport {
        directory: File,
        id: String,
        manifest_checksum: String,
    }

    fn open_marker(dir: &File, flags: OFlags) -> io::Result<File> {
        let file = File::from(fs::openat(dir, NAME,
            flags | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
            Mode::RUSR | Mode::WUSR)?);
        if !file.metadata()?.is_file() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "export marker is not a regular file"));
        }
        Ok(file)
    }

    impl LocalStoredExportNamespace {
        fn open_dirs(blocks: &Path, index: &Path) -> io::Result<Self> {
            if crate::served_storage::is_served(blocks) || crate::served_storage::is_served(index)
                || crate::served_storage::is_served(index.join("indexlogs"))
                || crate::served_storage::is_served(index.join("wals")) {
                return Err(io::Error::new(io::ErrorKind::Unsupported, "local export markers cannot bind served roots"));
            }
            let open = |dir: &Path| -> io::Result<File> {
                Ok(File::from(fs::open(dir, directory_flags(), Mode::empty())?))
            };
            let blocks = open(blocks)?;
            let index = open(index)?;
            let a = blocks.metadata()?;
            let b = index.metadata()?;
            if a.dev() != b.dev() || a.ino() == b.ino() {
                return Err(io::Error::new(io::ErrorKind::Unsupported,
                    "export marker needs distinct directories on one filesystem"));
            }
            Ok(Self { blocks, index, owner_lock: None, removed: Mutex::new(BTreeMap::new()),
                uncertified_publications: Mutex::new(BTreeSet::new()) })
        }

        /// Issue a fresh pair for an exclusively provisioned store. Never adopt an
        /// Index-side marker left by an ambiguous or partial previous issuance.
        pub(crate) fn issue(blocks: &Path, index: &Path) -> io::Result<Self> {
            let mut scope = Self::open_dirs(blocks, index)?;
            match open_marker(&scope.blocks, OFlags::RDONLY) {
                Err(err) if err.kind() == io::ErrorKind::NotFound => {},
                Err(err) => return Err(err),
                Ok(_) => return Err(io::Error::new(io::ErrorKind::AlreadyExists, "block store is already bound")),
            }
            let mut file = open_marker(&scope.index, OFlags::RDWR | OFlags::CREATE | OFlags::EXCL)?;
            fs::flock(&file, FlockOperation::NonBlockingLockExclusive)?;
            file.write_all(BODY)?;
            file.sync_all()?;
            scope.index.sync_all()?;
            // This links the already durable Index marker into the captured block root.
            fs::linkat(&scope.index, NAME, &scope.blocks, NAME, AtFlags::empty())?;
            scope.blocks.sync_all()?;
            scope.owner_lock = Some(file);
            scope.verify_pair()?;
            Ok(scope)
        }

        pub(crate) fn reopen(blocks: &Path, index: &Path) -> io::Result<Self> {
            let mut scope = Self::open_dirs(blocks, index)?;
            let marker = open_marker(&scope.blocks, OFlags::RDWR)?;
            fs::flock(&marker, FlockOperation::NonBlockingLockExclusive)?;
            scope.owner_lock = Some(marker);
            scope.verify_pair()?;
            Ok(scope)
        }

        pub(crate) fn require_current(&self, blocks: &Path, index: &Path) -> io::Result<()> {
            let current = Self::open_dirs(blocks, index)?;
            if !same_directory(&self.blocks, &current.blocks)?
                || !same_directory(&self.index, &current.index)? {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "stored export namespace changed"));
            }
            self.verify_pair()
        }

        /// Read and settle the cold census through the held Index directory.
        /// The caller checks owner and checksum and must discard all staged roots on error.
        pub(crate) fn visit_manifests(
            &self, mut visit: impl FnMut(u64, &str, &[u8]) -> io::Result<()>,
        ) -> io::Result<()> {
            if !self.uncertified_publications.lock().expect("export publication lock poisoned").is_empty() {
                return Err(uncertified_publication());
            }
            self.visit_manifest_files(None, &mut visit, Some(&mut File::sync_all))
        }

        /// A marker needs the existing install/prune protocol. This scoped managed
        /// path refuses any marker instead of making a partial authority decision.
        pub(crate) fn visit_prunable_manifests(
            &self, shard: u64, mut visit: impl FnMut(u64, &str, &[u8]) -> io::Result<()>,
        ) -> io::Result<()> {
            self.require_certified_publication(shard)?;
            self.visit_manifest_files(Some(shard), &mut visit, None)
        }

        fn require_certified_publication(&self, shard: u64) -> io::Result<()> {
            if self.uncertified_publications.lock().expect("export publication lock poisoned").contains(&shard) {
                return Err(uncertified_publication());
            }
            Ok(())
        }

        fn visit_manifest_files(
            &self, selected_shard: Option<u64>,
            visit: &mut impl FnMut(u64, &str, &[u8]) -> io::Result<()>,
            mut certify: Option<&mut dyn FnMut(&File) -> io::Result<()>>,
        ) -> io::Result<()> {
            self.verify_pair()?;
            // A previous process can exit after unlink and before the directory sync. The
            // absence visible to this process is not a durable reason to omit that root yet.
            let root = match fs::openat(&self.index, "slot-dumps", directory_flags(), Mode::empty()) {
                Ok(root) => File::from(root),
                Err(error) if error == rustix::io::Errno::NOENT => {
                    return certify.map_or(Ok(()), |barrier| barrier(&self.index));
                }
                Err(error) => return Err(error.into()),
            };
            for entry in fs::Dir::read_from(&root)? {
                let entry = entry?;
                let name = entry.file_name();
                let Some(digits) = name.to_str().ok().and_then(|s| s.strip_prefix("shard-")) else { continue; };
                let shard: u64 = digits.parse().map_err(|_| invalid_census("invalid shard name"))?;
                if digits != shard.to_string() { return Err(invalid_census("noncanonical shard name")); }
                if selected_shard.is_some_and(|selected| selected != shard) { continue; }
                let dir = File::from(fs::openat(&root, name, directory_flags(), Mode::empty())?);
                for entry in fs::Dir::read_from(&dir)? {
                    let entry = entry?;
                    let name = entry.file_name();
                    if name.to_bytes().ends_with(b".marker") {
                        return Err(io::Error::new(io::ErrorKind::WouldBlock,
                            "install marker requires managed export admission or prune to wait"));
                    }
                    if !name.to_bytes().ends_with(b".manifest") { continue; }
                    let id = name.to_str().ok().and_then(|s| s.strip_suffix(".manifest"))
                        .filter(|id| !id.is_empty()).ok_or_else(|| invalid_census("invalid manifest name"))?;
                    manifest_name(id)?;
                    let file = File::from(fs::openat(&dir, name,
                        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                        Mode::empty())?);
                    let metadata = file.metadata()?;
                    if !metadata.is_file() { return Err(invalid_census("manifest is not a regular file")); }
                    let mut bytes = Vec::new();
                    (&file).take(metadata.len().saturating_add(1)).read_to_end(&mut bytes)?;
                    if bytes.len() as u64 != metadata.len() {
                        return Err(invalid_census("manifest extent changed during discovery"));
                    }
                    visit(shard, id, &bytes)?;
                    if let Some(barrier) = certify.as_mut() { barrier(&file)?; }
                }
                if let Some(barrier) = certify.as_mut() { barrier(&dir)?; }
            }
            if let Some(barrier) = certify.as_mut() {
                barrier(&root)?;
                barrier(&self.index)?;
            }
            Ok(())
        }

        /// Publish a new, immutable manifest under the captured directory.
        /// A caller may credit coverage only after the directory barrier returns.
        pub(crate) fn publish_new_manifest(&self, shard: u64, id: &str, bytes: &[u8]) -> io::Result<()> {
            self.verify_pair()?;
            self.require_certified_publication(shard)?;
            if self.removed.lock().expect("export removal lock poisoned")
                .get(&shard).is_some_and(|pending| pending.id == id) {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "export name awaits removal durability"));
            }
            let path = manifest_name(id)?;
            let root = durable_subdir(&self.index, "slot-dumps")?;
            let name = format!("shard-{shard}");
            let dir = durable_subdir(&root, &name)?;
            let staging = format!(".{id}.export-pending");
            let mut file = File::from(fs::openat(&dir, staging.as_str(),
                OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::CREATE | OFlags::EXCL,
                Mode::RUSR | Mode::WUSR)?);
            file.write_all(bytes)?;
            file.sync_all()?;
            // A returned error can leave a visible successor that is not durable. A live prune
            // must not use that coverage. A fresh owner can settle it through the cold census.
            self.uncertified_publications.lock().expect("export publication lock poisoned").insert(shard);
            let result = match fs::renameat_with(&dir, staging.as_str(), &dir, path.as_str(), RenameFlags::NOREPLACE) {
                Ok(()) => dir.sync_all(),
                Err(error) if error == rustix::io::Errno::EXIST => {
                    // No replacement occurred; previously certified roots remain authoritative.
                    self.uncertified_publications.lock().expect("export publication lock poisoned").remove(&shard);
                    return Err(error.into());
                }
                Err(error) => Err(error.into()),
            };
            if result.is_ok() {
                self.uncertified_publications.lock().expect("export publication lock poisoned").remove(&shard);
            }
            result
        }

        /// Unlink the exact captured export. The caller holds the shard's pass slot through
        /// this operation, settlement, and any same-shard publication.
        pub(crate) fn unlink_confirmed_manifest(
            &self, shard: u64, id: &str, manifest_checksum: &str, expected: &[u8],
        ) -> io::Result<()> {
            self.verify_pair()?;
            self.require_certified_publication(shard)?;
            if self.removed.lock().expect("export removal lock poisoned").contains_key(&shard) {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "shard export removal awaits durability"));
            }
            let name = manifest_name(id)?;
            let root = fs::openat(&self.index, "slot-dumps", directory_flags(), Mode::empty())?;
            let dir = File::from(fs::openat(&root, format!("shard-{shard}").as_str(), directory_flags(), Mode::empty())?);
            let file = File::from(fs::openat(&dir, name.as_str(),
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty())?);
            let opened = file.metadata()?;
            if !opened.is_file() || opened.len() != expected.len() as u64 {
                return Err(invalid_census("stored export extent changed before prune"));
            }
            let mut bytes = Vec::new();
            (&file).take(opened.len().saturating_add(1)).read_to_end(&mut bytes)?;
            let entry = fs::statat(&dir, name.as_str(), AtFlags::SYMLINK_NOFOLLOW)?;
            if bytes != expected || (entry.st_dev as u64, entry.st_ino as u64) != (opened.dev(), opened.ino()) {
                return Err(invalid_census("stored export identity changed before prune"));
            }
            let removed = Arc::new(RemovedExport {
                directory: dir, id: id.to_owned(), manifest_checksum: manifest_checksum.to_owned(),
            });
            fs::unlinkat(&removed.directory, name.as_str(), AtFlags::empty())?;
            self.removed.lock().expect("export removal lock poisoned").insert(shard, removed);
            Ok(())
        }

        /// Retry the retained directory, not the current pathname. Release only the exact root
        /// tied to a successful unlink, after the real barrier. Failure keeps the single debt.
        pub(crate) fn settle_removed_manifest(
            &self, shard: u64, release: impl FnOnce(&str, &str) -> io::Result<()>,
        ) -> io::Result<Option<String>> {
            let pending = self.removed.lock().expect("export removal lock poisoned").get(&shard).cloned();
            let Some(pending) = pending else { return Ok(None); };
            self.require_certified_publication(shard)?;
            self.verify_pair()?;
            let name = manifest_name(&pending.id)?;
            match fs::statat(&pending.directory, name.as_str(), AtFlags::SYMLINK_NOFOLLOW) {
                Err(error) if error == rustix::io::Errno::NOENT => {},
                Err(error) => return Err(error.into()),
                Ok(_) => return Err(invalid_census("removed export name was replaced before its barrier")),
            }
            #[cfg(test)]
            if REMOVE_BARRIER_FAULT.with(|cell| {
                let mut next = cell.borrow_mut();
                if next.as_ref().is_some_and(|(owner, id)| *owner == shard && id == &pending.id) {
                    next.take();
                    true
                } else {
                    false
                }
            }) {
                return Err(io::Error::other("injected stored export directory barrier failure"));
            }
            pending.directory.sync_all()?;
            release(&pending.id, &pending.manifest_checksum)?;
            self.removed.lock().expect("export removal lock poisoned").remove(&shard);
            Ok(Some(pending.id.clone()))
        }

        fn verify_pair(&self) -> io::Result<()> {
            let left = open_marker(&self.blocks, OFlags::RDONLY)?;
            let right = open_marker(&self.index, OFlags::RDONLY)?;
            let a = left.metadata()?;
            let b = right.metadata()?;
            let lock = self.owner_lock.as_ref().ok_or_else(|| invalid_census("export owner is not locked"))?.metadata()?;
            if (a.dev(), a.ino()) != (b.dev(), b.ino()) || a.len() != BODY.len() as u64 {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "export marker belongs to another Index namespace"));
            }
            if (a.dev(), a.ino()) != (lock.dev(), lock.ino()) {
                return Err(invalid_census("linked export marker changed after owner lock"));
            }
            let mut bytes = [0; BODY.len()];
            (&left).read_exact(&mut bytes)?;
            if bytes.as_slice() != BODY {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "unknown export marker version"));
            }
            Ok(())
        }
    }

    fn invalid_census(message: &'static str) -> io::Error {
        io::Error::new(io::ErrorKind::InvalidData, message)
    }

    fn uncertified_publication() -> io::Error {
        io::Error::new(io::ErrorKind::WouldBlock, "stored export publication requires a certified cold reopen")
    }

    fn manifest_name(id: &str) -> io::Result<String> {
        if id.is_empty() || !id.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_') {
            return Err(invalid_census("invalid stored export identifier"));
        }
        Ok(format!("{id}.manifest"))
    }

    fn durable_subdir(parent: &File, name: &str) -> io::Result<File> {
        match fs::mkdirat(parent, name, Mode::RUSR | Mode::WUSR | Mode::XUSR) {
            Ok(()) => {},
            Err(error) if error == rustix::io::Errno::EXIST => {},
            Err(error) => return Err(error.into()),
        }
        let opened = File::from(fs::openat(parent, name, directory_flags(), Mode::empty())?);
        parent.sync_all()?;
        Ok(opened)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn copied_index_marker_does_not_reopen_the_paired_block_store() {
            let temp = tempfile::tempdir().unwrap();
            let blocks = temp.path().join("blocks");
            let index = temp.path().join("index");
            let other = temp.path().join("other-index");
            for p in [&blocks, &index, &other] { std::fs::create_dir(p).unwrap(); }
            assert!(!needs_census(&blocks));
            LocalStoredExportNamespace::issue(&blocks, &index).unwrap();
            assert!(needs_census(&blocks));
            LocalStoredExportNamespace::reopen(&blocks, &index).unwrap();
            std::fs::copy(index.join(NAME), other.join(NAME)).unwrap();
            assert!(matches!(LocalStoredExportNamespace::reopen(&blocks, &other),
                Err(error) if error.kind() == io::ErrorKind::InvalidData));
            let reopened = crate::block_store::BlockStore::new(&blocks);
            assert!(reopened.gc_slabs_before(u64::MAX).unwrap_err().to_string()
                .contains("stored export census has not been admitted"));
        }

        #[test]
        fn census_does_not_read_a_replacement_directory_at_the_old_path() {
            let temp = tempfile::tempdir().unwrap();
            let blocks = temp.path().join("blocks");
            let index = temp.path().join("index");
            let old = temp.path().join("previous-index");
            std::fs::create_dir(&blocks).unwrap();
            std::fs::create_dir_all(index.join("slot-dumps/shard-1")).unwrap();
            std::fs::write(index.join("slot-dumps/shard-1/one.manifest"), b"old bytes").unwrap();
            let scope = LocalStoredExportNamespace::issue(&blocks, &index).unwrap();
            std::fs::rename(&index, &old).unwrap();
            std::fs::create_dir_all(index.join("slot-dumps/shard-1")).unwrap();
            std::fs::write(index.join("slot-dumps/shard-1/one.manifest"), b"replacement").unwrap();
            let mut reads = 0;
            scope.visit_manifests(|shard, name, bytes| {
                assert_eq!((shard, name, bytes), (1, "one", b"old bytes".as_slice()));
                reads += 1;
                Ok(())
            }).unwrap();
            assert_eq!(reads, 1);
            assert_eq!(scope.require_current(&blocks, &index).unwrap_err().kind(), io::ErrorKind::WouldBlock);
        }

        #[test]
        fn stored_manifest_publish_never_replaces_an_existing_identity() {
            let temp = tempfile::tempdir().unwrap();
            let blocks = temp.path().join("blocks");
            let index = temp.path().join("index");
            std::fs::create_dir(&blocks).unwrap();
            std::fs::create_dir(&index).unwrap();
            let scope = LocalStoredExportNamespace::issue(&blocks, &index).unwrap();
            scope.publish_new_manifest(1, "new-export", b"exact image").unwrap();
            assert_eq!(scope.publish_new_manifest(1, "new-export", b"other bytes").unwrap_err().kind(),
                io::ErrorKind::AlreadyExists);
            let bytes = std::fs::read(index.join("slot-dumps/shard-1/new-export.manifest")).unwrap();
            assert_eq!(bytes, b"exact image");
            let mut counted = 0;
            scope.visit_manifests(|shard, id, bytes| {
                assert_eq!((shard, id, bytes), (1, "new-export", b"exact image".as_slice()));
                counted += 1;
                Ok(())
            }).unwrap();
            assert_eq!(counted, 1);
        }

        #[test]
        fn prune_requires_the_current_bound_bytes_and_releases_the_name_once() {
            let temp = tempfile::tempdir().unwrap();
            let blocks = temp.path().join("blocks");
            let index = temp.path().join("index");
            std::fs::create_dir(&blocks).unwrap();
            std::fs::create_dir(&index).unwrap();
            let scope = LocalStoredExportNamespace::issue(&blocks, &index).unwrap();
            assert!(LocalStoredExportNamespace::reopen(&blocks, &index).is_err());
            scope.publish_new_manifest(1, "old-export", b"old bytes").unwrap();
            assert_eq!(scope.unlink_confirmed_manifest(1, "old-export", "digest", b"new bytes").unwrap_err().kind(),
                io::ErrorKind::InvalidData);
            scope.unlink_confirmed_manifest(1, "old-export", "digest", b"old bytes").unwrap();
            assert_eq!(scope.settle_removed_manifest(1, |id, sha| {
                assert_eq!((id, sha), ("old-export", "digest"));
                Ok(())
            }).unwrap().as_deref(), Some("old-export"));
            assert_eq!(scope.unlink_confirmed_manifest(1, "old-export", "digest", b"old bytes").unwrap_err().kind(),
                io::ErrorKind::NotFound);
            drop(scope);
            LocalStoredExportNamespace::reopen(&blocks, &index).unwrap();
        }

        #[test]
        fn cold_census_requires_the_directory_barrier_for_an_already_absent_manifest() {
            let temp = tempfile::tempdir().unwrap();
            let blocks = temp.path().join("blocks");
            let index = temp.path().join("index");
            std::fs::create_dir(&blocks).unwrap();
            std::fs::create_dir(&index).unwrap();
            let scope = LocalStoredExportNamespace::issue(&blocks, &index).unwrap();
            scope.publish_new_manifest(1, "previous", b"retired image").unwrap();
            let shard = index.join("slot-dumps/shard-1");
            let shard_inode = std::fs::metadata(&shard).unwrap().ino();
            std::fs::remove_file(shard.join("previous.manifest")).unwrap();
            drop(scope);

            let reopened = LocalStoredExportNamespace::reopen(&blocks, &index).unwrap();
            let mut failed_once = false;
            let error = reopened.visit_manifest_files(None, &mut |_, _, _| panic!("manifest remained"),
                Some(&mut |file| {
                    assert_eq!(file.metadata()?.ino(), shard_inode);
                    failed_once = true;
                    Err(io::Error::other("cold shard barrier refused"))
                })).unwrap_err();
            assert!(failed_once);
            assert_eq!(error.to_string(), "cold shard barrier refused");
            reopened.visit_manifests(|_, _, _| panic!("manifest remained on retry")).unwrap();
        }
    }
}

#[cfg(target_os = "linux")]
pub(crate) use local::LocalStoredExportNamespace;

#[cfg(all(test, target_os = "linux"))]
pub(crate) use local::with_remove_barrier_fault;
