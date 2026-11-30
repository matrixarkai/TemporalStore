// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! File-tree copies for tests that reopen a data directory as a crash or a restore would leave it.

use std::collections::BTreeMap;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

/// Copy `from` to `to`, HARD LINKS INCLUDED, and return the bytes copied. A missing `from` copies
/// nothing.
///
/// A slab is filed under two names that must be ONE file: its alias (`block_segment_<id>.seg`) and
/// its committed identity under `.block_segment_identity/`. The block store refuses a slab whose
/// two names are separate files ("physical alias does not match its committed incarnation"). A copy
/// that takes each name with `std::fs::copy` therefore makes every such slab unreadable after the
/// reopen, for a reason no crash and no faithful restore produces: a second name of a file already
/// copied is linked to that copy instead.
pub(crate) fn copy_tree_preserving_links(from: &Path, to: &Path) -> u64 {
    let mut copied = BTreeMap::new();
    copy_into(from, to, &mut copied)
}

fn copy_into(from: &Path, to: &Path, copied: &mut BTreeMap<(u64, u64), PathBuf>) -> u64 {
    if !from.exists() {
        return 0;
    }
    std::fs::create_dir_all(to).expect("create the copy target");
    let mut bytes = 0;
    for entry in std::fs::read_dir(from).expect("read the source directory").flatten() {
        let target = to.join(entry.file_name());
        let Ok(metadata) = std::fs::metadata(entry.path()) else { continue };
        if metadata.is_dir() {
            bytes += copy_into(&entry.path(), &target, copied);
            continue;
        }
        let file = (metadata.dev(), metadata.ino());
        match copied.get(&file) {
            Some(first) if metadata.nlink() > 1 => {
                std::fs::hard_link(first, &target).expect("link a second name of a copied file")
            }
            _ => {
                bytes += std::fs::copy(entry.path(), &target).expect("copy a file");
                copied.insert(file, target);
            }
        }
    }
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_second_name_of_one_file_stays_one_file_in_the_copy() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::create_dir_all(source.join("identity")).unwrap();
        std::fs::write(source.join("alias.seg"), b"slab bytes").unwrap();
        std::fs::hard_link(source.join("alias.seg"), source.join("identity").join("1.token.seg")).unwrap();
        std::fs::write(source.join("plain"), b"other").unwrap();
        let copy = dir.path().join("copy");
        let bytes = copy_tree_preserving_links(&source, &copy);
        let alias = std::fs::metadata(copy.join("alias.seg")).unwrap();
        let identity = std::fs::metadata(copy.join("identity").join("1.token.seg")).unwrap();
        assert_eq!((alias.dev(), alias.ino()), (identity.dev(), identity.ino()),
            "the two names of one file became two files");
        assert_eq!(std::fs::read(copy.join("plain")).unwrap(), b"other");
        assert_eq!(bytes, 10 + 5, "a linked name is not copied a second time");
        assert_eq!(copy_tree_preserving_links(&dir.path().join("absent"), &dir.path().join("x")), 0);
    }
}
