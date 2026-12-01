// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The write-ahead log reaches storage only through `served_storage`.
//!
//! Every open, listing, measurement, rename and removal the log makes outside its tests goes
//! through that module, which is what lets a log root be served from MatrixObject.

const WAL_FILES: [(&str, &str); 11] = [
    ("wal.rs", include_str!("../wal.rs")),
    ("wal/packed_frames.rs", include_str!("packed_frames.rs")),
    ("wal/point_layouts.rs", include_str!("point_layouts.rs")),
    ("wal/point_readers.rs", include_str!("point_readers.rs")),
    ("wal/point_reads.rs", include_str!("point_reads.rs")),
    ("wal/registration_records.rs", include_str!("registration_records.rs")),
    ("wal/restore_reads.rs", include_str!("restore_reads.rs")),
    ("wal_indexed.rs", include_str!("../wal_indexed.rs")),
    ("wal_outcome_kind.rs", include_str!("../wal_outcome_kind.rs")),
    ("wal_proto.rs", include_str!("../wal_proto.rs")),
    ("wal_record.rs", include_str!("../wal_record.rs")),
];

const FORBIDDEN: [&str; 9] = [
    "std::fs", "fs::", "OpenOptions", "File::", ".exists()", ".try_exists()", "path.metadata()", ".read_dir()", ".canonicalize()",
];

/// The production lines of `source`, numbered from 1: every line outside an inline test module.
/// An inline test module is a `#[cfg(...test...)]` attribute, any further attributes, then
/// `mod name {` at the start of a line, and it ends at the next line that is exactly `}`.
fn production_lines(source: &str) -> Vec<(usize, &str)> {
    let lines: Vec<&str> = source.lines().collect();
    let mut kept = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        let line = lines[index];
        if line.starts_with("#[cfg(") && line.contains("test") {
            let mut next = index + 1;
            while next < lines.len() && lines[next].starts_with("#[") {
                next += 1;
            }
            let opens_module = lines.get(next).is_some_and(|item| {
                let item: &str = item;
                let item = item.strip_prefix("pub(crate) ").or_else(|| item.strip_prefix("pub ")).unwrap_or(item);
                item.starts_with("mod ") && item.trim_end().ends_with('{')
            });
            if opens_module {
                index = next + 1;
                while index < lines.len() && lines[index] != "}" {
                    index += 1;
                }
                index += 1;
                continue;
            }
        }
        kept.push((index + 1, line));
        index += 1;
    }
    kept
}

/// Direct storage calls in `source`'s production lines, and how many production lines it read.
fn direct_calls(name: &str, source: &str) -> (Vec<String>, usize) {
    let lines = production_lines(source);
    let mut offenders = Vec::new();
    for (number, line) in &lines {
        let code = line.split("//").next().unwrap_or("").replace("std::os::unix::fs::", "");
        if let Some(token) = FORBIDDEN.iter().find(|token| code.contains(*token)) {
            offenders.push(format!("{name}:{number}: `{token}` in `{}`", line.trim()));
        }
    }
    (offenders, lines.len())
}

fn routed_calls(source: &str) -> usize {
    production_lines(source)
        .iter()
        .map(|(_, line)| line.split("//").next().unwrap_or("").matches("served_storage::").count())
        .sum()
}

/// No production line of the log opens, lists, measures, renames or removes anything on its own.
#[test]
fn the_wal_reaches_storage_only_through_served_storage() {
    let mut offenders = Vec::new();
    let mut lines = 0;
    let mut routed = 0;
    for (name, source) in WAL_FILES {
        let (found, read) = direct_calls(name, source);
        offenders.extend(found);
        lines += read;
        routed += routed_calls(source);
    }
    assert!(lines > 8_000, "the guard read only {lines} lines; it is not reading the sources");
    assert!(routed >= 40, "only {routed} calls name served_storage; the guard is reading the wrong files");
    assert!(offenders.is_empty(), "the log reached storage outside served_storage:\n{}", offenders.join("\n"));
}

/// The guard is armed: a direct call is refused, a comment is not, and a test module is not
/// production code.
#[test]
fn the_wal_storage_guard_refuses_a_direct_call() {
    let (found, _) = direct_calls("x.rs", "fn f() {\n    let file = std::fs::File::open(path)?;\n}\n");
    assert_eq!(found.len(), 1);
    assert!(found[0].starts_with("x.rs:2:"), "the offender names its line: {found:?}");
    let (found, _) = direct_calls("x.rs", "fn f() {\n    if path.exists() {}\n}\n");
    assert_eq!(found.len(), 1);
    let (found, _) = direct_calls("x.rs", "fn f() {\n    // std::fs::File::open would not be counted\n}\n");
    assert!(found.is_empty());
    let (found, _) = direct_calls("x.rs", "fn f() {\n    use std::os::unix::fs::MetadataExt;\n}\n");
    assert!(found.is_empty(), "a unix extension trait is not a storage call");
    let (found, read) = direct_calls("x.rs", "fn f() {}\n#[cfg(test)]\nmod tests {\n    std::fs::read(p);\n}\nfn g() {}\n");
    assert!(found.is_empty(), "a test module is not production code");
    assert_eq!(read, 2, "the lines after a test module are still read");
    let (found, _) = direct_calls("x.rs", "#[cfg(test)]\nfn helper() {\n    std::fs::read(p);\n}\n");
    assert_eq!(found.len(), 1, "a test-only function outside a test module is still checked");
}
