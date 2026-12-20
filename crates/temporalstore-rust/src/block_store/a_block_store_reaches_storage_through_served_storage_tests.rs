// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The block store reaches storage only through `served_storage`.
//!
//! Every open, listing, measurement and existence check `block_store.rs` and `slab_operations.rs`
//! make outside tests goes through that module, which is what lets a slab root be served
//! from MatrixObject. `BlockStore::with_options` is the one function still exempt: its open path is
//! being routed in a change of its own, and the exemption goes when that lands.

const FILES: [(&str, &str); 2] = [
    ("block_store.rs", include_str!("../block_store.rs")),
    ("block_store/slab_operations.rs", include_str!("slab_operations.rs")),
];

const FORBIDDEN: [&str; 9] = [
    "std::fs", "fs::", "OpenOptions", "File::", ".exists()", ".try_exists()", "path.metadata()", ".read_dir()", ".canonicalize()",
];

/// The production lines of `source`, numbered from 1: every line outside an inline test item.
/// An inline test item is a `#[cfg(...test...)]` attribute, any further attributes, then either
/// `mod name {` or a function signature ending in `{`, at the start of a line (after stripping a
/// `pub`/`pub(crate)` prefix). It ends at the next line whose own leading whitespace matches the
/// attribute's, followed by `}` -- NOT at the first bare, column-zero `}`, which only a top-level
/// module happens to close with. A `#[cfg(test)]`-gated function nested inside an `impl` block
/// closes several spaces in, and a brace search that only looks for column zero never finds it,
/// so a test-only function's own body reads as production.
fn production_lines(source: &str) -> Vec<(usize, &str)> {
    let lines: Vec<&str> = source.lines().collect();
    let mut kept = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        let line = lines[index];
        let indent: String = line.chars().take_while(|c| *c == ' ').collect();
        if line.trim_start().starts_with("#[cfg(") && line.contains("test") {
            let mut next = index + 1;
            while next < lines.len() && lines[next].trim_start().starts_with("#[") {
                next += 1;
            }
            let opens_item = lines.get(next).is_some_and(|item| {
                let item: &str = item.trim_start();
                let item = item.strip_prefix("pub(crate) ").or_else(|| item.strip_prefix("pub ")).unwrap_or(item);
                (item.starts_with("mod ") || item.starts_with("fn ")) && item.trim_end().ends_with('{')
            });
            if opens_item {
                let closing = format!("{indent}}}");
                index = next + 1;
                while index < lines.len() && lines[index] != closing {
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

/// The line numbers `exempt` covers: the `use` of `OpenOptions` and the body of `with_options`
/// (from its `fn` line to the first later line that is exactly four spaces and `}`).
fn exempt_lines(source: &str, exempt: &[&str]) -> Vec<usize> {
    let lines: Vec<&str> = source.lines().collect();
    let mut covered = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        if exempt.iter().any(|wanted| line.trim_start().starts_with(wanted)) {
            if line.contains("fn ") {
                let mut end = index;
                while end < lines.len() && lines[end] != "    }" {
                    end += 1;
                }
                covered.extend(index + 1..=end + 1);
            } else {
                covered.push(index + 1);
            }
        }
    }
    covered
}

const EXEMPT: [&str; 2] = ["pub fn with_options(", "use std::fs::OpenOptions;"];

/// Direct storage calls in `source`'s production lines outside the exempt ones, and how many
/// production lines it read.
fn direct_calls(name: &str, source: &str, exempt: &[&str]) -> (Vec<String>, usize) {
    let lines = production_lines(source);
    let covered = exempt_lines(source, exempt);
    let mut offenders = Vec::new();
    for (number, line) in &lines {
        if covered.contains(number) {
            continue;
        }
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

/// No production line of the block store opens, lists, measures or checks anything on its own,
/// except the open path.
#[test]
fn the_block_store_reaches_storage_only_through_served_storage() {
    let mut offenders = Vec::new();
    let mut lines = 0;
    let mut routed = 0;
    for (name, source) in FILES {
        let (found, read) = direct_calls(name, source, &EXEMPT);
        offenders.extend(found);
        lines += read;
        routed += routed_calls(source);
    }
    assert!(lines > 3_000, "the guard read only {lines} lines; it is not reading the sources");
    assert!(routed >= 12, "only {routed} calls name served_storage; the guard is reading the wrong files");
    assert!(offenders.is_empty(), "the block store reached storage outside served_storage:\n{}", offenders.join("\n"));
}

/// The guard is armed: a direct call is refused, a comment and a test module are not, and the
/// exemption covers exactly the function it names.
#[test]
fn the_block_store_guard_refuses_a_direct_call() {
    let (found, _) = direct_calls("x.rs", "fn f() {\n    let file = std::fs::File::open(path)?;\n}\n", &EXEMPT);
    assert_eq!(found.len(), 1);
    assert!(found[0].starts_with("x.rs:2:"), "the offender names its line: {found:?}");
    let (found, _) = direct_calls("x.rs", "fn f() {\n    if path.try_exists()? {}\n}\n", &EXEMPT);
    assert_eq!(found.len(), 1, "an existence check is a storage call");
    let (found, _) = direct_calls("x.rs", "fn f() {\n    // std::fs::File::open would not be counted\n}\n", &EXEMPT);
    assert!(found.is_empty());
    let (found, read) = direct_calls("x.rs", "fn f() {}\n#[cfg(test)]\nmod tests {\n    std::fs::read(p);\n}\nfn g() {}\n", &EXEMPT);
    assert!(found.is_empty(), "a test module is not production code");
    assert_eq!(read, 2, "the lines after a test module are still read");
    let exempt = "impl S {\n    pub fn with_options(a: u8) {\n        std::fs::create_dir_all(a);\n    }\n    fn other() {\n        std::fs::read(p);\n    }\n}\n";
    let (found, _) = direct_calls("x.rs", exempt, &EXEMPT);
    assert_eq!(found.len(), 1, "only the exempt function is allowed: {found:?}");
    assert!(found[0].starts_with("x.rs:6:"), "{found:?}");
}
