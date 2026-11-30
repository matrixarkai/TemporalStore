#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
"""Validate repository-level open-source readiness files."""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

# THE ROOT COPIES ARE REQUIRED TOO, and that is not tidiness.
#
# This list named only the `docs/` pair, so the gate reported success on a tree with no
# `CONTRIBUTING.md` at the root -- the copy GitHub surfaces to someone arriving at the
# project. It was found by planting that deletion, not by reading the list, which is the
# only way a passing check is ever shown to work.
#
# The two pairs are not the same documents. The root `CONTRIBUTING.md` is 105 lines and
# says pull requests are welcome "from anyone"; `docs/CONTRIBUTING.md` is 67 lines. The
# root `CODE_OF_CONDUCT.md` adopts the Contributor Covenant 2.1 by name and link in 42
# lines; the `docs/` one is 13. So the fuller pair was the unchecked pair, and either copy
# could have been deleted or left to rot behind a green gate.
#
# Which copy should be canonical -- and whether one should become a pointer to the other --
# is a content decision and is NOT made here. Requiring both makes the gate cover what it
# already claimed to cover, and that does not need the question settled.
REQUIRED_FILES = [
    "README.md",
    "LICENSE",
    "NOTICE",
    "CONTRIBUTING.md",
    "CODE_OF_CONDUCT.md",
    "docs/CONTRIBUTING.md",
    "docs/SECURITY.md",
    "docs/CODE_OF_CONDUCT.md",
    ".gitignore",
    "docs/open_source_readiness.md",
]

README_TOKENS = [
    "Apache-2.0",
    "rust-main",
    "no brpc/thrift",
    "Rust-native",
    "production-readiness claims",
]

SECURITY_TOKENS = [
    "Do not open a public issue with exploit details",
    "Do not commit API keys",
    "TS_RAFT_AUTH_TOKEN",
]

CONTRIBUTING_TOKENS = [
    "shared-corpus",
    "rust-internal",
    "Do not add brpc or thrift",
]

IGNORE_TOKENS = [
    "target/",
    ".codex/",
    ".local/",
    "build-ubuntu22/",
    "output/",
    "target-rust-bench/",
    "thirdparty/",
    "benchmark_reports/",
]

# Keep private account markers out of the published rule source itself.
PRIVATE_ACCOUNT_MARKER = bytes.fromhex("64656570726f757465").decode("ascii")

PRIVATE_PATH_TOKENS = [
    "C:\\Users\\",
    "/mnt/c/Users",
    "/mnt/c/Users/",
    "/root/src/",
    "Vincent Jiang",
]

FALLBACK_SCAN_SKIP_DIRS = {
    ".git",
    "target",
    "target-rust-bench",
    "build-ubuntu22",
    "output",
    "benchmark_reports",
    "thirdparty",
    "__pycache__",
}

# THE CONTAINMENT LIST: names of products, toolchains and internal systems that do not
# belong in an open-source repository. Nothing else in CI has an opinion about prose, so a
# change can add hundreds of occurrences and still pass every other gate.
#
# HELD AS SALTED DIGESTS, NEVER AS WORDS. A list of the words, published in this file, would
# itself be the thing it exists to keep out. Each text is cut into tokens by a structural rule
# that names no word, each token is hashed with the salt, and a token counts when its digest is
# in the set. So this file names none of the words; to change the list, hash the new token
# with `containment_digest` and add the digest with its label.
#
# The token shapes, and the boundary each keeps:
#   letters  -- a maximal run of ASCII letters, lower-cased. A word counts only on a letter
#               boundary, so one that is a substring of an ordinary word ("database" holds
#               one of them) does not fire; a digit or `_` beside it is a boundary.
#   word     -- a maximal run of letters and `_`, lower-cased, for the one spelling that has
#               underscores in it.
#   alnum    -- a maximal run of letters and digits, lower-cased, for the one name with a digit.
#   plusplus -- one letter followed by `++`, lower-cased, with no boundary before it.
#
# Two spellings that used to count anywhere inside a longer word (the one with
# underscores and its run-together form) now count as whole tokens of their shape; every
# other boundary is the one the earlier patterns had.
#   pair     -- two letter runs separated by exactly one space, lower-cased.
#   camel / snake / upper -- CASE-SENSITIVE, for the retired data-model name, whose bare
#               lower-case form is ordinary English: a three-letter capitalised run followed by
#               a capital (with an optional leading `C` for its C-FFI spelling), a three-letter
#               lower-case run followed by `_`, and a three-letter all-capitals run, each
#               starting where no letter or digit precedes it.
#
# `matrixobjectstore` is deliberately NOT in the list: it is the published name of an
# Apache-2.0 crate this tree depends on, so it appears in a Cargo.toml dependency, in
# the feature that enables it and in the bridge whose name is public API.
# validate_no_enterprise_object_store draws the distinction that matters -- depending on
# that crate is ordinary, containing a copy of it is not -- and a blanket match here
# would fail on all four.
CONTAINMENT_SALT = "temporalstore-readiness-containment-v1"

CONTAINMENT_TOKEN_SHAPES: list[tuple[str, re.Pattern[str], bool]] = [
    # (kind, pattern whose group 1 is the token, lower-case the token first)
    ("letters", re.compile(r"([A-Za-z]+)"), True),
    # Only the maximal runs that hold an underscore, and only those that hold a digit: the
    # listed tokens of these two shapes all do, and every other run is the `letters` shape's.
    ("word", re.compile(r"(?<![A-Za-z_])([A-Za-z]*_[A-Za-z_]*)(?![A-Za-z_])"), True),
    ("alnum", re.compile(r"(?<![A-Za-z0-9])([A-Za-z]*[0-9][A-Za-z0-9]*)(?![A-Za-z0-9])"), True),
    ("plusplus", re.compile(r"([A-Za-z]\+\+)"), True),
    ("pair", re.compile(r"(?<![A-Za-z])(?=([A-Za-z]+ [A-Za-z]+)(?![A-Za-z]))"), True),
    ("camel", re.compile(r"(?<![A-Za-z0-9])C?([A-Z][a-z]{2})(?=[A-Z])"), False),
    ("snake", re.compile(r"(?<![A-Za-z0-9])([a-z]{3})_"), False),
    ("upper", re.compile(r"(?<![A-Za-z0-9])([A-Z]{3})(?![A-Za-z])"), False),
]

CONTAINMENT_DIGESTS: dict[tuple[str, str], str] = {
    ("letters", "1b1297a6022e8feee14e2275a4a4f741bcbf69992b685f8acb942abade0a6c39"): "language and toolchain names",
    ("letters", "2104dfce227b8972fbb42919f2052837ffde97351e302cab74f74fb509cbb82f"): "language and toolchain names",
    ("letters", "5a58e1e122b78126714325c8d5e5180697b749ae87f322788efff64748173865"): "language and toolchain names",
    ("letters", "ba6bc079fa0921980d3891151f811c7d212ec0bfd84c30fde40a419983886262"): "language and toolchain names",
    ("word", "874a290f5acb80bda3caac5d116a1c05c044aefdf6ea48ab6c6bebb86da5fb19"): "language and toolchain names",
    ("plusplus", "b7710bed37f1f534f2565cb2b0f90b01de7cc24226abd62e72189c1463c66217"): "language and toolchain names",
    ("letters", "de26e54e44ee8fc19aab4bbff6a86b8807b765d540b61e592464ae899b64a9c8"): "third-party product names",
    ("letters", "c2b10f8e52e77ef3c3634273e4c627eab66a60e235fedbe9f6fd5518c1f7b2d5"): "third-party product names",
    ("letters", "fe782bb02271a9fa8a5665aae586d9b7ca1213a5c0da002a6b49e129eb120ce0"): "third-party product names",
    ("letters", "e04c87ecfadfc6556c31335ecfc8d6531d80536e796db0ad509ee133b0f9d6aa"): "third-party product names",
    ("letters", "6ca3d96bf4de372a4974e90e8b7c9c0d93aed56a9fbb57b82e71f9849e064574"): "third-party product names",
    ("letters", "670ba497231c484fe140f5243ff3f529a62b710a5c44914fedd431327628a26c"): "third-party product names",
    ("letters", "e0ad45022c41a10be90853b5aa01981b6d2407bfb7c438869a63cf9e31396213"): "third-party product names",
    ("letters", "437b2734430991857494b957c8e81869479ba50fb34929cd87d02463757181f5"): "third-party product names",
    ("letters", "19eb65c4142be1ac5da4dd0e349fbb0d208c6bcfba05dc450b95ddebf6b61cfe"): "third-party product names",
    ("pair", "62158f3eea249ba00bbfe6101174eb5dc5f417c92cf7436b9b3392de22f517f1"): "third-party product names",
    ("letters", "6de423bb7461331219b7fcf890d1cce97bda44448ee08cac1f1daf304c10eb70"): "internal datastore name",
    ("alnum", "fc248e80680c4c2f554eef82fa7a3d0cab09056c5dfa98def4532498bc3638bb"): "internal component name",
    ("camel", "26a1a1101daeff6586b8a19515c6ef8e649c52e9e89e952f1afc9e581f4e0a56"): "retired data-model name",
    ("snake", "9d4b762a7f464804dee6caffef3ed7484766d0f3d0c7b16fc3e35245f60c871b"): "retired data-model name",
    ("upper", "5d1dd59fa7cb81b239ddf23d94f364759da4324323aff637c936af1f9f293cf0"): "retired data-model name",
}

# Every file is scanned, this one included: it holds digests, not words.
FOREIGN_VOCABULARY_FIXTURE_FILES: set[str] = set()


def containment_digest(kind: str, token: str) -> str:
    """The digest a token of `kind` is listed under. Use this to add an entry to the list."""
    return hashlib.sha256(f"{CONTAINMENT_SALT}\0{kind}\0{token}".encode("utf-8")).hexdigest()


# One digest per distinct (kind, token) for the whole run, not per file: most tokens recur
# across thousands of files.
_CONTAINMENT_CACHE: dict[tuple[str, str], str | None] = {}


def containment_findings(text: str) -> list[tuple[int, str]]:
    """(line, label) for the first listed token of each label in `text`. Never the token."""
    found: dict[str, int] = {}
    cache = _CONTAINMENT_CACHE
    for kind, pattern, fold in CONTAINMENT_TOKEN_SHAPES:
        for match in pattern.finditer(text):
            token = match.group(1)
            if fold:
                token = token.lower()
            key = (kind, token)
            if key not in cache:
                cache[key] = CONTAINMENT_DIGESTS.get((kind, containment_digest(kind, token)))
            label = cache[key]
            if label is not None and label not in found:
                found[label] = text.count("\n", 0, match.start()) + 1
    return sorted((line, label) for label, line in found.items())

PRIVATE_PATH_FIXTURE_FILES = {
    "tools/validate_open_source_readiness.py",
    "tools/validate_temporalstore_performance_execution_redaction.py",
    "tools/test_temporalstore_performance_execution_redaction.py",
}

def read(relative_path: str) -> str:
    path = ROOT / relative_path
    if not path.exists():
        raise SystemExit(f"missing required file: {relative_path}")
    return path.read_text(encoding="utf-8", errors="replace")


def require_tokens(relative_path: str, tokens: list[str]) -> None:
    text = read(relative_path)
    normalized = " ".join(text.split())
    missing = [token for token in tokens if token not in text and token not in normalized]
    if missing:
        raise SystemExit(f"{relative_path} missing tokens: {', '.join(missing)}")


def validate_cargo_license() -> None:
    cargo = read("Cargo.toml")
    if 'license = "Apache-2.0"' not in cargo:
        raise SystemExit("Cargo.toml must declare workspace Apache-2.0 license")
    for crate in ["crates/temporalstore-rust/Cargo.toml", "crates/temporalstore-snapshot/Cargo.toml"]:
        text = read(crate)
        if "license.workspace = true" not in text:
            raise SystemExit(f"{crate} must inherit workspace license")


def validate_license() -> None:
    license_text = read("LICENSE")
    if "Apache License" not in license_text or "Version 2.0" not in license_text:
        raise SystemExit("LICENSE must contain Apache License 2.0 text")
    notice = read("NOTICE")
    if "MatrixArkAI contributors" not in notice:
        raise SystemExit("NOTICE must include contributor attribution")


def validate_no_tracked_local_codex_config() -> None:
    tracked = repository_files()
    local_codex_files = [path for path in tracked if path == ".codex" or path.startswith(".codex/")]
    if local_codex_files:
        raise SystemExit(
            "tracked local Codex config is not open-source safe: "
            + ", ".join(local_codex_files)
        )


def validate_no_private_paths() -> None:
    tracked = repository_files()
    offenders: list[str] = []
    for relative_path in tracked:
        if PRIVATE_ACCOUNT_MARKER in relative_path.casefold():
            offenders.append("tracked filename contains a private account marker")
        path = ROOT / relative_path
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        if PRIVATE_ACCOUNT_MARKER in text.casefold():
            offenders.append(f"{relative_path}: private account marker")
        if relative_path in PRIVATE_PATH_FIXTURE_FILES:
            continue
        for token in PRIVATE_PATH_TOKENS:
            if token in text:
                offenders.append(f"{relative_path}: {token}")
                break
    if offenders:
        raise SystemExit(
            "tracked files contain local/private path markers:\n" + "\n".join(offenders[:50])
        )


def validate_no_enterprise_object_store() -> None:
    """Fail if this repository CONTAINS the object store rather than depending on it.

    The object-store crate is Apache-2.0 open source and public, with its own openness
    gate, and this tree depends on it by public git revision exactly as it depends on
    the cache and consensus crates. So a dependency is ordinary and is no longer
    refused here -- the two checks that rejected one were written while the crate had
    no public source, and they turned this gate red the moment it was declared.

    What is still refused is CONTAINING it:

    * ``crates/matrixobject/`` tracked here, or a Cargo.toml naming it by path or as a
      workspace member -- vendoring a copy of another repository's crate duplicates its
      source instead of depending on it, which is wrong however open that crate is; and
    * a ``src/bin/`` executable that speaks the object-store wire protocol -- that is
      the store itself rather than a client of it.

    DEPEND versus CONTAIN is the distinction that survives the crate becoming public.
    """
    tracked = repository_files()
    offenders: list[str] = []

    if any(p == "crates/matrixobject" or p.startswith("crates/matrixobject/") for p in tracked):
        offenders.append(
            "crates/matrixobject/ is tracked -- depend on the published crate instead of "
            "vendoring a copy of it here"
        )

    for relative_path in tracked:
        if not relative_path.endswith("Cargo.toml"):
            continue
        path = ROOT / relative_path
        if not path.is_file():
            continue
        for raw_line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            if "crates/matrixobject" in line:
                offenders.append(
                    f"{relative_path}: references crates/matrixobject (workspace member or path dep)"
                )
            # A DEPENDENCY ON THE OBJECT-STORE CRATE IS NO LONGER AN OFFENCE. Two checks
            # here rejected one -- a `matrixobjectstore-rs = ...` line and a
            # `dep:matrixobjectstore` feature entry -- and both were written while that
            # crate had no public source. It is Apache-2.0 and public now, pinned by git
            # revision beside the cache and consensus crates, so those checks only served
            # to turn this gate red when the dependency was declared. What remains refused
            # is CONTAINING the store, checked above and below.

    # A standalone executable that SPEAKS the object-store wire protocol is the store itself,
    # whatever it is named. The sanctioned open-source surface is the feature-gated bridge and
    # its clients -- never a binary that serves objects. This is the hole the 20260817 sync
    # slipped through: the checks above look only for the crate directory and the Cargo
    # dependency, so a src/bin/ server imported clean and shipped for two days.
    for relative_path in tracked:
        if not (relative_path.endswith(".rs") and "/src/bin/" in relative_path):
            continue
        path = ROOT / relative_path
        if not path.is_file():
            continue
        if "MORP1" in path.read_text(encoding="utf-8", errors="replace"):
            offenders.append(
                f"{relative_path}: a src/bin/ executable speaks the object-store wire "
                "protocol -- that is the store itself rather than a client of it"
            )

    if offenders:
        raise SystemExit(
            "this repository must DEPEND on the object store, not CONTAIN it:\n"
            + "\n".join(offenders[:50])
        )


def validate_no_foreign_vocabulary() -> None:
    """Fails if a tracked file names a product, toolchain or internal system.

    Scanning the whole tree rather than a diff, so that a name cannot arrive by
    a route the diff check misses -- a rename, a merge, a file added before the
    check existed.
    """
    tracked = [path for path in repository_files() if path not in FOREIGN_VOCABULARY_FIXTURE_FILES]
    skipped = len(repository_files()) - len(tracked)
    if skipped != len(FOREIGN_VOCABULARY_FIXTURE_FILES):
        # A renamed fixture would silently stop being skipped, or worse, a typo
        # here would skip nothing and the scan would fail on its own patterns.
        raise SystemExit(
            f"expected to skip {len(FOREIGN_VOCABULARY_FIXTURE_FILES)} vocabulary "
            f"fixture file(s), skipped {skipped}"
        )
    if not tracked:
        raise SystemExit("no tracked files to scan for vocabulary")

    offenders: list[str] = []
    for relative_path in tracked:
        path = ROOT / relative_path
        if not path.is_file():
            continue
        try:
            text = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        # The finding names the file, line and label, never the token: printing the word
        # into a public CI log would publish what the check exists to keep out.
        for line, label in containment_findings(text):
            offenders.append(f"{relative_path}:{line}: {label}")

    if offenders:
        raise SystemExit(
            "names that must not appear in this repository "
            "(use the project's own vocabulary):\n" + "\n".join(offenders[:50])
        )


def repository_files() -> list[str]:
    try:
        return subprocess.run(
            ["git", "ls-files"],
            cwd=ROOT,
            check=True,
            text=True,
            stdout=subprocess.PIPE,
        ).stdout.splitlines()
    except (FileNotFoundError, subprocess.CalledProcessError):
        files: list[str] = []
        for directory, dirnames, filenames in os.walk(ROOT):
            dirnames[:] = [
                dirname for dirname in dirnames if dirname not in FALLBACK_SCAN_SKIP_DIRS
            ]
            for filename in filenames:
                path = Path(directory) / filename
                files.append(path.relative_to(ROOT).as_posix())
        return sorted(files)


def main() -> int:
    for path in REQUIRED_FILES:
        read(path)
    validate_cargo_license()
    validate_license()
    validate_no_tracked_local_codex_config()
    validate_no_private_paths()
    validate_no_enterprise_object_store()
    validate_no_foreign_vocabulary()
    require_tokens("README.md", README_TOKENS)
    require_tokens("docs/SECURITY.md", SECURITY_TOKENS)
    require_tokens("docs/CONTRIBUTING.md", CONTRIBUTING_TOKENS)
    require_tokens(".gitignore", IGNORE_TOKENS)
    require_tokens(
        "docs/open_source_readiness.md",
        [
            "brpc/thrift compatibility remains explicitly out of scope",
            "generated build outputs",
            "`workflow` scope",
        ],
    )
    report = {
        "status": "ok",
        "required_files": REQUIRED_FILES,
        "license": "Apache-2.0",
        "open_source_ready": True,
    }
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
