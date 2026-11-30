// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! One vocabulary for boolean environment flags.
//!
//! Six hand-rolled readers disagreed about what an operator had written. Four of them
//! (`metaserver`, `server`, `raft_node`, and `storage_backend::env_truthy`) matched the raw
//! string against `"1" | "true" | "TRUE" | "yes" | "YES"` with no trim and no lowercasing, and
//! treated everything else as `false` rather than as "not specified". For a flag whose default
//! is `true` that is the dangerous direction, because the value an operator is most likely to
//! write in order to KEEP it on turns it off:
//!
//! | written | that reader | this one |
//! |---|---|---|
//! | `on` / `On` / `ON` | `false` | `true` |
//! | `True` | `false` | `true` |
//! | `" 1"` (a stray space, as a unit file or heredoc leaves) | `false` | `true` |
//! | `wat` (anything unrecognised) | `false` | the default |
//! | `""` (set but empty) | `false` | the default |
//!
//! Every default-on flag in the tree reached one of those readers:
//! `TS_META_AUTO_REBALANCE_BALANCE`, `TS_META_REBALANCE_LOCATION_SCOPED`,
//! `TS_META_REBALANCE_PER_TABLE`, `TS_MATRIXOBJECT_NETWORKED_CHECKPOINT_ON_START` and
//! `TS_RAFT_ALLOW_PLAINTEXT`.
//!
//! The python side of this repository already settled the same argument and wrote it down in
//! `tools/test_env_flag_vocabulary.py`: "Boolean flags were parsed in six different
//! vocabularies. They disagreed on the two words an operator is most likely to reach for."
//! This is that vocabulary, for rust.

/// The words a boolean flag understands, or `None` when the value is not one of them.
///
/// `None` is deliberately distinct from `Some(false)`: a value nobody can read is not a
/// request to turn something off, and the caller falls back to the flag's own default.
pub fn parse_bool(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

/// A flag read on the WRITE PATH, once per process.
///
/// `std::env::var` takes the process-wide environment lock and allocates the value, and a handful
/// of flags were read that way on every write, inside the shard write guard -- every shard's writes
/// meeting on one lock to ask a question whose answer cannot change after startup. Each such flag
/// keeps its value in a `OnceLock` of its own: the first read pays, every later one is an atomic
/// load. TEST BUILDS STILL READ THE ENVIRONMENT EVERY TIME, so a test that sets a flag for itself
/// keeps seeing it. Only a flag no production code sets after startup may be read through this.
pub fn startup_value<T: Copy>(cell: &'static std::sync::OnceLock<T>, read: impl FnOnce() -> T) -> T {
    #[cfg(test)]
    {
        let _ = cell;
        read()
    }
    #[cfg(not(test))]
    {
        *cell.get_or_init(read)
    }
}

/// Read `name` as a boolean, falling back to `default` when it is unset, empty, or holds
/// something outside the vocabulary.
pub fn env_bool(name: &str, default: bool) -> bool {
    std::env::var(name)
        .ok()
        .and_then(|raw| parse_bool(&raw))
        .unwrap_or(default)
}

/// Read `name` as a number, falling back to `default` when it is unset, empty, or holds
/// something that does not parse.
///
/// The numeric half of the same argument [`env_bool`] settles. `usize::from_str` rejects
/// surrounding whitespace outright -- `" 64 ".parse::<usize>()` is an `Err` -- so a reader that
/// hands it the raw value discards what the operator set and falls back to the default with no
/// message. A shell export, a systemd `Environment=` line, a heredoc and a `.env` file all leave
/// whitespace behind, and the boolean reader directly above already tolerates every one of them:
///
/// | written | a raw `value.parse()` | this one |
/// |---|---|---|
/// | `64` | `64` | `64` |
/// | `" 64"` / `"64 "` / `"\t64\n"` | the default | `64` |
/// | `wat` | the default | the default |
///
/// Fourteen local copies of this function existed, in seven files, and none of them trimmed. The
/// crate had settled the vocabulary question for booleans and left the numeric twin sitting
/// directly underneath it in the same files.
pub fn env_number<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|raw| raw.trim().parse::<T>().ok())
        .unwrap_or(default)
}

/// The value of a numeric flag, or `None` when it is not one.
///
/// `None` is distinct from a zero the same way [`parse_bool`]'s is from `Some(false)`: a value
/// nobody can read is not a request for zero. Callers that treat zero as "unset" keep doing that
/// themselves -- `env_usize_any` filters it out on purpose -- rather than having it decided here.
pub fn parse_number<T: std::str::FromStr>(raw: &str) -> Option<T> {
    raw.trim().parse::<T>().ok()
}

/// The value of `name`, or `None` when it is unset OR set to nothing.
///
/// `std::env::var` answers `Ok("")` for a variable that is present and empty -- which is what
/// `export NEW=$UNSET` leaves behind, and what clearing a field means. Read through `or_else`,
/// that `Ok("")` is the newer spelling WINNING with nothing in it, and the older spelling it was
/// meant to replace is never consulted however correctly a deployment set it:
///
/// ```text
/// TS_BLOCK_SLAB_TARGET_BYTES=""        the previous name held 2 MiB
/// -> neither honoured; the built-in 1 GiB default applied
///
/// TS_DATA_RAFT_READ_MODE=""            TS_SERVER_RAFT_READ_MODE=linearizable
/// -> panic!("invalid TS_DATA_RAFT_READ_MODE"), and the data node exits at startup
/// ```
///
/// The python side settled this and wrote it down in
/// `tools/test_a_blank_flag_falls_through_to_the_older_spelling.py`, and two chains in
/// `context_workflow/model_provider.rs` already spell the filter out by hand. This is that rule,
/// in one place, for the rest of them.
///
/// Whitespace-only counts as nothing, for the same reason [`env_number`] trims: a value a shell
/// leaves as `" "` is not a value.
pub fn env_value(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
}

/// The value of the FIRST of `names` that holds one, or `None` when none of them does.
///
/// The milestone vocabulary rename moves operator-facing flag names, and an environment
/// variable is the one surface where a rename cannot be a clean break: nothing errors when a
/// name stops being read. The flag simply turns OFF, the built-in default applies, and a
/// deployment that was setting the old name keeps running with different behaviour and no
/// message. Spelling the previous name after the current one keeps such a deployment working.
///
/// Order is precedence: put the CURRENT name first and each previous spelling after it. Reads
/// go through [`env_value`], so a current name that is present but BLANK falls through to the
/// previous one rather than shadowing it with nothing.
pub fn env_value_any(names: &[&str]) -> Option<String> {
    names.iter().find_map(|name| env_value(name))
}

/// [`env_bool`] over a list of names, current spelling first. See [`env_value_any`].
pub fn env_bool_first(names: &[&str], default: bool) -> bool {
    env_value_any(names)
        .and_then(|raw| parse_bool(&raw))
        .unwrap_or(default)
}

/// [`env_number`] over a list of names, current spelling first. See [`env_value_any`].
pub fn env_number_first<T: std::str::FromStr>(names: &[&str], default: T) -> T {
    env_value_any(names)
        .and_then(|raw| parse_number::<T>(&raw))
        .unwrap_or(default)
}

/// The canonical directory default, unless the PREVIOUS spelling is the one that already exists.
///
/// A MOVED DEFAULT IS A DATA MIGRATION for every deployment that set neither spelling of the
/// variable. Moving it outright would bring the process up pointing at an empty directory while
/// the real blocks sat beside it under the old name, serving nothing, with no error anywhere --
/// the same silent-miss shape a renamed stored key has, arriving through the filesystem instead.
///
/// So the canonical name is chosen only when the previous directory is not already there: an
/// existing store keeps being served under the name it was created with, and a fresh one is
/// created under the canonical name. When BOTH exist the canonical one wins, because that is the
/// one this build writes and a deployment that wants the other has an explicit variable for it.
///
/// This is the filesystem's version of accepting both spellings, and it is NOT a substitute for
/// moving the data: it keeps an old directory readable rather than declaring it canonical.
pub fn directory_default_preferring_canonical(canonical: &str, previous: &str) -> String {
    if !std::path::Path::new(canonical).exists() && std::path::Path::new(previous).exists() {
        return previous.to_string();
    }
    canonical.to_string()
}

#[cfg(test)]
mod tests {

    /// The moved default picks the directory that EXISTS, and the canonical one otherwise.
    ///
    /// Four arms, because the interesting one is the third: with only the previous directory on
    /// disk the canonical name must NOT be returned. An implementation that simply returned the
    /// canonical name passes the first, second and fourth arms.
    #[test]
    fn a_moved_directory_default_keeps_serving_the_directory_that_exists() {
        let root = tempfile::tempdir().expect("tempdir");
        let canonical = root.path().join("blocks");
        let previous = root.path().join("pages");
        let c = canonical.to_string_lossy().to_string();
        let p = previous.to_string_lossy().to_string();

        // ARM 1: neither exists -- a fresh deployment is created under the canonical name.
        assert_eq!(
            super::directory_default_preferring_canonical(&c, &p),
            c,
            "a fresh deployment must be created under the canonical name"
        );

        // ARM 2: only the canonical one exists.
        std::fs::create_dir_all(&canonical).expect("create canonical");
        assert_eq!(
            super::directory_default_preferring_canonical(&c, &p),
            c,
            "a store already under the canonical name must keep it"
        );

        // ARM 3: ONLY THE PREVIOUS ONE EXISTS. This is the arm the rename exists for.
        std::fs::remove_dir_all(&canonical).expect("remove canonical");
        std::fs::create_dir_all(&previous).expect("create previous");
        assert_eq!(
            super::directory_default_preferring_canonical(&c, &p),
            p,
            "a store created under the previous name was left unreachable: the process would come \
             up on an empty directory with the blocks still on disk beside it"
        );

        // ARM 4: both exist -- the canonical one wins, because it is what this build writes.
        std::fs::create_dir_all(&canonical).expect("re-create canonical");
        assert_eq!(
            super::directory_default_preferring_canonical(&c, &p),
            c,
            "with both present the canonical name must win"
        );
    }

    use super::*;

    #[test]
    fn a_number_survives_the_whitespace_a_launcher_leaves_behind() {
        // The failure this half of the module exists to prevent. Every one of these is an
        // `Err` from `usize::from_str`, so a reader that skips the trim answers with its
        // default and says nothing.
        for written in ["64", " 64", "64 ", " 64 ", "\t64\n", "  64  "] {
            assert_eq!(
                Some(64usize),
                parse_number::<usize>(written),
                "{written:?} should read as 64"
            );
        }
    }

    #[test]
    fn a_number_that_is_not_one_leaves_the_default_alone() {
        for written in ["", "   ", "wat", "6 4", "64x", "-1"] {
            assert_eq!(
                None,
                parse_number::<usize>(written),
                "{written:?} should not parse as a usize"
            );
        }
    }

    #[test]
    fn zero_is_a_value_and_not_an_absence() {
        // `env_usize_any` in the proxy treats 0 as "unset" and that is its decision to make.
        // This reader does not make it for everyone: a cap of 0 that silently became the
        // default would be the same silent discard, one layer up.
        assert_eq!(Some(0usize), parse_number::<usize>(" 0 "));
    }

    #[test]
    fn the_numeric_default_is_what_survives_an_unset_or_unreadable_variable() {
        let unset = "TS_ENV_FLAG_NUMBER_NAME_THAT_IS_NEVER_SET";
        assert_eq!(7usize, env_number(unset, 7usize));
        assert_eq!(7u64, env_number(unset, 7u64));
    }

    #[test]
    fn a_blank_value_is_not_a_value() {
        let name = "TS_ENV_FLAG_BLANK_PROBE";
        for written in ["", " ", "\t", "  \n "] {
            std::env::set_var(name, written);
            assert_eq!(None, env_value(name), "{written:?} should read as absent");
        }
        std::env::set_var(name, " codex ");
        assert_eq!(
            Some(" codex ".to_string()),
            env_value(name),
            "a real value is returned as written, trimming is the caller's business"
        );
        std::env::remove_var(name);
        assert_eq!(None, env_value(name));
    }

    #[test]
    fn a_blank_newer_spelling_falls_through_to_the_older_one() {
        // The whole point. Read with `std::env::var(..).or_else(..)` the second name is never
        // consulted here, because the first answered Ok("").
        let new = "TS_ENV_FLAG_CHAIN_NEW";
        let old = "TS_ENV_FLAG_CHAIN_OLD";
        std::env::set_var(new, "");
        std::env::set_var(old, "2097152");
        assert_eq!(
            Some("2097152".to_string()),
            env_value(new).or_else(|| env_value(old)),
            "a blank newer spelling must not shadow the older one"
        );
        std::env::set_var(new, "4194304");
        assert_eq!(
            Some("4194304".to_string()),
            env_value(new).or_else(|| env_value(old)),
            "and a real newer value still wins"
        );
        std::env::remove_var(new);
        std::env::remove_var(old);
    }

    #[test]
    fn a_previous_spelling_is_still_read_when_the_current_one_is_unset() {
        // What the milestone rename would otherwise cost. Renaming a `TS_*` flag does not
        // error: the flag stops being read, the default applies, and a deployment setting the
        // old name quietly gets different behaviour. These three helpers are the reason it
        // does not.
        let current = "TS_ENV_FLAG_FIRST_CURRENT";
        let previous = "TS_ENV_FLAG_FIRST_PREVIOUS";
        std::env::remove_var(current);
        std::env::remove_var(previous);

        // Nothing set: the default, and NOT a zero or a false pulled out of thin air.
        assert_eq!(9usize, env_number_first(&[current, previous], 9usize));
        assert!(env_bool_first(&[current, previous], true));
        assert_eq!(None, env_value_any(&[current, previous]));

        // Only the previous name set -- the deployment that has not been updated. It must read
        // the value it set, not the default.
        std::env::set_var(previous, "4096");
        assert_eq!(4096usize, env_number_first(&[current, previous], 9usize));
        std::env::set_var(previous, "off");
        assert!(!env_bool_first(&[current, previous], true));

        // Both set: the current name wins.
        std::env::set_var(current, "8192");
        std::env::set_var(previous, "4096");
        assert_eq!(8192usize, env_number_first(&[current, previous], 9usize));

        // The current name set but BLANK must not shadow the previous one with nothing.
        std::env::set_var(current, "  ");
        assert_eq!(4096usize, env_number_first(&[current, previous], 9usize));

        std::env::remove_var(current);
        std::env::remove_var(previous);
    }

    #[test]
    fn both_halves_of_the_vocabulary_are_understood() {
        for on in ["1", "true", "yes", "on"] {
            assert_eq!(Some(true), parse_bool(on), "{on} should read as on");
        }
        for off in ["0", "false", "no", "off"] {
            assert_eq!(Some(false), parse_bool(off), "{off} should read as off");
        }
    }

    #[test]
    fn case_and_surrounding_space_do_not_change_the_answer() {
        // A unit file, a heredoc and a shell export all leave these behind.
        for written in ["On", "ON", "True", " 1", "1 ", "\tYES\n", "  on  "] {
            assert_eq!(
                Some(true),
                parse_bool(written),
                "{written:?} should read as on"
            );
        }
        for written in ["Off", "OFF", "False", " 0 ", "\tNO\n"] {
            assert_eq!(
                Some(false),
                parse_bool(written),
                "{written:?} should read as off"
            );
        }
    }

    #[test]
    fn an_unreadable_value_is_not_a_request_to_turn_something_off() {
        // The failure this module exists to prevent: a default-on flag whose value nobody can
        // read used to come back false, so a typo silently disabled the behaviour instead of
        // leaving it where the deployment had it.
        for written in ["", "wat", "2", "enabled", "disable"] {
            assert_eq!(None, parse_bool(written), "{written:?} should not parse");
        }
    }

    #[test]
    fn the_default_is_what_survives_an_unset_or_unreadable_variable() {
        // A name no test sets, so this reads the unset path without racing a sibling.
        let unset = "TS_ENV_FLAG_VOCABULARY_NAME_THAT_IS_NEVER_SET";
        assert!(env_bool(unset, true), "unset must fall back to the default");
        assert!(
            !env_bool(unset, false),
            "unset must fall back to the default"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// The three flags every write asks about
// ---------------------------------------------------------------------------------------------
//
// A write consults the same few flags from a dozen places -- the bulk-ingest gate, the WAL outcome
// items, the WAL framing -- and each consultation was a `getenv`, which scans the whole environment:
// about forty reads of `MATRIXARK_BULK_INGEST` per write, each a scan, a `String` and a lowercase.
// Together these three were 3.3% of a shared-store profile.
//
// A process-wide cache is not the answer. Two production binaries set `MATRIXARK_BULK_INGEST` from
// inside the process and tests flip flags between operations, so the value has to be read again when
// the next operation starts. What it does not have to be is read again WITHIN one.
//
// A general per-name snapshot was tried first and was SLOWER: looking a name up in a hash map costs
// about as much as the `getenv` it replaces, so it lost. These are therefore fixed slots, one `Cell`
// per flag, with no hashing and no allocation.
//
// [`OperationEnv::begin`] opens an operation on the current thread; [`cached_flag`] then answers from
// the slot, reading the environment the first time the flag is asked for, and the outermost guard's
// drop clears the slots. The contract is three lines:
//
//   * outside an operation, and on any thread that has not begun one, a read is live, as before;
//   * inside an operation, a change to the environment made by that same operation is not seen
//     until the next one begins;
//   * a guard begun inside another leaves the outer operation's slots alone.

use std::cell::Cell;

/// The flags that have a slot.
#[derive(Clone, Copy)]
pub enum Slot {
    BulkIngest = 0,
    OutcomeItems = 1,
    BinaryFrame = 2,
}

const UNKNOWN: u8 = 0;
const OFF: u8 = 1;
const ON: u8 = 2;

thread_local! {
    static DEPTH: Cell<u32> = const { Cell::new(0) };
    static SLOTS: [Cell<u8>; 3] = const { [Cell::new(UNKNOWN), Cell::new(UNKNOWN), Cell::new(UNKNOWN)] };
}

/// While alive, the slotted flags on this thread are read from the environment once each.
#[must_use = "the slots are cleared when the guard is dropped"]
pub struct OperationEnv(());

impl OperationEnv {
    /// Open an operation on this thread, or join the one already open.
    pub fn begin() -> Self {
        DEPTH.with(|depth| {
            if depth.get() == 0 {
                SLOTS.with(|slots| slots.iter().for_each(|slot| slot.set(UNKNOWN)));
            }
            depth.set(depth.get() + 1);
        });
        OperationEnv(())
    }
}

impl Drop for OperationEnv {
    fn drop(&mut self) {
        DEPTH.with(|depth| {
            depth.set(depth.get() - 1);
            if depth.get() == 0 {
                SLOTS.with(|slots| slots.iter().for_each(|slot| slot.set(UNKNOWN)));
            }
        });
    }
}

/// The value of the flag in `slot`: from the slot inside an operation, from `read` otherwise.
pub fn cached_flag(slot: Slot, read: impl FnOnce() -> bool) -> bool {
    if DEPTH.with(Cell::get) == 0 {
        return read();
    }
    SLOTS.with(|slots| {
        let cell = &slots[slot as usize];
        match cell.get() {
            ON => true,
            OFF => false,
            _ => {
                let value = read();
                cell.set(if value { ON } else { OFF });
                value
            }
        }
    })
}

/// Is `raw` one of the words that turn a flag OFF (`0`, `false`, `no`, `off`)? An unset or
/// unreadable value is not one: a flag that opts out is on until someone says otherwise.
pub fn is_off_word(raw: Option<&str>) -> bool {
    raw.is_some_and(|raw| {
        let raw = raw.trim();
        ["0", "false", "no", "off"]
            .iter()
            .any(|word| raw.eq_ignore_ascii_case(word))
    })
}

/// Is `raw` one of the words that turn a flag ON (`1`, `true`, `yes`, `on`)?
pub fn is_on_word(raw: Option<&str>) -> bool {
    raw.is_some_and(|raw| {
        let raw = raw.trim();
        ["1", "true", "yes", "on"]
            .iter()
            .any(|word| raw.eq_ignore_ascii_case(word))
    })
}

#[cfg(test)]
#[path = "env_flag/slot_tests.rs"]
mod slot_tests;
