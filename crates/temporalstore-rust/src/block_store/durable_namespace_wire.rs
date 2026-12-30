// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The slab identity catalog, as stored.
//!
//! The catalog rides inside the slab manifest as field 3 of [`WireSlabManifest`], so it shares the
//! manifest's checksummed frame and has no file of its own. It is a protobuf message with no other
//! shape: no JSON form, and no byte in front of it to say which of two shapes follows.
//!
//! Field numbers are fixed by what is stored on disk and must not be renumbered or reused.
//!
//! Every kind is a named enumeration with an `Unspecified` zero, and `Unspecified` is refused by
//! name. A record written by a newer build with a kind this one does not know must not be read as
//! the first kind it happens to number as zero.
//!
//! [`WireSlabManifest`]: super::slab_manifest_wire::WireSlabManifest

use prost::Message;

use super::durable_namespace::{Action, Binding, DiskCatalog, History, Intent, Slot};
use super::slab_manifest_wire::{descriptor_from_wire, descriptor_to_wire, WireSlabDescriptor};

#[derive(Clone, Copy, Debug, PartialEq, Eq, ::prost::Enumeration)]
#[repr(i32)]
enum WireBindingKind {
    Unspecified = 0,
    Root = 1,
    Quarantine = 2,
    Lazy = 3,
    LegacyAmbiguous = 4,
    Absent = 5,
}

/// One slab's binding. `name` and `arrived_ms` are the quarantine locator and mean nothing for any
/// other kind, so a record that carries them on another kind is refused rather than ignored.
#[derive(Clone, PartialEq, Message)]
pub(super) struct WireBinding {
    #[prost(enumeration = "WireBindingKind", tag = "1")]
    kind: i32,
    #[prost(string, tag = "2")]
    token: String,
    #[prost(string, tag = "3")]
    name: String,
    #[prost(uint64, tag = "4")]
    arrived_ms: u64,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct WireHistory {
    #[prost(uint64, tag = "1")]
    id: u64,
    #[prost(string, tag = "2")]
    token: String,
    #[prost(string, tag = "3")]
    name: String,
    #[prost(uint64, tag = "4")]
    arrived_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ::prost::Enumeration)]
#[repr(i32)]
enum WireActionKind {
    Unspecified = 0,
    Install = 1,
    BindLazy = 2,
    DestroyRoot = 3,
    Quarantine = 4,
    Restore = 5,
    Purge = 6,
}

/// What a pending intent does. Only a purge carries an entry.
#[derive(Clone, PartialEq, Message)]
pub(super) struct WireAction {
    #[prost(enumeration = "WireActionKind", tag = "1")]
    kind: i32,
    #[prost(message, optional, tag = "2")]
    purge_entry: Option<WireHistory>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct WireIntent {
    #[prost(uint64, tag = "1")]
    id: u64,
    #[prost(string, tag = "2")]
    nonce: String,
    #[prost(message, optional, tag = "3")]
    before: Option<WireBinding>,
    #[prost(message, optional, tag = "4")]
    after: Option<WireBinding>,
    #[prost(message, optional, tag = "5")]
    before_descriptor: Option<WireSlabDescriptor>,
    #[prost(message, optional, tag = "6")]
    action: Option<WireAction>,
    #[prost(uint64, optional, tag = "7")]
    created_reservation_owner: Option<u64>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct WireSlot {
    #[prost(uint64, tag = "1")]
    id: u64,
    #[prost(message, optional, tag = "2")]
    binding: Option<WireBinding>,
}

/// The whole catalog. It is carried as an optional message, not as bytes, because an empty catalog
/// encodes to nothing and "present but empty" must stay distinct from "absent".
#[derive(Clone, PartialEq, Message)]
pub(super) struct WireCatalog {
    #[prost(uint64, optional, tag = "1")]
    highwater: Option<u64>,
    #[prost(message, repeated, tag = "2")]
    current: Vec<WireSlot>,
    #[prost(message, repeated, tag = "3")]
    history: Vec<WireHistory>,
    #[prost(message, repeated, tag = "4")]
    pending: Vec<WireIntent>,
}

fn binding_to_wire(binding: &Binding) -> WireBinding {
    let (kind, token, name, arrived_ms) = match binding {
        Binding::Root { token } => (WireBindingKind::Root, token.clone(), String::new(), 0),
        Binding::Quarantine {
            token,
            name,
            arrived_ms,
        } => (
            WireBindingKind::Quarantine,
            token.clone(),
            name.clone(),
            *arrived_ms,
        ),
        Binding::Lazy { token } => (WireBindingKind::Lazy, token.clone(), String::new(), 0),
        Binding::LegacyAmbiguous => (
            WireBindingKind::LegacyAmbiguous,
            String::new(),
            String::new(),
            0,
        ),
        Binding::Absent => (WireBindingKind::Absent, String::new(), String::new(), 0),
    };
    WireBinding {
        kind: kind as i32,
        token,
        name,
        arrived_ms,
    }
}

fn no_locator(what: &str, name: &str, arrived_ms: u64) -> Result<(), String> {
    if name.is_empty() && arrived_ms == 0 {
        Ok(())
    } else {
        Err(format!("a {what} binding carries a quarantine locator"))
    }
}

fn binding_from_wire(wire: WireBinding) -> Result<Binding, String> {
    let WireBinding {
        kind,
        token,
        name,
        arrived_ms,
    } = wire;
    match WireBindingKind::try_from(kind) {
        Ok(WireBindingKind::Root) => {
            no_locator("root", &name, arrived_ms)?;
            Ok(Binding::Root { token })
        }
        Ok(WireBindingKind::Quarantine) => Ok(Binding::Quarantine {
            token,
            name,
            arrived_ms,
        }),
        Ok(WireBindingKind::Lazy) => {
            no_locator("lazy", &name, arrived_ms)?;
            Ok(Binding::Lazy { token })
        }
        Ok(kind @ (WireBindingKind::LegacyAmbiguous | WireBindingKind::Absent)) => {
            if !token.is_empty() {
                return Err("a binding with no incarnation carries a token".into());
            }
            no_locator("tokenless", &name, arrived_ms)?;
            Ok(if kind == WireBindingKind::Absent {
                Binding::Absent
            } else {
                Binding::LegacyAmbiguous
            })
        }
        Ok(WireBindingKind::Unspecified) => Err("a binding carries no kind (unspecified)".into()),
        Err(_) => Err(format!(
            "a binding carries kind {kind}, which this build does not know"
        )),
    }
}

fn present<T>(value: Option<T>, what: &str) -> Result<T, String> {
    value.ok_or_else(|| format!("{what} is missing"))
}

fn history_to_wire(entry: &History) -> WireHistory {
    let History {
        id,
        token,
        name,
        arrived_ms,
    } = entry.clone();
    WireHistory {
        id,
        token,
        name,
        arrived_ms,
    }
}

fn history_from_wire(wire: WireHistory) -> History {
    let WireHistory {
        id,
        token,
        name,
        arrived_ms,
    } = wire;
    History {
        id,
        token,
        name,
        arrived_ms,
    }
}

fn action_to_wire(action: &Action) -> WireAction {
    let (kind, purge_entry) = match action {
        Action::Install => (WireActionKind::Install, None),
        Action::BindLazy => (WireActionKind::BindLazy, None),
        Action::DestroyRoot => (WireActionKind::DestroyRoot, None),
        Action::Quarantine => (WireActionKind::Quarantine, None),
        Action::Restore => (WireActionKind::Restore, None),
        Action::Purge { entry } => (WireActionKind::Purge, Some(history_to_wire(entry))),
    };
    WireAction {
        kind: kind as i32,
        purge_entry,
    }
}

fn action_from_wire(wire: WireAction) -> Result<Action, String> {
    let WireAction { kind, purge_entry } = wire;
    let kind = match WireActionKind::try_from(kind) {
        Ok(WireActionKind::Unspecified) => {
            return Err("an intent action carries no kind (unspecified)".into())
        }
        Ok(kind) => kind,
        Err(_) => {
            return Err(format!(
                "an intent action carries kind {kind}, which this build does not know"
            ))
        }
    };
    if kind != WireActionKind::Purge && purge_entry.is_some() {
        return Err("an intent action other than a purge carries a purge entry".into());
    }
    Ok(match kind {
        WireActionKind::Install => Action::Install,
        WireActionKind::BindLazy => Action::BindLazy,
        WireActionKind::DestroyRoot => Action::DestroyRoot,
        WireActionKind::Quarantine => Action::Quarantine,
        WireActionKind::Restore => Action::Restore,
        WireActionKind::Purge => Action::Purge {
            entry: history_from_wire(present(purge_entry, "a purge intent's entry")?),
        },
        WireActionKind::Unspecified => unreachable!("refused above"),
    })
}

fn intent_to_wire(intent: &Intent) -> WireIntent {
    let Intent {
        id,
        nonce,
        before,
        after,
        before_descriptor,
        action,
        created_reservation_owner,
    } = intent;
    WireIntent {
        id: *id,
        nonce: nonce.clone(),
        before: Some(binding_to_wire(before)),
        after: Some(binding_to_wire(after)),
        before_descriptor: before_descriptor.as_ref().map(descriptor_to_wire),
        action: Some(action_to_wire(action)),
        created_reservation_owner: *created_reservation_owner,
    }
}

fn intent_from_wire(wire: WireIntent) -> Result<Intent, String> {
    let WireIntent {
        id,
        nonce,
        before,
        after,
        before_descriptor,
        action,
        created_reservation_owner,
    } = wire;
    Ok(Intent {
        id,
        nonce,
        before: binding_from_wire(present(before, "an intent's before binding")?)?,
        after: binding_from_wire(present(after, "an intent's after binding")?)?,
        before_descriptor: before_descriptor.map(descriptor_from_wire).transpose()?,
        action: action_from_wire(present(action, "an intent's action")?)?,
        created_reservation_owner,
    })
}

pub(super) fn catalog_to_wire(disk: &DiskCatalog) -> WireCatalog {
    WireCatalog {
        highwater: disk.highwater,
        current: disk
            .current
            .iter()
            .map(|slot| WireSlot {
                id: slot.id,
                binding: Some(binding_to_wire(&slot.binding)),
            })
            .collect(),
        history: disk.history.iter().map(history_to_wire).collect(),
        pending: disk.pending.iter().map(intent_to_wire).collect(),
    }
}

pub(super) fn catalog_from_wire(wire: WireCatalog) -> Result<DiskCatalog, String> {
    let WireCatalog {
        highwater,
        current,
        history,
        pending,
    } = wire;
    Ok(DiskCatalog {
        highwater,
        current: current
            .into_iter()
            .map(|slot| {
                Ok(Slot {
                    id: slot.id,
                    binding: binding_from_wire(present(slot.binding, "a slot's binding")?)?,
                })
            })
            .collect::<Result<Vec<_>, String>>()?,
        history: history.into_iter().map(history_from_wire).collect(),
        pending: pending
            .into_iter()
            .map(intent_from_wire)
            .collect::<Result<Vec<_>, String>>()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOKEN: &str = "0123456789abcdef0123456789abcdef";

    fn every_shape() -> DiskCatalog {
        let entry = History {
            id: 9,
            token: TOKEN.into(),
            name: "q".into(),
            arrived_ms: 77,
        };
        let binding = |kind: usize| match kind {
            0 => Binding::Root { token: TOKEN.into() },
            1 => Binding::Quarantine {
                token: TOKEN.into(),
                name: "q".into(),
                arrived_ms: 77,
            },
            2 => Binding::Lazy { token: TOKEN.into() },
            3 => Binding::LegacyAmbiguous,
            _ => Binding::Absent,
        };
        let actions = [
            Action::Install,
            Action::BindLazy,
            Action::DestroyRoot,
            Action::Quarantine,
            Action::Restore,
            Action::Purge { entry: entry.clone() },
        ];
        DiskCatalog {
            highwater: Some(12),
            current: (0..5)
                .map(|kind| Slot {
                    id: kind as u64 + 1,
                    binding: binding(kind),
                })
                .collect(),
            history: vec![entry],
            pending: actions
                .into_iter()
                .enumerate()
                .map(|(index, action)| Intent {
                    id: index as u64 + 1,
                    nonce: format!("n{index}"),
                    before: binding(index % 5),
                    after: binding((index + 1) % 5),
                    before_descriptor: None,
                    action,
                    created_reservation_owner: (index % 2 == 0).then_some(index as u64),
                })
                .collect(),
        }
    }

    fn same(left: &DiskCatalog, right: &DiskCatalog) -> bool {
        left.highwater == right.highwater
            && left.history == right.history
            && left.pending == right.pending
            && left.current.len() == right.current.len()
            && left
                .current
                .iter()
                .zip(&right.current)
                .all(|(a, b)| a.id == b.id && a.binding == b.binding)
    }

    #[test]
    fn every_binding_and_action_round_trips_through_the_stored_bytes() {
        let disk = every_shape();
        let bytes = catalog_to_wire(&disk).encode_to_vec();
        let back = catalog_from_wire(WireCatalog::decode(bytes.as_slice()).unwrap()).unwrap();
        assert!(same(&disk, &back));
    }

    #[test]
    fn the_stored_bytes_are_not_json() {
        let bytes = catalog_to_wire(&every_shape()).encode_to_vec();
        assert!(serde_json::from_slice::<serde_json::Value>(&bytes).is_err());
    }

    #[test]
    fn a_json_catalog_is_not_read_as_a_catalog() {
        let json = br#"{"highwater":12,"current":[],"history":[],"pending":[]}"#;
        assert!(WireCatalog::decode(json.as_slice()).is_err());
    }

    #[test]
    fn an_empty_catalog_is_present_and_empty_not_absent() {
        let empty = DiskCatalog {
            highwater: None,
            current: Vec::new(),
            history: Vec::new(),
            pending: Vec::new(),
        };
        let wire = catalog_to_wire(&empty);
        assert_eq!(wire.encode_to_vec().len(), 0, "an empty catalog is zero bytes");
        assert!(same(&empty, &catalog_from_wire(wire).unwrap()));
    }

    #[test]
    fn a_kind_this_build_does_not_know_is_refused_by_name() {
        let mut wire = catalog_to_wire(&every_shape());
        wire.current[0].binding.as_mut().unwrap().kind = 0;
        assert!(catalog_from_wire(wire.clone())
            .unwrap_err()
            .contains("unspecified"));
        wire.current[0].binding.as_mut().unwrap().kind = 99;
        assert!(catalog_from_wire(wire.clone())
            .unwrap_err()
            .contains("does not know"));
        let mut wire = catalog_to_wire(&every_shape());
        wire.pending[0].action.as_mut().unwrap().kind = 99;
        assert!(catalog_from_wire(wire).unwrap_err().contains("does not know"));
    }

    #[test]
    fn a_record_that_names_less_than_it_needs_is_refused() {
        let mut wire = catalog_to_wire(&every_shape());
        wire.pending[0].before = None;
        assert!(catalog_from_wire(wire).unwrap_err().contains("before binding"));

        let mut wire = catalog_to_wire(&every_shape());
        let purge = wire.pending.iter_mut().find(|i| {
            i.action.as_ref().unwrap().kind == WireActionKind::Purge as i32
        });
        purge.unwrap().action.as_mut().unwrap().purge_entry = None;
        assert!(catalog_from_wire(wire).unwrap_err().contains("purge intent's entry"));
    }

    #[test]
    fn a_field_that_means_nothing_on_a_kind_is_refused_not_ignored() {
        let mut wire = catalog_to_wire(&every_shape());
        wire.current[0].binding.as_mut().unwrap().name = "stray".into();
        assert!(catalog_from_wire(wire).unwrap_err().contains("quarantine locator"));

        let mut wire = catalog_to_wire(&every_shape());
        wire.current[4].binding.as_mut().unwrap().token = TOKEN.into();
        assert!(catalog_from_wire(wire).unwrap_err().contains("carries a token"));

        let mut wire = catalog_to_wire(&every_shape());
        wire.pending[0].action.as_mut().unwrap().purge_entry = Some(WireHistory::default());
        assert!(catalog_from_wire(wire)
            .unwrap_err()
            .contains("other than a purge"));
    }
}
