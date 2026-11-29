// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Resolving a chain of dump manifests into the ordered list that makes one image.
//!
//! A manifest is either WHOLE (it carries the complete shard index) or a DELTA (it names the manifest
//! it builds on and carries only what changed). Recovery needs the whole manifest first and every
//! delta after it, in order. This module decides which manifests those are and refuses anything
//! short of the full set: a missing link, a cycle, a chain that crosses shards, or one whose replay
//! watermark runs backwards each end in an error, never in a shorter chain that would install a
//! shard missing buckets.
//!
//! The functions work on [`ChainLink`], a small view of a manifest, so the rules can be tested
//! without building manifests and so the same rules serve every reader of the chain.
use super::BucketDumpManifest;
use std::collections::{BTreeMap, BTreeSet};

/// A delta manifest was asked for the image it does not carry.
///
/// Every reader that wants a manifest's index image asks [`installable_image`], so a manifest that
/// only names what changed is refused in one place with one message, never read as an empty or short
/// image. A reader that needs the whole shard behind a delta folds its chain with [`fold_chain`]; a
/// reader that needs only what one manifest itself carries reads [`own_image`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DeltaImageUnreadable {
    pub(super) manifest_id: String,
    pub(super) base_manifest_id: String,
}

impl std::fmt::Display for DeltaImageUnreadable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "manifest {} builds on {} and carries no whole index image",
            self.manifest_id, self.base_manifest_id
        )
    }
}

/// The whole-shard index image a manifest installs.
///
/// The ONE door to `BucketDumpManifest::index_bytes` for anything that decodes, digests or installs
/// the image; `no_reader_takes_a_manifests_image_around_the_resolver` pins that. A whole manifest
/// returns its own bytes (possibly empty, which each caller already treats as a partial manifest);
/// a delta returns an error.
pub(super) fn installable_image(
    manifest: &BucketDumpManifest,
) -> Result<&[u8], DeltaImageUnreadable> {
    match &manifest.base_manifest_id {
        None => Ok(&manifest.index_bytes),
        Some(base) => Err(DeltaImageUnreadable {
            manifest_id: manifest.manifest_id.clone(),
            base_manifest_id: base.clone(),
        }),
    }
}

impl ChainLink {
    pub(super) fn of(manifest: &BucketDumpManifest) -> Self {
        Self {
            manifest_id: manifest.manifest_id.clone(),
            shard_id: manifest.shard_id,
            base_manifest_id: manifest.base_manifest_id.clone(),
            wal_sequence: manifest.wal_sequence,
        }
    }
}

/// The image a manifest ITSELF carries: the whole shard for a whole manifest, the selected buckets'
/// slice for a delta.
///
/// For facts that belong to one manifest and are computed from what it wrote: its WAL floor, its own
/// buckets' fingerprint digests, its own WAL commitments, the readability probe of its own buckets.
/// Never for an install or a load: a delta's own image is not a shard, and those readers go through
/// [`installable_image`] or [`fold_chain`].
pub(super) fn own_image(manifest: &BucketDumpManifest) -> &[u8] {
    &manifest.index_bytes
}

/// The most links followed before the chain is refused. A real chain is folded into a whole
/// manifest long before this; the bound is what turns a corrupt, very long chain into an error.
pub(super) const MAX_CHAIN_LEN: usize = 4096;

/// The most deltas the writer stacks behind one whole manifest before it writes a whole one again.
///
/// This is the ROLLOVER POINT, a cost decision: every reader that needs the whole shard decodes the
/// base and every delta after it, so a long chain makes a load or an install pay for every round
/// since the base. It is not [`MAX_CHAIN_LEN`], which is where a reader refuses a chain as corrupt.
pub(super) const DELTA_FOLD_WITHIN: usize = 64;

/// Whether the writer may put one more delta on the chain `members` (whole manifest first, newest
/// last), or must write a whole manifest instead.
///
/// A whole manifest is written when:
///   * the chain already holds [`DELTA_FOLD_WITHIN`] deltas;
///   * the deltas already written weigh as much as the base, so folding the chain costs more than
///     reading one whole image would;
///   * any member depends on WAL frames (version 4, WAL commitments, or a WAL-resident slab). The
///     WAL dependency proof binds one image to one set of frame commitments, and a folded image
///     would need the commitments of every member at once; a chain is only written where no member
///     needs that proof.
pub(super) fn may_extend_chain(members: &[&BucketDumpManifest]) -> bool {
    let Some((base, deltas)) = members.split_first() else {
        return false;
    };
    if base.base_manifest_id.is_some() || deltas.len() >= DELTA_FOLD_WITHIN {
        return false;
    }
    let needs_wal = members.iter().any(|member| {
        member.version >= 4
            || !member.wal_frames.is_empty()
            || member.block_slab_ids.iter().copied().any(crate::wal_record::is_wal_resident)
    });
    if needs_wal {
        return false;
    }
    let delta_bytes: usize = deltas.iter().map(|delta| delta.index_bytes.len()).sum();
    delta_bytes < base.index_bytes.len()
}

/// Whether every object row of `slice` routes into `buckets` under `route`: `Some(true)` when they
/// all do, `Some(false)` when one does not, `None` when the slice holds no object row to ask.
///
/// THE CHECK THAT A FOLD USES THE ROUTING THE SLICE WAS CUT WITH. `slice_of` keeps exactly the
/// objects whose key routes into the selection, so under the writer's routing every row passes; a
/// fold under another range would drop and keep the wrong objects of the base, silently. The writer
/// writes a delta only when this answers `Some(true)` (a slice with no row cannot be checked, so it
/// is written whole), and [`fold_chain`] refuses any delta for which it does not.
pub(super) fn slice_routes_into(
    slice: &super::ShardState,
    buckets: &BTreeSet<u32>,
    route: &dyn Fn(&str) -> u32,
) -> Option<bool> {
    let mut asked = false;
    for rows in slice.bucket_index.objects.values() {
        for key in rows.keys() {
            asked = true;
            if !buckets.contains(&route(key)) {
                return Some(false);
            }
        }
    }
    asked.then_some(true)
}

/// The whole-shard image a resolved chain makes: the base's image with every delta's slice folded
/// onto it in order, encoded again.
///
/// `chain` is whole manifest first and newest last, as [`resolve_chain`] orders it. A delta replaces
/// exactly the buckets it names in `bucket_ids` -- the writer writes a delta only when that list is
/// the bucket set it sliced -- and `route` must be the routing the slices were cut with. Each
/// member's image is checked against its own `index_sha256` before it is used, so a damaged member
/// refuses the fold instead of installing a shard with that member's buckets wrong.
///
/// The result is ENCODED AND RETURNED AS BYTES so that every caller decodes it through the same door
/// a whole manifest's image goes through, and gets a state of the same shape.
pub(super) fn fold_chain(
    chain: &[&BucketDumpManifest],
    route: impl Fn(&str) -> u32,
) -> Result<Vec<u8>, String> {
    let (base, deltas) = chain.split_first().ok_or_else(|| "an empty chain".to_string())?;
    if base.base_manifest_id.is_some() {
        return Err(format!("chain starts at {}, which is not a whole manifest", base.manifest_id));
    }
    let checked = |member: &BucketDumpManifest| -> Result<super::ShardState, String> {
        let image = own_image(member);
        if image.is_empty() {
            return Err(format!("manifest {} carries no image", member.manifest_id));
        }
        if super::sha256_hex_bytes(image) != member.index_sha256 {
            return Err(format!("manifest {} image checksum mismatch", member.manifest_id));
        }
        super::decode_index_bytes(image)
            .map_err(|err| format!("manifest {} image does not decode: {err}", member.manifest_id))
    };
    let mut state = checked(base)?;
    let mut previous = *base;
    for delta in deltas {
        let Some(named_base) = delta.base_manifest_id.as_deref() else {
            return Err(format!("manifest {} in the middle of a chain is whole", delta.manifest_id));
        };
        // EACH DELTA ON THE ONE IT NAMES. A delta replaces only its own buckets, so folding it onto
        // anything but the manifest it was cut against keeps that manifest's predecessors' contents
        // for every bucket the skipped link changed -- a shard that installs, reads, and is wrong.
        // `resolve_chain` orders a chain this way; this holds any caller to it.
        if named_base != previous.manifest_id {
            return Err(format!(
                "manifest {} builds on {named_base}, but the chain puts it after {}",
                delta.manifest_id, previous.manifest_id
            ));
        }
        if delta.shard_id != base.shard_id {
            return Err(format!(
                "manifest {} belongs to shard {}, the chain to shard {}",
                delta.manifest_id, delta.shard_id, base.shard_id
            ));
        }
        previous = *delta;
        let slice = checked(delta)?;
        let buckets: BTreeSet<u32> = delta.bucket_ids.iter().copied().collect();
        if slice_routes_into(&slice, &buckets, &route) != Some(true) {
            return Err(format!(
                "manifest {} holds objects that do not route into the buckets it names under this \
                 shard's routing range",
                delta.manifest_id
            ));
        }
        super::bucket_dump_slice::fold_slice(&mut state, slice, &buckets, &route);
    }
    Ok(super::encode_index_bytes(&state))
}

/// What the chain rules need to know about one manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ChainLink {
    pub(super) manifest_id: String,
    pub(super) shard_id: u64,
    /// The manifest this one builds on. `None` for a whole manifest.
    pub(super) base_manifest_id: Option<String>,
    pub(super) wal_sequence: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ChainError {
    /// The head is not among the manifests given.
    UnknownHead { manifest_id: String },
    /// A link names a base that is not among the manifests given.
    MissingBase {
        manifest_id: String,
        base_manifest_id: String,
    },
    /// Following bases returned to a manifest already seen.
    Cycle { manifest_id: String },
    /// A link belongs to a different shard than the head.
    ShardMismatch {
        manifest_id: String,
        expected: u64,
        found: u64,
    },
    /// A delta's replay watermark is below the manifest it builds on.
    WatermarkBackwards {
        manifest_id: String,
        base_manifest_id: String,
    },
    /// More than [`MAX_CHAIN_LEN`] links.
    TooLong { manifest_id: String },
}

/// The chain that ends at `head_id`, whole manifest first and `head_id` last.
pub(super) fn resolve_chain<'a>(
    links: &'a [ChainLink],
    head_id: &str,
) -> Result<Vec<&'a ChainLink>, ChainError> {
    let by_id: BTreeMap<&str, &ChainLink> = links
        .iter()
        .map(|link| (link.manifest_id.as_str(), link))
        .collect();
    let head = *by_id.get(head_id).ok_or_else(|| ChainError::UnknownHead {
        manifest_id: head_id.to_string(),
    })?;
    let mut chain = vec![head];
    let mut seen: BTreeSet<&str> = BTreeSet::from([head.manifest_id.as_str()]);
    let mut current = head;
    while let Some(base_id) = current.base_manifest_id.as_deref() {
        let base = *by_id
            .get(base_id)
            .ok_or_else(|| ChainError::MissingBase {
                manifest_id: current.manifest_id.clone(),
                base_manifest_id: base_id.to_string(),
            })?;
        if !seen.insert(base.manifest_id.as_str()) {
            return Err(ChainError::Cycle {
                manifest_id: base.manifest_id.clone(),
            });
        }
        if base.shard_id != head.shard_id {
            return Err(ChainError::ShardMismatch {
                manifest_id: base.manifest_id.clone(),
                expected: head.shard_id,
                found: base.shard_id,
            });
        }
        if current.wal_sequence < base.wal_sequence {
            return Err(ChainError::WatermarkBackwards {
                manifest_id: current.manifest_id.clone(),
                base_manifest_id: base.manifest_id.clone(),
            });
        }
        chain.push(base);
        if chain.len() > MAX_CHAIN_LEN {
            return Err(ChainError::TooLong {
                manifest_id: head.manifest_id.clone(),
            });
        }
        current = base;
    }
    chain.reverse();
    Ok(chain)
}

/// The manifests retention must keep so that `newest_id` still installs: its whole chain.
///
/// An error is returned rather than a smaller set, because a set that omits a link is the
/// retention bug this exists to prevent. The caller treats an error as "keep everything".
pub(super) fn chain_to_retain(
    links: &[ChainLink],
    newest_id: &str,
) -> Result<BTreeSet<String>, ChainError> {
    Ok(resolve_chain(links, newest_id)?
        .into_iter()
        .map(|link| link.manifest_id.clone())
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn link(id: &str, base: Option<&str>, wal: u64) -> ChainLink {
        ChainLink {
            manifest_id: id.to_string(),
            shard_id: 1,
            base_manifest_id: base.map(str::to_string),
            wal_sequence: wal,
        }
    }

    fn ids(chain: &[&ChainLink]) -> Vec<String> {
        chain.iter().map(|link| link.manifest_id.clone()).collect()
    }

    #[test]
    fn a_whole_manifest_is_its_own_chain() {
        let links = vec![link("w", None, 10)];
        assert_eq!(ids(&resolve_chain(&links, "w").unwrap()), ["w"]);
    }

    #[test]
    fn a_chain_resolves_whole_first_and_head_last() {
        let links = vec![
            link("d2", Some("d1"), 30),
            link("w", None, 10),
            link("d1", Some("w"), 20),
            link("unrelated", None, 99),
        ];
        assert_eq!(ids(&resolve_chain(&links, "d2").unwrap()), ["w", "d1", "d2"]);
    }

    #[test]
    fn a_missing_link_is_an_error_and_never_a_shorter_chain() {
        // The planted fault for the reader: drop the middle delta and the chain must refuse, because a
        // chain resolved without it would install a shard missing that delta's buckets.
        let links = vec![link("d2", Some("d1"), 30), link("w", None, 10)];
        assert_eq!(
            resolve_chain(&links, "d2").unwrap_err(),
            ChainError::MissingBase {
                manifest_id: "d2".to_string(),
                base_manifest_id: "d1".to_string()
            }
        );
    }

    #[test]
    fn a_cycle_is_refused() {
        let links = vec![link("a", Some("b"), 20), link("b", Some("a"), 10)];
        assert!(matches!(
            resolve_chain(&links, "a").unwrap_err(),
            ChainError::Cycle { .. }
        ));
    }

    #[test]
    fn a_link_from_another_shard_is_refused() {
        let mut other = link("w", None, 10);
        other.shard_id = 2;
        let links = vec![link("d", Some("w"), 20), other];
        assert!(matches!(
            resolve_chain(&links, "d").unwrap_err(),
            ChainError::ShardMismatch { expected: 1, found: 2, .. }
        ));
    }

    #[test]
    fn a_watermark_that_runs_backwards_is_refused() {
        let links = vec![link("d", Some("w"), 5), link("w", None, 10)];
        assert!(matches!(
            resolve_chain(&links, "d").unwrap_err(),
            ChainError::WatermarkBackwards { .. }
        ));
    }

    #[test]
    fn an_unknown_head_is_refused() {
        assert!(matches!(
            resolve_chain(&[], "x").unwrap_err(),
            ChainError::UnknownHead { .. }
        ));
    }

    #[test]
    fn retention_keeps_the_whole_chain_of_the_newest_and_nothing_else() {
        let links = vec![
            link("old", None, 1),
            link("w", None, 10),
            link("d1", Some("w"), 20),
            link("d2", Some("d1"), 30),
        ];
        let kept = chain_to_retain(&links, "d2").unwrap();
        assert_eq!(
            kept.into_iter().collect::<Vec<_>>(),
            ["d1".to_string(), "d2".to_string(), "w".to_string()]
        );
    }

    #[test]
    fn retention_errors_when_the_chain_is_broken_so_the_caller_keeps_everything() {
        let links = vec![link("d2", Some("gone"), 30)];
        assert!(chain_to_retain(&links, "d2").is_err());
    }
}
