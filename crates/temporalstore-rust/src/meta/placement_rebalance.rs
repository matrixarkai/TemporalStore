// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Placement-rule-aware shard rebalancing.
//!
//! Two parts of the metaserver decide where a shard lives, and today they
//! disagree.
//!
//! [`build_shards`] (`meta/meta_partitioning.rs`) builds the topology a client reads.
//! It is placement-aware: it spreads a shard's replicas across distinct
//! locations and distinct hosts, because two replicas sharing a rack or a
//! machine are one fault away from being zero replicas.
//!
//! [`compute_auto_rebalance`] is the part that actually *moves* shards, and it
//! knows none of that. It sees a flat shard-to-owner map and a flat set of live
//! addresses, so it will happily:
//!
//! * evacuate a shard out of the location its table asked for, because a server
//!   in some other location happened to hold fewer shards;
//! * leave a shard sitting in a location its table no longer prefers, because
//!   the owner is live and that is the only thing evacuation checks;
//! * pile every shard of one table onto one node while the *total* shard counts
//!   look perfectly balanced, so losing that single node takes the whole table
//!   down -- which is exactly the outcome replica placement exists to prevent.
//!
//! This module supplies the placement rules the mover is missing:
//!
//! 1. **Location scoping.** A shard is only placed on a server in the location
//!    its table prefers, whenever that location has any live server. A shard
//!    already sitting outside it is moved back
//!    ([`ShardReassignmentReason::LocationViolation`]).
//! 2. **Per-table balancing.** Balance is computed per table rather than over
//!    total shard counts, so each table spreads across the nodes available to it
//!    instead of being allowed to single-home while the global picture looks
//!    even.
//! 3. **A safe gap.** A server sheds load only once it is more than
//!    [`AutoRebalanceOptions::balance_safe_gap`] shards above its domain's fair
//!    share, which stops the planner from chasing a one-shard imbalance and
//!    moving data on every round.
//!
//! Placement decisions are grouped into *balance domains*: shards that share
//! both the same set of eligible servers and (when per-table balancing is on)
//! the same table. Each domain is balanced independently, which is what makes
//! "spread this table across its own rack" expressible at all.
//!
//! Like [`compute_auto_rebalance`], the planner is pure and deterministic --
//! domains are visited in sorted order and every tie breaks on the lowest server
//! address or shard id -- so it is fully unit-testable and produces the same
//! plan on every node.

use std::collections::BTreeSet;

use super::*;

/// Eligible-set key for a shard with no location constraint.
const ANY_LOCATION: &str = "*";

/// A live placement target: an address plus the location it sits in.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PlacementTarget {
    pub server_addr: String,
    /// Location tag, or empty when the server declares none.
    pub location: String,
}

/// What the planner needs to know about one shard beyond its current owner.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardPlacement {
    /// Namespace-qualified table the shard belongs to. Balancing groups by this
    /// so no single table ends up homed on one node.
    pub table_key: String,
    /// The location the shard's table prefers, or empty for "anywhere". Honoured
    /// only while that location still has a live server: a preference is not
    /// allowed to strand a shard.
    pub preferred_location: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit_partition_index: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub placement_set: Vec<String>,
}

/// A balance domain: the shards sharing an eligible server set and (when
/// per-table balancing is on) a table, plus that eligible set.
#[derive(Debug)]
struct BalanceDomain {
    eligible: BTreeSet<String>,
    shards: BTreeSet<ShardId>,
}

/// Everything the passes need, resolved once up front so the planner is plain
/// map lookups rather than repeated placement reasoning.
struct PlacementIndex {
    /// Eligible server set per key (`ANY_LOCATION`, or a location tag).
    eligible_sets: BTreeMap<String, BTreeSet<String>>,
    /// Which eligible set each shard resolves to.
    shard_eligible: BTreeMap<ShardId, String>,
    /// Which table each shard belongs to (empty when unknown).
    shard_table: BTreeMap<ShardId, String>,
    shard_unit: BTreeMap<ShardId, u32>,
}

impl PlacementIndex {
    fn eligible(&self, shard_id: ShardId) -> &BTreeSet<String> {
        let key = self
            .shard_eligible
            .get(&shard_id)
            .map(String::as_str)
            .unwrap_or(ANY_LOCATION);
        self.eligible_sets
            .get(key)
            .expect("every resolved key was inserted")
    }

    fn table(&self, shard_id: ShardId) -> &str {
        self.shard_table
            .get(&shard_id)
            .map(String::as_str)
            .unwrap_or("")
    }
}

/// Working state threaded through the passes: who owns what, and the two load
/// views target selection reads.
struct PlacementState {
    owner: BTreeMap<ShardId, Option<String>>,
    /// Total shards per server.
    load: BTreeMap<String, usize>,
    /// Shards of one table per server, keyed `(table, server)`.
    table_load: BTreeMap<(String, String), usize>,
}

impl PlacementState {
    fn place(&mut self, shard_id: ShardId, table: &str, from: Option<&str>, to: &str) {
        if let Some(from_addr) = from {
            if let Some(count) = self.load.get_mut(from_addr) {
                *count = count.saturating_sub(1);
            }
            if let Some(count) = self
                .table_load
                .get_mut(&(table.to_string(), from_addr.to_string()))
            {
                *count = count.saturating_sub(1);
            }
        }
        *self.load.entry(to.to_string()).or_default() += 1;
        *self
            .table_load
            .entry((table.to_string(), to.to_string()))
            .or_default() += 1;
        self.owner.insert(shard_id, Some(to.to_string()));
    }

    /// Pick the best placement target from `eligible`: fewest shards of this
    /// table first, then fewest shards overall, then the lowest address.
    ///
    /// Ordering on the table count first is what keeps one table from stacking
    /// onto a node that happens to be globally idle -- the same reason replicas
    /// are spread rather than packed.
    fn best_target(&self, eligible: &BTreeSet<String>, table: &str) -> String {
        eligible
            .iter()
            .min_by(|addr_a, addr_b| {
                let table_a = self
                    .table_load
                    .get(&(table.to_string(), (*addr_a).clone()))
                    .copied()
                    .unwrap_or_default();
                let table_b = self
                    .table_load
                    .get(&(table.to_string(), (*addr_b).clone()))
                    .copied()
                    .unwrap_or_default();
                let total_a = self.load.get(*addr_a).copied().unwrap_or_default();
                let total_b = self.load.get(*addr_b).copied().unwrap_or_default();
                table_a
                    .cmp(&table_b)
                    .then_with(|| total_a.cmp(&total_b))
                    .then_with(|| addr_a.cmp(addr_b))
            })
            .cloned()
            .expect("eligible set is non-empty")
    }
}

/// Pure planner: bring `shard_owners` onto `live_servers` while honouring the
/// placement rules in `shard_placement`.
///
/// Runs in three passes, all sharing [`AutoRebalanceOptions::max_moves`]:
/// evacuate shards whose owner is gone, pull back shards sitting outside their
/// table's location, then balance each domain. Shards with no entry in
/// `shard_placement` are unconstrained and share one domain, which is exactly
/// [`compute_auto_rebalance`]'s behaviour -- so a cluster that declares no
/// placement at all plans the same way.
pub fn compute_placement_aware_rebalance(
    shard_owners: &BTreeMap<ShardId, String>,
    shard_placement: &BTreeMap<ShardId, ShardPlacement>,
    live_servers: &[PlacementTarget],
    options: AutoRebalanceOptions,
) -> Vec<ShardReassignment> {
    compute_placement_rebalance(shard_owners, shard_placement, live_servers, options, false, &BTreeMap::new(), &BTreeMap::new())
}

fn compute_placement_rebalance(
    shard_owners: &BTreeMap<ShardId, String>,
    shard_placement: &BTreeMap<ShardId, ShardPlacement>,
    live_servers: &[PlacementTarget],
    options: AutoRebalanceOptions,
    balance_only: bool,
    reported_replicas: &BTreeMap<ShardId, BTreeSet<String>>,
    projected_replicas: &BTreeMap<ShardId, BTreeSet<String>>,
) -> Vec<ShardReassignment> {
    let mut plans = Vec::new();
    if live_servers.is_empty() {
        // Nowhere to place shards; leave the map untouched rather than drop routes.
        return plans;
    }

    let index = build_index(shard_owners, shard_placement, live_servers, options, balance_only);
    let all_servers = index
        .eligible_sets
        .get(ANY_LOCATION)
        .expect("the unconstrained set is always present");

    // Seed the working state from the current map. A shard on a dead owner is
    // recorded as unplaced so it contributes to nobody's load.
    let mut state = PlacementState {
        owner: BTreeMap::new(),
        load: all_servers.iter().map(|addr| (addr.clone(), 0)).collect(),
        table_load: BTreeMap::new(),
    };
    for (shard_id, current) in shard_owners {
        if all_servers.contains(current) {
            *state.load.get_mut(current).expect("seeded") += 1;
            *state
                .table_load
                .entry((index.table(*shard_id).to_string(), current.clone()))
                .or_default() += 1;
            state.owner.insert(*shard_id, Some(current.clone()));
        } else {
            state.owner.insert(*shard_id, None);
        }
    }
    if balance_only && options.balance_load && (!reported_replicas.is_empty() || !projected_replicas.is_empty()) {
        let mut domains = build_domains(&index, &state, options);
        if options.location_scoped {
            add_reported_replica_domains(
                &mut domains, &index, live_servers, reported_replicas, projected_replicas, options,
            );
        }
        return compute_reported_replica_balance(
            shard_owners, reported_replicas, projected_replicas, domains, options,
            shard_placement, live_servers,
        );
    }

    // Pass 1 -- evacuate every shard whose owner is no longer live.
    for (shard_id, current) in shard_owners.iter().filter(|_| !balance_only) {
        if plans.len() >= options.max_moves {
            return plans;
        }
        if all_servers.contains(current) {
            continue;
        }
        let table = index.table(*shard_id).to_string();
        let target = state.best_target(index.eligible(*shard_id), &table);
        state.place(*shard_id, &table, None, &target);
        plans.push(ShardReassignment {
            shard_id: *shard_id,
            from_server: Some(current.clone()),
            to_server: target,
            reason: ShardReassignmentReason::OwnerUnavailable,
        });
    }

    // Pass 2 -- pull back shards whose live owner sits outside their table's
    // location. Evacuation never catches these: the owner is perfectly healthy,
    // it is just in the wrong place.
    if !balance_only && options.location_scoped {
        for (shard_id, current) in shard_owners {
            if plans.len() >= options.max_moves {
                return plans;
            }
            if !all_servers.contains(current) {
                continue; // already handled by pass 1
            }
            let eligible = index.eligible(*shard_id);
            if eligible.contains(current) {
                continue;
            }
            let table = index.table(*shard_id).to_string();
            let target = state.best_target(eligible, &table);
            state.place(*shard_id, &table, Some(current), &target);
            plans.push(ShardReassignment {
                shard_id: *shard_id,
                from_server: Some(current.clone()),
                to_server: target,
                reason: ShardReassignmentReason::LocationViolation,
            });
        }
    }

    // Pass 3 -- balance each domain against its own eligible capacity.
    if options.balance_load {
        let mut table_moves = BTreeMap::new();
        for ((_, table, unit), domain) in build_domains(&index, &state, options) {
            let prior_moves = plans.len();
            let moves_used = table_moves.entry((table, unit)).or_insert(0);
            let max_moves = if balance_only {
                prior_moves.saturating_add(options.max_moves.saturating_sub(*moves_used))
            } else {
                options.max_moves
            };
            if prior_moves >= max_moves {
                if !balance_only {
                    break;
                }
                continue;
            }
            balance_domain(&domain, &index, &mut state, &mut plans, AutoRebalanceOptions { max_moves, ..options });
            *moves_used += plans.len() - prior_moves;
        }
    }

    plans
}

/// Resolve every shard's eligible server set and table once.
fn build_index(
    shard_owners: &BTreeMap<ShardId, String>,
    shard_placement: &BTreeMap<ShardId, ShardPlacement>,
    live_servers: &[PlacementTarget],
    options: AutoRebalanceOptions,
    balance_only: bool,
) -> PlacementIndex {
    let mut eligible_sets: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let all = eligible_sets.entry(ANY_LOCATION.to_string()).or_default();
    for target in live_servers {
        all.insert(target.server_addr.clone());
    }
    // A preference is matched by hierarchical containment rather than string
    // equality, so a table pinned to `dc1` accepts any server beneath it -- with
    // exact matching, only a single rack could ever be named.
    let parsed_targets = live_servers
        .iter()
        .map(|target| (target, Location::parse(&target.location)))
        .collect::<Vec<_>>();
    let mut wanted_locations = BTreeSet::new();
    for placement in shard_placement.values() {
        if !placement.preferred_location.is_empty() {
            wanted_locations.insert(placement.preferred_location.clone());
        }
    }
    for wanted in wanted_locations {
        let pattern = Location::parse(&wanted);
        let matching = parsed_targets
            .iter()
            .filter(|(_, location)| location.belongs_to(&pattern))
            .map(|(target, _)| target.server_addr.clone())
            .collect::<BTreeSet<_>>();
        eligible_sets.insert(wanted, matching);
    }

    let mut shard_eligible = BTreeMap::new();
    let mut shard_table = BTreeMap::new();
    let mut shard_unit = BTreeMap::new();
    for shard_id in shard_owners.keys() {
        let placement = shard_placement.get(shard_id);
        if let Some(placement) = placement {
            shard_table.insert(*shard_id, placement.table_key.clone());
            if let Some(unit) = placement.unit_partition_index {
                shard_unit.insert(*shard_id, unit);
            }
        }
        // A distributed balance round waits for capacity in the requested
        // location. Owner recovery can still fall back to the full server set.
        let key = match placement {
            Some(placement)
                if options.location_scoped
                    && !placement.preferred_location.is_empty()
                    && (balance_only || eligible_sets
                        .get(&placement.preferred_location)
                        .is_some_and(|servers| !servers.is_empty())) =>
            {
                placement.preferred_location.clone()
            }
            _ => ANY_LOCATION.to_string(),
        };
        shard_eligible.insert(*shard_id, key);
    }

    PlacementIndex {
        eligible_sets,
        shard_eligible,
        shard_table,
        shard_unit,
    }
}

/// Group the shards into balance domains, keyed for deterministic iteration.
/// The eligible set is part of the key: two tables pinned to different racks
/// must never be balanced against each other.
fn build_domains(
    index: &PlacementIndex,
    state: &PlacementState,
    options: AutoRebalanceOptions,
) -> BTreeMap<(String, String, Option<u32>), BalanceDomain> {
    let mut domains = BTreeMap::new();
    for shard_id in state.owner.keys() {
        let eligible_key = index
            .shard_eligible
            .get(shard_id)
            .cloned()
            .unwrap_or_else(|| ANY_LOCATION.to_string());
        let table_key = if options.per_table_balance {
            index.table(*shard_id).to_string()
        } else {
            String::new()
        };
        domains
            .entry((eligible_key, table_key, index.shard_unit.get(shard_id).copied()))
            .or_insert_with(|| BalanceDomain {
                eligible: index.eligible(*shard_id).clone(),
                shards: BTreeSet::new(),
            })
            .shards
            .insert(*shard_id);
    }
    domains
}

// Each confirmed voter can balance within its own failure domain. Use the
// depth of the configured preference so an availability-zone preference does
// not accidentally split secondary capacity into rack-sized domains.
fn add_reported_replica_domains(
    domains: &mut BTreeMap<(String, String, Option<u32>), BalanceDomain>,
    index: &PlacementIndex,
    live_servers: &[PlacementTarget],
    reports: &BTreeMap<ShardId, BTreeSet<String>>,
    projected_replicas: &BTreeMap<ShardId, BTreeSet<String>>,
    options: AutoRebalanceOptions,
) {
    let locations = live_servers.iter()
        .map(|server| (server.server_addr.as_str(), Location::parse(&server.location)))
        .collect::<BTreeMap<_, _>>();
    for (&shard, preference) in &index.shard_eligible {
        // Secondary domains must honor the same capacity gate as the primary.
        // Otherwise a missing preferred location reopens moves via an old voter.
        if preference == ANY_LOCATION || index.eligible(shard).is_empty() {
            continue;
        }
        let preferred_location = Location::parse(preference);
        let table = if options.per_table_balance { index.table(shard) } else { "" };
        let replicas = projected_replicas.get(&shard).or_else(|| reports.get(&shard));
        for server in replicas.into_iter().flatten() {
            let Some(location) = locations.get(server.as_str()) else {
                continue;
            };
            if location.depth() < preferred_location.depth() || location.belongs_to(&preferred_location) {
                continue;
            }
            let location = location.ancestor(preferred_location.depth());
            domains.entry((location.to_path(), table.to_owned(), index.shard_unit.get(&shard).copied()))
                .or_insert_with(|| BalanceDomain {
                    eligible: locations.iter()
                        .filter(|(_, live_location)| live_location.belongs_to(&location))
                        .map(|(&server, _)| server.to_owned())
                        .collect(),
                    shards: BTreeSet::new(),
                })
                .shards.insert(shard);
        }
    }
}

/// Move shards off the busiest servers in one domain until nobody sits more than
/// `balance_safe_gap` above the domain's fair share. Each move strictly reduces
/// the spread, so this terminates.
fn compute_reported_replica_balance(
    owners: &BTreeMap<ShardId, String>,
    reports: &BTreeMap<ShardId, BTreeSet<String>>,
    projected_replicas: &BTreeMap<ShardId, BTreeSet<String>>,
    domains: BTreeMap<(String, String, Option<u32>), BalanceDomain>,
    options: AutoRebalanceOptions,
    placements: &BTreeMap<ShardId, ShardPlacement>,
    live_servers: &[PlacementTarget],
) -> Vec<ShardReassignment> {
    let mut plans = Vec::new();
    let mut table_moves = BTreeMap::new();
    let mut scheduled = BTreeSet::new();
    let locations = if placements.values().any(|placement| !placement.placement_set.is_empty()) {
        live_servers.iter().map(|server| (server.server_addr.as_str(), Location::parse(&server.location))).collect()
    } else {
        BTreeMap::new()
    };
    for ((_, table, unit), domain) in domains {
        let moves_used = table_moves.entry((table, unit)).or_insert(0);
        if *moves_used >= options.max_moves {
            continue;
        }
        let mut shards_by_server: BTreeMap<&str, BTreeSet<ShardId>> = domain.eligible.iter()
            .map(|address| (address.as_str(), BTreeSet::new()))
            .collect();
        if shards_by_server.is_empty() {
            continue;
        }
        for shard in domain.shards {
            let reported = projected_replicas.get(&shard).or_else(|| reports.get(&shard));
            let locations = reported.into_iter().flatten().chain(
                owners.get(&shard).filter(|_| reported.is_none()),
            );
            for address in locations {
                if let Some(shards) = shards_by_server.get_mut(address.as_str()) {
                    shards.insert(shard);
                }
            }
        }
        let target_hosts = options.distinct_replica_hosts.then(|| {
            domain.eligible.iter()
                .map(|address| (address.as_str(), server_host(address)))
                .collect::<BTreeMap<_, _>>()
        });
        let count: usize = shards_by_server.values().map(BTreeSet::len).sum();
        let safe_line = count.div_ceil(shards_by_server.len()).saturating_add(options.balance_safe_gap);
        let mut projected_load = shards_by_server.iter().map(|(&addr, shards)| (addr, shards.len()))
            .collect::<BTreeMap<_, _>>();
        for (&source, shards) in &shards_by_server {
            for &shard in shards.iter().rev() {
                if *moves_used >= options.max_moves || projected_load[source] <= safe_line {
                    break;
                }
                if scheduled.contains(&shard) || projected_replicas.contains_key(&shard) {
                    continue;
                }
                let sibling_hosts = target_hosts.as_ref().map(|_| {
                    reports.get(&shard).into_iter().flatten()
                        .filter(|address| address.as_str() != source)
                        .map(|address| server_host(address))
                        .collect::<BTreeSet<_>>()
                });
                let slots = placements.get(&shard)
                    .map(|placement| placement.placement_set.iter().map(|slot| Location::parse(slot)).collect::<Vec<_>>())
                    .unwrap_or_default();
                let Some((&target, _)) = projected_load.iter()
                    .filter(|(target, load)| {
                        **load < safe_line
                            && !shards_by_server[**target].contains(&shard)
                            && target_hosts.as_ref().zip(sibling_hosts.as_ref())
                                .is_none_or(|(hosts, siblings)| !siblings.contains(&hosts[**target]))
                            && (slots.is_empty() || replacement_matches_placement(
                                &slots, reports.get(&shard), source, target, &locations,
                            ))
                    })
                    .min_by_key(|(&addr, &load)| (load, addr))
                else {
                    continue;
                };
                scheduled.insert(shard);
                *moves_used += 1;
                *projected_load.get_mut(source).expect("source in domain") -= 1;
                *projected_load.get_mut(target).expect("target in domain") += 1;
                plans.push(ShardReassignment {
                    shard_id: shard,
                    from_server: Some(source.to_string()),
                    to_server: target.to_string(),
                    reason: ShardReassignmentReason::Rebalance,
                });
            }
        }
    }
    plans
}

fn replacement_matches_placement(
    slots: &[Location],
    reported: Option<&BTreeSet<String>>,
    source: &str,
    target: &str,
    locations: &BTreeMap<&str, Location>,
) -> bool {
    let Some(reported) = reported else { return false };
    if reported.len() != slots.len() || !reported.contains(source) || reported.contains(target) {
        return false;
    }
    let Some(voters) = reported.iter().map(String::as_str)
        .filter(|address| *address != source).chain(std::iter::once(target))
        .map(|address| locations.get(address)).collect::<Option<Vec<_>>>()
    else { return false };
    let candidates = slots.iter().map(|slot| {
        voters.iter().enumerate().filter_map(|(index, voter)| voter.belongs_to(slot).then_some(index)).collect()
    }).collect::<Vec<_>>();
    assign_placement_domains(&candidates).is_some()
}

fn balance_domain(
    domain: &BalanceDomain,
    index: &PlacementIndex,
    state: &mut PlacementState,
    plans: &mut Vec<ShardReassignment>,
    options: AutoRebalanceOptions,
) {
    if domain.eligible.is_empty() {
        return;
    }
    // Domain-local counts: only this domain's shards, only on its servers.
    let mut counts: BTreeMap<String, usize> = domain
        .eligible
        .iter()
        .map(|addr| (addr.clone(), 0))
        .collect();
    let mut placed = 0_usize;
    for shard_id in &domain.shards {
        if let Some(Some(addr)) = state.owner.get(shard_id) {
            if let Some(count) = counts.get_mut(addr) {
                *count += 1;
                placed += 1;
            }
        }
    }
    if placed == 0 {
        return;
    }
    // Ceiling share: with 5 shards over 2 servers the fair share is 3, not 2, so
    // a server holding 3 is not treated as overloaded.
    let fair_share = placed.div_ceil(domain.eligible.len());
    let safe_line = fair_share + options.balance_safe_gap;

    while plans.len() < options.max_moves {
        let Some((busy_addr, busy_count)) = counts
            .iter()
            .max_by(|(addr_a, count_a), (addr_b, count_b)| {
                count_a.cmp(count_b).then_with(|| addr_b.cmp(addr_a))
            })
            .map(|(addr, count)| (addr.clone(), *count))
        else {
            return;
        };
        if busy_count <= safe_line {
            return; // nobody is above their fair share plus the gap
        }
        let Some((idle_addr, idle_count)) = counts
            .iter()
            .min_by(|(addr_a, count_a), (addr_b, count_b)| {
                count_a.cmp(count_b).then_with(|| addr_a.cmp(addr_b))
            })
            .map(|(addr, count)| (addr.clone(), *count))
        else {
            return;
        };
        if busy_count <= idle_count + 1 {
            return; // moving would only invert the imbalance
        }
        // Highest shard id on the busy server, for a deterministic choice.
        let Some(shard_id) = domain
            .shards
            .iter()
            .filter(|shard_id| {
                state.owner.get(*shard_id).and_then(|addr| addr.as_deref())
                    == Some(busy_addr.as_str())
            })
            .max()
            .copied()
        else {
            return;
        };

        let table = index.table(shard_id).to_string();
        state.place(shard_id, &table, Some(&busy_addr), &idle_addr);
        *counts.get_mut(&busy_addr).expect("busy is in domain") -= 1;
        *counts.get_mut(&idle_addr).expect("idle is in domain") += 1;
        plans.push(ShardReassignment {
            shard_id,
            from_server: Some(busy_addr),
            to_server: idle_addr,
            reason: ShardReassignmentReason::Rebalance,
        });
    }
}

/// A data node that has been silent for `gone_after_ms` and was frozen or dropped for it.
fn server_is_gone(server: &ServerMetaInfo, gone_after_ms: u64, now_ms: u64) -> bool {
    server.state != MetaEntityState::Normal
        && server.node_id != 0
        && now_ms.saturating_sub(server.last_heartbeat_ms) >= gone_after_ms
}

fn eligible_for_raft_rebalance(server: &ServerMetaInfo) -> bool {
    server.state == MetaEntityState::Normal && server.node_id != 0 && !server.reboot_detected
}

impl SingleNodeMeta {
    /// Live placement targets: Normal-state servers with the location they
    /// declared at registration.
    pub fn placement_targets(&self) -> Vec<PlacementTarget> {
        let state = self.inner.read().expect("meta lock poisoned");
        Self::placement_targets_from_state(&state, false)
    }

    fn placement_targets_from_state(state: &MetaState, raft_only: bool) -> Vec<PlacementTarget> {
        let mut targets = state
            .servers
            .values()
            .filter(|server| {
                if raft_only {
                    eligible_for_raft_rebalance(server)
                } else {
                    server.state == MetaEntityState::Normal
                }
            })
            .map(|server| PlacementTarget {
                server_addr: server.server_addr.clone(),
                location: server.location.clone(),
            })
            .collect::<Vec<_>>();
        targets.sort();
        targets
    }

    /// Placement constraints for every registered shard, derived from the table
    /// that owns it. Only normal tables contribute placement constraints.
    pub fn shard_placements(&self) -> BTreeMap<ShardId, ShardPlacement> {
        let state = self.inner.read().expect("meta lock poisoned");
        Self::shard_placements_from_state(&state)
    }

    fn shard_placements_from_state(state: &MetaState) -> BTreeMap<ShardId, ShardPlacement> {
        shard_owning_tables(state)
            .into_iter()
            .filter_map(|(shard_id, table)| {
                if table.info.state != MetaEntityState::Normal {
                    return None;
                }
                // The shard's own pin wins over the table's, and an empty pin
                // means it has none -- which is what every shard means until
                // somebody says otherwise.
                let pinned = state
                    .shards
                    .get(&shard_id)
                    .map(|location| location.preferred_location.clone())
                    .unwrap_or_default();
                let group = crate::partition_id::PartitionId::from_raw(shard_id);
                let unit = super::table_ops::placement_unit_for_group(table, group);
                let preferred_location = if pinned.is_empty() {
                    unit.map_or(&table.info.serving_options.preferred_location, |unit| &unit.primary_preference).clone()
                } else {
                    pinned
                };
                Some((
                    shard_id,
                    ShardPlacement {
                        table_key: table_key(&table.info.namespace, &table.info.table_name),
                        preferred_location,
                        unit_partition_index: unit.map(|_| group.partition_index()),
                        placement_set: unit.map(|unit| unit.placement_set.clone()).unwrap_or_default(),
                    },
                ))
            })
            .collect()
    }

    /// Compute the placement-aware rebalance plan for the current membership.
    /// This is the placement-rule-honouring counterpart to
    /// [`Self::plan_auto_rebalance_with_options`].
    pub fn plan_placement_aware_rebalance(
        &self,
        options: AutoRebalanceOptions,
    ) -> Vec<ShardReassignment> {
        self.plan_placement_rebalance(options, false, &BTreeMap::new())
    }

    pub(crate) fn plan_raft_placement_rebalance(
        &self,
        options: AutoRebalanceOptions,
        projected_replicas: &BTreeMap<ShardId, BTreeSet<String>>,
    ) -> Vec<ShardReassignment> {
        self.plan_placement_rebalance(options, true, projected_replicas)
    }

    /// Moves that take over from a data node gone for `gone_after_ms`, at most one per shard.
    /// A shard is repaired only while a majority of its copies still report it, so that the
    /// new copy is admitted by the survivors. Zero turns this off.
    pub(crate) fn plan_raft_dead_replacements(
        &self,
        gone_after_ms: u64,
        now_ms: u64,
        options: AutoRebalanceOptions,
        projected_replicas: &BTreeMap<ShardId, BTreeSet<String>>,
    ) -> Vec<ShardReassignment> {
        let mut plans: Vec<ShardReassignment> = Vec::new();
        if gone_after_ms == 0 {
            return plans;
        }
        let state = self.inner.read().expect("meta lock poisoned");
        let voted = |shard: &&ServerShardServingState| {
            shard.loaded && shard.raft_role.is_some_and(|role| !role.is_learner)
        };
        let mut held = BTreeMap::<ShardId, BTreeSet<&str>>::new();
        let mut load = BTreeMap::<&str, usize>::new();
        let mut locations = BTreeMap::<&str, Location>::new();
        for (addr, server) in &state.servers {
            locations.insert(addr.as_str(), Location::parse(&server.location));
            if !eligible_for_raft_rebalance(server) {
                continue;
            }
            *load.entry(addr.as_str()).or_default() += 0;
            for shard in server.shard_states.iter().filter(voted) {
                held.entry(shard.shard_id).or_default().insert(addr.as_str());
                *load.entry(addr.as_str()).or_default() += 1;
            }
        }
        let owners = shard_owning_tables(&state);
        let placements = Self::shard_placements_from_state(&state);
        for (dead, server) in state.servers.iter().filter(|(_, server)| {
            server_is_gone(server, gone_after_ms, now_ms)
        }) {
            for shard_id in server.shard_states.iter().filter(voted).map(|shard| shard.shard_id) {
                if plans.len() >= options.max_moves {
                    return plans;
                }
                if projected_replicas.contains_key(&shard_id)
                    || plans.iter().any(|plan| plan.shard_id == shard_id)
                {
                    continue;
                }
                let Some(table) = owners.get(&shard_id)
                    .filter(|table| table.info.state == MetaEntityState::Normal)
                else {
                    continue;
                };
                let copies = table.info.replica_count as usize;
                let Some(survivors) = held.get(&shard_id)
                    .filter(|survivors| survivors.len() > copies / 2 && survivors.len() < copies)
                else {
                    continue;
                };
                let placement = placements.get(&shard_id);
                let preferred = placement
                    .map(|placement| placement.preferred_location.as_str())
                    .filter(|wanted| !wanted.is_empty())
                    .map(Location::parse)
                    // Only keep a preference the dead copy was meeting.
                    .filter(|wanted| locations[dead.as_str()].belongs_to(wanted));
                let slots = placement
                    .map(|placement| placement.placement_set.iter().map(|slot| Location::parse(slot)).collect::<Vec<_>>())
                    .unwrap_or_default();
                let mut reported = survivors.iter().map(|addr| addr.to_string()).collect::<BTreeSet<_>>();
                reported.insert(dead.clone());
                let hosts = survivors.iter().map(|addr| server_host(addr)).collect::<BTreeSet<_>>();
                let Some((&target, _)) = load.iter()
                    .filter(|(target, _)| {
                        let target: &str = target;
                        !survivors.contains(target)
                            && (!options.distinct_replica_hosts || !hosts.contains(&server_host(target)))
                            && preferred.as_ref().is_none_or(|wanted| locations[target].belongs_to(wanted))
                            && (slots.is_empty() || replacement_matches_placement(
                                &slots, Some(&reported), dead, target, &locations,
                            ))
                    })
                    .min_by_key(|(&addr, &count)| (count, addr))
                else {
                    continue;
                };
                *load.get_mut(target).expect("chosen from load") += 1;
                plans.push(ShardReassignment {
                    shard_id,
                    from_server: Some(dead.clone()),
                    to_server: target.to_string(),
                    reason: ShardReassignmentReason::OwnerUnavailable,
                });
            }
        }
        plans
    }

    pub(crate) fn rebalance_server_addresses(&self) -> BTreeMap<String, u64> {
        let state = self.inner.read().expect("meta lock poisoned");
        state.servers.values().filter(|server| eligible_for_raft_rebalance(server))
            .map(|server| (server.server_addr.clone(), server.node_id)).collect()
    }

    fn plan_placement_rebalance(
        &self,
        options: AutoRebalanceOptions,
        balance_only: bool,
        projected_replicas: &BTreeMap<ShardId, BTreeSet<String>>,
    ) -> Vec<ShardReassignment> {
        // This planner drops the lock before planning, so it needs names of
        // its own. Copied here, while the lock is still held and the names are
        // still there to copy.
        let (shard_owners, shard_placement, live_servers, reports) = {
            let state = self.inner.read().expect("meta lock poisoned");
            let owners = rebalance_shard_owners(&state)
                .into_iter()
                .map(|(shard_id, owner)| (shard_id, owner.to_string()))
                .collect::<BTreeMap<_, _>>();
            let mut reports = BTreeMap::<ShardId, BTreeSet<String>>::new();
            if balance_only {
                for server in state.servers.values().filter(|server| eligible_for_raft_rebalance(server)) {
                    for shard in server.shard_states.iter().filter(|shard| {
                        shard.loaded && shard.raft_role.is_some_and(|role| !role.is_learner)
                    }) {
                        if owners.contains_key(&shard.shard_id) {
                            reports.entry(shard.shard_id).or_default().insert(server.server_addr.clone());
                        }
                    }
                }
            }
            (
                owners,
                Self::shard_placements_from_state(&state),
                Self::placement_targets_from_state(&state, balance_only),
                reports,
            )
        };
        compute_placement_rebalance(&shard_owners, &shard_placement, &live_servers, options, balance_only, &reports, projected_replicas)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owners(pairs: &[(ShardId, &str)]) -> BTreeMap<ShardId, String> {
        pairs
            .iter()
            .map(|(shard_id, addr)| (*shard_id, (*addr).to_string()))
            .collect()
    }

    fn targets(pairs: &[(&str, &str)]) -> Vec<PlacementTarget> {
        pairs
            .iter()
            .map(|(addr, location)| PlacementTarget {
                server_addr: (*addr).to_string(),
                location: (*location).to_string(),
            })
            .collect()
    }

    #[test]
    fn raft_balance_candidates_have_independent_table_budgets() {
        let shard_owners = owners(&[
            (1, "offline"),
            (2, "a"), (3, "a"), (4, "a"),
            (5, "a"), (6, "a"), (7, "a"),
        ]);
        let placements = placement(&[
            (1, "one", ""),
            (2, "one", ""), (3, "one", ""), (4, "one", ""),
            (5, "two", ""), (6, "two", ""), (7, "two", ""),
        ]);
        let live = targets(&[("a", ""), ("b", "")]);
        let options = AutoRebalanceOptions { max_moves: 1, ..Default::default() };

        let general = compute_placement_aware_rebalance(&shard_owners, &placements, &live, options);
        assert_eq!(general[0].reason, ShardReassignmentReason::OwnerUnavailable);
        let balance = compute_placement_rebalance(&shard_owners, &placements, &live, options, true, &BTreeMap::new(), &BTreeMap::new());
        assert_eq!(balance.len(), 2);
        assert_eq!(balance.iter().map(|plan| plan.shard_id).collect::<Vec<_>>(), [4, 7]);
        assert!(balance.iter().all(|plan| plan.reason == ShardReassignmentReason::Rebalance));
    }

    #[test]
    fn unit_replacements_preserve_all_slots_even_when_locations_overlap() {
        let slots = [Location::parse("dc"), Location::parse("dc/east")];
        let reports = BTreeSet::from(["source".into(), "sibling".into()]);
        let locations = BTreeMap::from([
            ("source", Location::parse("dc/east/r1")),
            ("good", Location::parse("dc/east/r2")),
            ("bad", Location::parse("dc/west/r1")),
            ("sibling", Location::parse("dc/west/r2")),
        ]);
        assert!(replacement_matches_placement(&slots, Some(&reports), "source", "good", &locations));
        assert!(!replacement_matches_placement(&slots, Some(&reports), "source", "bad", &locations));
        assert!(!replacement_matches_placement(&slots, None, "source", "good", &locations));
    }

    #[test]
    fn raft_balance_gives_each_unit_of_a_table_its_own_budget() {
        let owners = owners(&[(1, "a"), (2, "a"), (3, "a"), (4, "a")]);
        let placements = (1..=4).map(|shard| {
            (shard, ShardPlacement {
                table_key: "same-table".into(),
                preferred_location: "east".into(),
                unit_partition_index: Some(if shard <= 2 { 0 } else { 3 }),
                placement_set: Vec::new(),
            })
        }).collect();
        let live = targets(&[("a", "east"), ("b", "east")]);
        let reports = owners.iter()
            .map(|(&id, addr)| (id, BTreeSet::from([addr.clone()])))
            .collect();
        let options = AutoRebalanceOptions { max_moves: 1, ..Default::default() };
        let plans = compute_placement_rebalance(
            &owners, &placements, &live, options, true, &reports, &BTreeMap::new(),
        );
        assert_eq!(plans.iter().map(|plan| plan.shard_id).collect::<Vec<_>>(), [2, 4]);
    }

    #[test]
    fn raft_balance_shares_a_table_budget_across_locations() {
        let owners = owners(&[(1, "a"), (2, "a"), (3, "c"), (4, "c"), (5, "c"), (6, "c")]);
        let placements = placement(&[
            (1, "one", "east"), (2, "one", "east"),
            (3, "one", "west"), (4, "one", "west"),
            (5, "two", "west"), (6, "two", "west"),
        ]);
        let live = targets(&[("a", "east"), ("b", "east"), ("c", "west"), ("d", "west")]);
        let reports = owners.iter()
            .map(|(&id, addr)| (id, BTreeSet::from([addr.clone()])))
            .collect();
        let options = AutoRebalanceOptions { max_moves: 1, ..Default::default() };
        for reports in [&BTreeMap::new(), &reports] {
            let plans = compute_placement_rebalance(
                &owners, &placements, &live, options, true, reports, &BTreeMap::new(),
            );
            assert_eq!(
                plans.iter().map(|plan| plan.shard_id).collect::<Vec<_>>(),
                [2, 6],
            );
        }
    }

    #[test]
    fn raft_balance_can_move_a_reported_follower_to_an_unoccupied_server() {
        let owners = owners(&[(1, "c"), (2, "c"), (3, "c")]);
        let placements = placement(&[(1, "table", ""), (2, "table", ""), (3, "table", "")]);
        let live = targets(&[("a", ""), ("b", ""), ("c", ""), ("d", "")]);
        let reports = [1, 2, 3].into_iter()
            .map(|id| (id, BTreeSet::from(["a".to_string(), "b".to_string()])))
            .collect();
        let options = AutoRebalanceOptions { max_moves: 1, ..Default::default() };
        let plans = compute_placement_rebalance(&owners, &placements, &live, options, true, &reports, &BTreeMap::new());
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].shard_id, 3);
        assert_eq!(plans[0].from_server.as_deref(), Some("a"));
        assert_eq!(plans[0].to_server, "c");
    }

    #[test]
    fn raft_balance_keeps_primary_preference_when_moving_secondary_replicas() {
        let owners = owners(&[(1, "primary"), (2, "primary"), (3, "primary")]);
        let placements = placement(&[(1, "table", "dc/east"), (2, "table", "dc/east"), (3, "table", "dc/east")]);
        let live = targets(&[
            ("primary", "dc/east/rack1"),
            ("secondary", "dc/west/rack1"),
            ("spare", "dc/west/rack2"),
            ("unassigned", "dc/north/rack1"),
            ("other", "dc/south/rack1"),
        ]);
        let reports = [1, 2, 3].into_iter()
            .map(|id| (id, BTreeSet::from(["primary".to_owned(), "secondary".to_owned(), "other".to_owned()])))
            .collect();
        let plans = compute_placement_rebalance(
            &owners, &placements, &live, AutoRebalanceOptions::default(), true,
            &reports, &BTreeMap::new(),
        );
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].from_server.as_deref(), Some("secondary"));
        assert_eq!(plans[0].to_server, "spare");
    }

    #[test]
    fn raft_balance_avoids_hosts_with_a_retained_replica() {
        let source = "10.0.0.1:5000";
        let sibling = "10.0.0.2:5000";
        let same_host = "10.0.0.2:5001";
        let different_host = "10.0.0.3:5000";
        let owners = owners(&[(1, source), (2, source), (3, source)]);
        let placements = placement(&[(1, "orders", ""), (2, "orders", ""), (3, "orders", "")]);
        let live = targets(&[(source, ""), (sibling, ""), (same_host, ""), (different_host, "")]);
        let reports = [1, 2, 3].into_iter()
            .map(|id| (id, BTreeSet::from([source.to_owned(), sibling.to_owned()])))
            .collect();
        for (distinct_replica_hosts, expected) in [(true, different_host), (false, same_host)] {
            let options = AutoRebalanceOptions {
                max_moves: 1,
                distinct_replica_hosts,
                ..Default::default()
            };
            let plans = compute_placement_rebalance(
                &owners, &placements, &live, options, true, &reports, &BTreeMap::new(),
            );
            assert_eq!(plans.len(), 1);
            assert_eq!(plans[0].from_server.as_deref(), Some(source));
            assert_eq!(plans[0].to_server, expected);
        }
    }

    /// Three copies of shard 1 on `a`, `b` and `c`, a spare `d`, and `a` silent and frozen.
    fn cluster_with_a_silent_node(reporting: &[&str]) -> SingleNodeMeta {
        let meta = SingleNodeMeta::default();
        let address = |name: &str| format!("{name}:1");
        for (node, name) in ["a", "b", "c", "d"].iter().enumerate() {
            assert!(meta.register_server(serde_json::from_value(serde_json::json!({
                "server_addr": address(name), "node_id": node as u64 + 1,
            })).unwrap()).status.ok);
        }
        assert!(meta.add_namespace(serde_json::from_value(serde_json::json!({"namespace": "n"})).unwrap()).status.ok);
        assert!(meta.add_table(serde_json::from_value(serde_json::json!({
            "namespace": "n", "table_name": "t", "first_shard_id": 1, "shard_count": 1, "replica_count": 3,
        })).unwrap()).status.ok);
        assert!(meta.register_shard(serde_json::from_value(serde_json::json!({
            "shard_id": 1, "server_addr": address("b"),
        })).unwrap()).status.ok);
        {
            let mut state = meta.inner.write().expect("meta lock poisoned");
            for name in reporting {
                let server = state.servers.get_mut(&address(name)).unwrap();
                server.shard_states = vec![ServerShardServingState {
                    shard_id: 1,
                    loaded: true,
                    raft_role: Some(DataRaftShardRole { term: 1, is_leader: false, is_learner: false }),
                    ..Default::default()
                }];
            }
            let silent = state.servers.get_mut("a:1").unwrap();
            silent.state = MetaEntityState::Frozen;
            silent.last_heartbeat_ms = 1_000;
        }
        meta
    }

    fn replacements(meta: &SingleNodeMeta, gone_after_ms: u64, now_ms: u64) -> Vec<ShardReassignment> {
        meta.plan_raft_dead_replacements(
            gone_after_ms, now_ms, AutoRebalanceOptions::default(), &BTreeMap::new(),
        )
    }

    #[test]
    fn a_copy_on_a_silent_node_moves_to_the_spare() {
        let meta = cluster_with_a_silent_node(&["a", "b", "c"]);
        let plans = replacements(&meta, 5_000, 10_000);
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].from_server.as_deref(), Some("a:1"));
        assert_eq!(plans[0].to_server, "d:1");
    }

    #[test]
    fn nothing_moves_early_when_off_or_without_a_majority() {
        let meta = cluster_with_a_silent_node(&["a", "b", "c"]);
        assert!(replacements(&meta, 5_000, 5_999).is_empty(), "not silent for long enough");
        assert!(replacements(&meta, 0, 10_000).is_empty(), "off");
        let meta = cluster_with_a_silent_node(&["a", "b"]);
        assert!(replacements(&meta, 5_000, 10_000).is_empty(), "one survivor of three");
    }

    /// Every shard `ids` belongs to `table`, pinned to `location` ("" = anywhere).
    fn placement(entries: &[(ShardId, &str, &str)]) -> BTreeMap<ShardId, ShardPlacement> {
        entries
            .iter()
            .map(|(shard_id, table, location)| {
                (
                    *shard_id,
                    ShardPlacement {
                        table_key: (*table).to_string(),
                        preferred_location: (*location).to_string(),
                        unit_partition_index: None,
                        placement_set: Vec::new(),
                    },
                )
            })
            .collect()
    }

    fn moves(plans: &[ShardReassignment]) -> Vec<(ShardId, &str, ShardReassignmentReason)> {
        plans
            .iter()
            .map(|plan| (plan.shard_id, plan.to_server.as_str(), plan.reason))
            .collect()
    }

    #[test]
    fn evacuation_stays_inside_the_tables_location() {
        // The idlest server in the cluster is in the wrong rack. Placement-blind
        // planning would evacuate onto it and silently break the table's
        // location contract; here the shard lands on its own rack instead.
        let plans = compute_placement_aware_rebalance(
            &owners(&[(1, "dead"), (2, "a1"), (3, "a1")]),
            &placement(&[
                (1, "ns.orders", "rack-a"),
                (2, "ns.orders", "rack-a"),
                (3, "ns.orders", "rack-a"),
            ]),
            &targets(&[("a1", "rack-a"), ("a2", "rack-a"), ("b1", "rack-b")]),
            AutoRebalanceOptions {
                balance_load: false,
                ..AutoRebalanceOptions::default()
            },
        );
        assert_eq!(
            moves(&plans),
            vec![(1, "a2", ShardReassignmentReason::OwnerUnavailable)]
        );
    }

    #[test]
    fn a_preference_can_name_a_whole_datacenter() {
        // With exact string matching this is impossible to express: a table
        // could only ever be pinned to one rack. Any server beneath dc1 now
        // qualifies, and one outside it does not.
        let plans = compute_placement_aware_rebalance(
            &owners(&[(1, "dead")]),
            &placement(&[(1, "ns.orders", "us-east/dc1")]),
            &targets(&[
                ("a1", "us-east/dc1/az1/rack1"),
                ("a2", "us-east/dc1/az2/rack9"),
                ("b1", "us-east/dc2/az1/rack1"),
            ]),
            AutoRebalanceOptions {
                balance_load: false,
                ..AutoRebalanceOptions::default()
            },
        );
        assert_eq!(plans.len(), 1);
        assert!(
            plans[0].to_server == "a1" || plans[0].to_server == "a2",
            "must land inside dc1, got {}",
            plans[0].to_server
        );
    }

    #[test]
    fn a_shard_outside_its_preferred_datacenter_is_pulled_back_into_it() {
        let plans = compute_placement_aware_rebalance(
            &owners(&[(1, "b1")]),
            &placement(&[(1, "ns.orders", "us-east/dc1")]),
            &targets(&[
                ("a1", "us-east/dc1/az1/rack1"),
                ("b1", "us-east/dc2/az1/rack1"),
            ]),
            AutoRebalanceOptions {
                balance_load: false,
                ..AutoRebalanceOptions::default()
            },
        );
        assert_eq!(
            moves(&plans),
            vec![(1, "a1", ShardReassignmentReason::LocationViolation)]
        );
    }

    #[test]
    fn a_deeper_preference_still_pins_to_one_rack() {
        // The narrow case keeps working: naming every level pins exactly.
        let plans = compute_placement_aware_rebalance(
            &owners(&[(1, "dead")]),
            &placement(&[(1, "ns.orders", "us-east/dc1/az2/rack9")]),
            &targets(&[
                ("a1", "us-east/dc1/az1/rack1"),
                ("a2", "us-east/dc1/az2/rack9"),
            ]),
            AutoRebalanceOptions {
                balance_load: false,
                ..AutoRebalanceOptions::default()
            },
        );
        assert_eq!(
            moves(&plans),
            vec![(1, "a2", ShardReassignmentReason::OwnerUnavailable)]
        );
    }

    #[test]
    fn a_preference_no_live_server_matches_falls_back_to_anywhere() {
        // Same guard as before, now evaluated hierarchically: dc9 is empty, so
        // the shard is placed rather than stranded.
        let plans = compute_placement_aware_rebalance(
            &owners(&[(1, "dead")]),
            &placement(&[(1, "ns.orders", "us-east/dc9")]),
            &targets(&[("a1", "us-east/dc1/az1/rack1")]),
            AutoRebalanceOptions::default(),
        );
        assert_eq!(
            moves(&plans),
            vec![(1, "a1", ShardReassignmentReason::OwnerUnavailable)]
        );
    }

    #[test]
    fn a_shard_on_a_live_server_in_the_wrong_location_is_pulled_back() {
        // Evacuation cannot catch this: the owner is perfectly healthy, it is
        // just in a location the table no longer prefers.
        let plans = compute_placement_aware_rebalance(
            &owners(&[(1, "b1")]),
            &placement(&[(1, "ns.orders", "rack-a")]),
            &targets(&[("a1", "rack-a"), ("b1", "rack-b")]),
            AutoRebalanceOptions {
                balance_load: false,
                ..AutoRebalanceOptions::default()
            },
        );
        assert_eq!(
            moves(&plans),
            vec![(1, "a1", ShardReassignmentReason::LocationViolation)]
        );
        assert_eq!(plans[0].from_server.as_deref(), Some("b1"));
    }

    #[test]
    fn a_preference_with_no_live_server_falls_back_rather_than_stranding_the_shard() {
        // rack-a is entirely gone. Honouring the preference literally would mean
        // placing the shard nowhere, which loses the route outright.
        let plans = compute_placement_aware_rebalance(
            &owners(&[(1, "dead")]),
            &placement(&[(1, "ns.orders", "rack-a")]),
            &targets(&[("b1", "rack-b"), ("b2", "rack-b")]),
            AutoRebalanceOptions::default(),
        );
        assert_eq!(
            moves(&plans),
            vec![(1, "b1", ShardReassignmentReason::OwnerUnavailable)]
        );
    }

    #[test]
    fn a_table_is_spread_even_when_total_shard_counts_look_balanced() {
        // Four shards of each table, two servers, four shards each: the global
        // counts are perfectly even, so total-count balancing sees nothing to
        // do. But each table is single-homed, and losing one node takes a whole
        // table down. Per-table balancing is what notices.
        let shard_owners = owners(&[
            (1, "s1"),
            (2, "s1"),
            (3, "s1"),
            (4, "s1"),
            (5, "s2"),
            (6, "s2"),
            (7, "s2"),
            (8, "s2"),
        ]);
        let shard_placement = placement(&[
            (1, "ns.orders", ""),
            (2, "ns.orders", ""),
            (3, "ns.orders", ""),
            (4, "ns.orders", ""),
            (5, "ns.users", ""),
            (6, "ns.users", ""),
            (7, "ns.users", ""),
            (8, "ns.users", ""),
        ]);
        let live = targets(&[("s1", ""), ("s2", "")]);

        // Without per-table grouping the imbalance is invisible.
        let blind = compute_placement_aware_rebalance(
            &shard_owners,
            &shard_placement,
            &live,
            AutoRebalanceOptions {
                per_table_balance: false,
                ..AutoRebalanceOptions::default()
            },
        );
        assert!(blind.is_empty());

        // With it, each table ends up spanning both servers.
        let plans = compute_placement_aware_rebalance(
            &shard_owners,
            &shard_placement,
            &live,
            AutoRebalanceOptions::default(),
        );
        let mut final_owner = shard_owners.clone();
        for plan in &plans {
            final_owner.insert(plan.shard_id, plan.to_server.clone());
        }
        for table in [[1, 2, 3, 4], [5, 6, 7, 8]] {
            let hosts = table
                .iter()
                .map(|shard_id| final_owner[shard_id].clone())
                .collect::<BTreeSet<_>>();
            assert_eq!(
                hosts.len(),
                2,
                "table {table:?} should span both servers, got {hosts:?}"
            );
        }
    }

    #[test]
    fn tables_pinned_to_different_locations_are_not_balanced_against_each_other() {
        // rack-a holds four shards of one table and rack-b one shard of another.
        // A planner that pooled them would try to "balance" across the racks and
        // break both location contracts; each rack must balance on its own.
        let plans = compute_placement_aware_rebalance(
            &owners(&[(1, "a1"), (2, "a1"), (3, "a1"), (4, "a1"), (5, "b1")]),
            &placement(&[
                (1, "ns.orders", "rack-a"),
                (2, "ns.orders", "rack-a"),
                (3, "ns.orders", "rack-a"),
                (4, "ns.orders", "rack-a"),
                (5, "ns.users", "rack-b"),
            ]),
            &targets(&[
                ("a1", "rack-a"),
                ("a2", "rack-a"),
                ("b1", "rack-b"),
                ("b2", "rack-b"),
            ]),
            AutoRebalanceOptions::default(),
        );
        assert!(!plans.is_empty(), "rack-a is lopsided and should rebalance");
        for plan in &plans {
            assert!(
                plan.to_server.starts_with('a'),
                "orders must stay in rack-a, got {}",
                plan.to_server
            );
            assert!(plan.shard_id <= 4, "the rack-b shard must not move");
        }
    }

    #[test]
    fn the_safe_gap_damps_churn() {
        // Four shards on one server, none on the other. With no gap the planner
        // levels them; with a gap of two the server is inside its allowance and
        // the data stays put.
        let shard_owners = owners(&[(1, "s1"), (2, "s1"), (3, "s1"), (4, "s1")]);
        let shard_placement = placement(&[
            (1, "ns.orders", ""),
            (2, "ns.orders", ""),
            (3, "ns.orders", ""),
            (4, "ns.orders", ""),
        ]);
        let live = targets(&[("s1", ""), ("s2", "")]);

        let levelled = compute_placement_aware_rebalance(
            &shard_owners,
            &shard_placement,
            &live,
            AutoRebalanceOptions::default(),
        );
        assert_eq!(levelled.len(), 2);

        let damped = compute_placement_aware_rebalance(
            &shard_owners,
            &shard_placement,
            &live,
            AutoRebalanceOptions {
                balance_safe_gap: 2,
                ..AutoRebalanceOptions::default()
            },
        );
        assert!(damped.is_empty());
    }

    #[test]
    fn placement_falls_back_to_flat_planning_when_nothing_declares_a_location() {
        // A cluster that sets no placement at all must plan exactly as the flat
        // planner does, so enabling the gate is a no-op for those deployments.
        let shard_owners = owners(&[(1, "dead"), (2, "s1"), (3, "s1")]);
        let live = targets(&[("s1", ""), ("s2", "")]);
        let flat = compute_auto_rebalance(
            &shard_owners,
            &live
                .iter()
                .map(|target| target.server_addr.clone())
                .collect::<BTreeSet<_>>(),
            AutoRebalanceOptions::default(),
        );
        let placement_aware = compute_placement_aware_rebalance(
            &shard_owners,
            &BTreeMap::new(),
            &live,
            AutoRebalanceOptions::default(),
        );
        assert_eq!(moves(&flat), moves(&placement_aware));
    }

    #[test]
    fn a_freshly_joined_server_in_the_right_location_receives_load() {
        let plans = compute_placement_aware_rebalance(
            &owners(&[(1, "a1"), (2, "a1"), (3, "a1"), (4, "a1")]),
            &placement(&[
                (1, "ns.orders", "rack-a"),
                (2, "ns.orders", "rack-a"),
                (3, "ns.orders", "rack-a"),
                (4, "ns.orders", "rack-a"),
            ]),
            &targets(&[("a1", "rack-a"), ("a2", "rack-a")]),
            AutoRebalanceOptions::default(),
        );
        assert_eq!(
            moves(&plans),
            vec![
                (4, "a2", ShardReassignmentReason::Rebalance),
                (3, "a2", ShardReassignmentReason::Rebalance),
            ]
        );
    }

    #[test]
    fn no_live_servers_yields_no_plan() {
        let plans = compute_placement_aware_rebalance(
            &owners(&[(1, "dead")]),
            &placement(&[(1, "ns.orders", "rack-a")]),
            &[],
            AutoRebalanceOptions::default(),
        );
        assert!(plans.is_empty());
    }

    #[test]
    fn max_moves_caps_every_pass() {
        let plans = compute_placement_aware_rebalance(
            &owners(&[(1, "dead"), (2, "dead"), (3, "dead"), (4, "dead")]),
            &placement(&[
                (1, "ns.orders", "rack-a"),
                (2, "ns.orders", "rack-a"),
                (3, "ns.orders", "rack-a"),
                (4, "ns.orders", "rack-a"),
            ]),
            &targets(&[("a1", "rack-a"), ("a2", "rack-a")]),
            AutoRebalanceOptions {
                max_moves: 2,
                ..AutoRebalanceOptions::default()
            },
        );
        assert_eq!(plans.len(), 2);
    }

    #[test]
    fn location_scoping_can_be_turned_off() {
        // With scoping off the planner ignores the preference and behaves flatly,
        // so an operator can fall back without reverting the whole feature.
        let plans = compute_placement_aware_rebalance(
            &owners(&[(1, "b1")]),
            &placement(&[(1, "ns.orders", "rack-a")]),
            &targets(&[("a1", "rack-a"), ("b1", "rack-b")]),
            AutoRebalanceOptions {
                location_scoped: false,
                balance_load: false,
                ..AutoRebalanceOptions::default()
            },
        );
        assert!(plans.is_empty());
    }

    #[test]
    fn evacuation_prefers_the_server_holding_least_of_that_table() {
        // b1 is globally idler, but it already holds two shards of this table
        // while b2 holds none of it. Spreading the table wins over the raw count.
        let plans = compute_placement_aware_rebalance(
            &owners(&[
                (1, "dead"),
                (2, "b1"),
                (3, "b1"),
                (4, "b2"),
                (5, "b2"),
                (6, "b2"),
            ]),
            &placement(&[
                (1, "ns.orders", ""),
                (2, "ns.orders", ""),
                (3, "ns.orders", ""),
                (4, "ns.users", ""),
                (5, "ns.users", ""),
                (6, "ns.users", ""),
            ]),
            &targets(&[("b1", ""), ("b2", "")]),
            AutoRebalanceOptions {
                balance_load: false,
                ..AutoRebalanceOptions::default()
            },
        );
        assert_eq!(
            moves(&plans),
            vec![(1, "b2", ShardReassignmentReason::OwnerUnavailable)]
        );
    }
}
