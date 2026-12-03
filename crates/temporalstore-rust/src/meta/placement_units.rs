// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

use crate::partition_id::{
    PartitionId, PartitionIdError, validate_partition_count_per_set,
};

pub(super) fn overlaps_group_id_space(first: u64, count: u64, table_id: u64) -> bool {
    if count == 0 {
        return false;
    }
    let Ok(start) = PartitionId::new(table_id, 0, 0, 0) else {
        return false;
    };
    let start = start.id();
    let end = start + (1_u64 << 40);
    first < end && start <= first.saturating_add(count - 1)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TablePlacementUnits {
    pub units: Vec<PlacementUnit>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementUnit {
    pub partition_count: u32,
    pub placement_set: Vec<String>,
    pub storage_pool_uri: String,
    pub primary_preference: String,
}

/// Assign a distinct candidate domain to every placement slot. A broad slot
/// can give up its current domain when a narrower slot has no other choice.
pub fn assign_placement_domains(slots: &[Vec<usize>]) -> Option<Vec<usize>> {
    fn assign(
        slot: usize,
        slots: &[Vec<usize>],
        owners: &mut BTreeMap<usize, usize>,
        visited: &mut BTreeSet<usize>,
    ) -> bool {
        for &domain in &slots[slot] {
            if visited.insert(domain)
                && owners.get(&domain).copied().is_none_or(|previous| {
                    assign(previous, slots, owners, visited)
                })
            {
                owners.insert(domain, slot);
                return true;
            }
        }
        false
    }

    let mut owners = BTreeMap::new();
    for slot in 0..slots.len() {
        if !assign(slot, slots, &mut owners, &mut BTreeSet::new()) {
            return None;
        }
    }
    let mut domains = vec![0; slots.len()];
    for (domain, slot) in owners {
        domains[slot] = domain;
    }
    Some(domains)
}

/// The first partition index assigned to each unit within every partition set.
/// Unit identity is its position in the table's ordered unit list.
pub(super) fn placement_unit_offsets(units: &[PlacementUnit]) -> Result<Vec<u32>, String> {
    let mut offsets = Vec::with_capacity(units.len());
    let mut next_index = 0;
    for unit in units {
        validate_partition_count_per_set(unit.partition_count).map_err(|error| error.to_string())?;
        if unit.placement_set.len() != unit.partition_count as usize {
            return Err("partition count must match the number of placement entries".to_owned());
        }
        offsets.push(next_index);
        next_index += unit.partition_count;
        validate_partition_count_per_set(next_index).map_err(|error| error.to_string())?;
    }
    validate_partition_count_per_set(next_index).map_err(|error| error.to_string())?;
    Ok(offsets)
}

pub(super) fn placement_unit_group_id(
    table_id: u64,
    partition_set_index: u64,
    first_partition_index: u32,
    partition_version: u64,
) -> Result<PartitionId, PartitionIdError> {
    PartitionId::new(table_id, partition_set_index, u64::from(first_partition_index), partition_version)
}

impl TablePlacementUnits {
    /// Enumerate the groups for one bucket span. The caller supplies the
    /// partition-set index for that span.
    pub(super) fn groups_for_partition_set(
        &self,
        table_id: u64,
        partition_set_index: u64,
        partition_version: u64,
    ) -> Result<Vec<PartitionId>, String> {
        placement_unit_offsets(&self.units)?
            .into_iter()
            .map(|offset| {
                placement_unit_group_id(table_id, partition_set_index, offset, partition_version)
                    .map_err(|error| error.to_string())
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_ranges_cannot_cross_an_explicit_table_id_space() {
        let start = PartitionId::new(3, 0, 0, 0).unwrap().id();
        assert!(!overlaps_group_id_space(start - 1, 1, 3));
        assert!(overlaps_group_id_space(start - 1, 2, 3));
        assert!(overlaps_group_id_space(start, 1, 3));
        assert!(!overlaps_group_id_space(start + (1 << 40), 1, 3));
    }

    #[test]
    fn overlapping_placement_slots_move_a_broad_choice_to_admit_a_narrow_one() {
        assert_eq!(assign_placement_domains(&[vec![0, 1], vec![0]]), Some(vec![1, 0]));
        assert_eq!(assign_placement_domains(&[vec![0], vec![0]]), None);
    }

    fn unit(partition_count: u32, location: &str) -> PlacementUnit {
        PlacementUnit {
            partition_count,
            placement_set: vec![location.to_owned(); partition_count as usize],
            storage_pool_uri: "file:///data".to_owned(),
            primary_preference: location.to_owned(),
        }
    }

    #[test]
    fn placement_units_get_distinct_group_ids_in_each_partition_set() {
        let layout = TablePlacementUnits { units: vec![unit(3, "east"), unit(3, "west")] };
        let groups = [0, 1].map(|set| layout.groups_for_partition_set(7, set, 1).unwrap());
        assert_eq!(groups[0].iter().map(|id| id.partition_index()).collect::<Vec<_>>(), [0, 3]);
        assert_ne!(groups[0][0], groups[0][1]);
        assert_ne!(groups[0][0], groups[1][0]);
        assert_ne!(groups[0][1], groups[1][1]);
    }

    #[test]
    fn placement_units_must_fit_in_the_partition_index() {
        assert!(placement_unit_offsets(&[]).is_err());
        assert!(placement_unit_offsets(&[unit(0, "east")]).is_err());
        assert!(placement_unit_offsets(&[unit(120, "east"), unit(136, "west")]).is_err());
        assert_eq!(placement_unit_offsets(&[unit(120, "east"), unit(135, "west")]).unwrap(), [0, 120]);
        let mut wrong_count = unit(3, "west");
        wrong_count.placement_set.pop();
        assert!(placement_unit_offsets(&[wrong_count]).is_err());
    }
}
