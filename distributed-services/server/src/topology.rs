// SPDX-License-Identifier: Apache-2.0
//! Hosts and zones: where each copy of a block runs, and what one failure would stop.
use crate::util::Fail;
use serde_json::{json, Value};
use std::net::Ipv4Addr;

const MAX_HOSTS: usize = 16;

fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

/// A short name: it goes into file names and dashboards.
fn plain(name: &str) -> bool {
    name.len() <= 32
        && name.starts_with(|c: char| c.is_ascii_lowercase())
        && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// The blocks have no tenant isolation, so a host is only ever addressed on a private network.
fn private(address: &str) -> bool {
    address.parse::<Ipv4Addr>().is_ok_and(|ip| {
        let [first, second, ..] = ip.octets();
        ip.is_private() || ip.is_loopback() || (first == 100 && (64..128).contains(&second))
    })
}

/// Check the list of hosts and return it in name order with only the known fields.
pub fn normalize(hosts: &Value) -> Result<Vec<Value>, Fail> {
    let hosts = hosts.as_array().ok_or_else(|| Fail::invalid("hosts must be a list"))?;
    if hosts.len() > MAX_HOSTS {
        return Err(Fail::invalid(format!("at most {MAX_HOSTS} hosts")));
    }
    let mut clean: Vec<Value> = Vec::new();
    for host in hosts {
        let name = text(&host["name"]);
        let fail = |why: &str| Fail::invalid(format!("host {name}: {why}"));
        if !plain(name) {
            return Err(Fail::invalid("a host name is up to 32 lower-case letters, digits and dashes"));
        }
        if host.as_object().into_iter().flatten().any(|(key, _)| !["name", "address", "zone"].contains(&key.as_str())) {
            return Err(fail("a host has a name, an address and a zone"));
        }
        let address = text(&host["address"]);
        if !private(address) {
            return Err(fail("address is a private or loopback IPv4 address"));
        }
        if clean.iter().any(|other| other["name"] == name || other["address"] == address) {
            return Err(fail("its name or address is listed twice"));
        }
        let mut entry = json!({"name": name, "address": address});
        if !host["zone"].is_null() && host["zone"] != "" {
            if !plain(text(&host["zone"])) {
                return Err(fail("a zone is up to 32 lower-case letters, digits and dashes"));
            }
            entry["zone"] = host["zone"].clone();
        }
        clean.push(entry);
    }
    clean.sort_by(|a, b| text(&a["name"]).cmp(text(&b["name"])));
    Ok(clean)
}

/// Every host a node names must be one that exists.
pub fn check_nodes(nodes: &[Value], hosts: &[Value]) -> Result<(), Fail> {
    for node in nodes {
        for named in node["hosts"].as_array().into_iter().flatten() {
            if !hosts.iter().any(|host| &host["name"] == named) {
                return Err(Fail::invalid(format!("{}: there is no host {}", text(&node["name"]), text(named))));
            }
        }
    }
    Ok(())
}

/// One copy to be placed: the group it shares a fate with, and the hosts its node allows.
pub struct Copy<'a> {
    pub group: &'a str,
    pub allowed: &'a Value,
}

/// The host for each copy, in order. Copies of a group go to the zone with the fewest of
/// them, then the host with the fewest, then the least loaded host; ties take the first name.
pub fn place(copies: &[Copy], hosts: &[Value]) -> Vec<usize> {
    let mut placed: Vec<usize> = Vec::new();
    for copy in copies {
        let allowed = |host: &Value| copy.allowed.as_array().is_none_or(|names| names.contains(&host["name"]));
        let best = (0..hosts.len()).filter(|&at| allowed(&hosts[at])).min_by_key(|&at| {
            let mates = |same: &dyn Fn(usize) -> bool| {
                placed.iter().enumerate().filter(|&(i, &on)| copies[i].group == copy.group && same(on)).count()
            };
            let zone = &hosts[at]["zone"];
            (mates(&|on| &hosts[on]["zone"] == zone), mates(&|on| on == at), placed.iter().filter(|&&on| on == at).count())
        });
        placed.push(best.unwrap_or(0));
    }
    placed
}

/// What losing one zone or one host would do to a group that needs a majority to write.
pub fn majority_risks(group: &str, members: &[usize], hosts: &[Value]) -> Vec<String> {
    let total = members.len();
    let stops = |lost: usize| total - lost < total / 2 + 1;
    let mut risks = Vec::new();
    let mut zones: Vec<&str> = hosts.iter().map(|host| text(&host["zone"])).filter(|zone| !zone.is_empty()).collect();
    zones.sort_unstable();
    zones.dedup();
    for zone in &zones {
        let lost = members.iter().filter(|&&on| text(&hosts[on]["zone"]) == *zone).count();
        if stops(lost) {
            risks.push(format!("{group}: losing zone {zone} takes {lost} of {total} members, so writes stop"));
        }
    }
    for (at, host) in hosts.iter().enumerate() {
        // A host that is a whole zone by itself has been reported already.
        let zone = text(&host["zone"]);
        if !zone.is_empty() && hosts.iter().filter(|other| other["zone"] == zone).count() == 1 {
            continue;
        }
        let lost = members.iter().filter(|&&on| on == at).count();
        if stops(lost) {
            let name = text(&host["name"]);
            risks.push(format!("{group}: losing host {name} takes {lost} of {total} members, so writes stop"));
        }
    }
    risks
}

#[cfg(test)]
mod tests {
    use super::*;

    fn three_zones() -> Vec<Value> {
        normalize(&json!([{"name": "a", "address": "10.0.0.1", "zone": "z1"},
                          {"name": "b", "address": "10.0.0.2", "zone": "z2"},
                          {"name": "c", "address": "10.0.0.3", "zone": "z3"}])).unwrap()
    }

    #[test]
    fn copies_of_a_group_spread_across_zones() {
        let any = Value::Null;
        let copies: Vec<Copy> = ["raft", "raft", "raft"].iter().map(|group| Copy { group, allowed: &any }).collect();
        let placed = place(&copies, &three_zones());
        assert_eq!(placed, [0, 1, 2]);
        assert!(majority_risks("raft", &placed, &three_zones()).is_empty());
    }

    #[test]
    fn two_members_in_one_zone_are_reported() {
        let risks = majority_risks("raft", &[0, 0, 1], &three_zones());
        assert_eq!(risks, ["raft: losing zone z1 takes 2 of 3 members, so writes stop"]);
    }

    #[test]
    fn only_private_addresses_are_taken() {
        for address in ["8.8.8.8", "0.0.0.0", "example.com", "10.0.0.1; id", ""] {
            assert!(normalize(&json!([{"name": "a", "address": address}])).is_err(), "{address}");
        }
    }
}
