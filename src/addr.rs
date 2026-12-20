use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};

use anyhow::{Result, bail};
use ipnet::Ipv4Net;

const RESERVED_HEAD: u32 = 2;

fn usable(range: Ipv4Net) -> (u32, u32) {
    let first = u32::from(range.network());
    let last = u32::from(range.broadcast());
    (first.saturating_add(RESERVED_HEAD), last)
}

#[must_use]
pub fn probe_address(range: Ipv4Net) -> Ipv4Addr {
    range.broadcast()
}

#[must_use]
pub fn capacity(range: Ipv4Net) -> u32 {
    let (start, last) = usable(range);
    last.saturating_sub(start)
}

pub fn assign(clients: &[String], range: Ipv4Net) -> Result<BTreeMap<String, IpAddr>> {
    let cap = capacity(range);
    if clients.len() as u64 > u64::from(cap) {
        bail!(
            "{} clients do not fit in {range}: it holds {cap} usable addresses \
             (the first two and the last are reserved)",
            clients.len()
        );
    }
    let (start, _) = usable(range);
    Ok(clients
        .iter()
        .zip(start..)
        .map(|(c, a)| (c.clone(), IpAddr::V4(Ipv4Addr::from(a))))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(n: u32) -> Vec<String> {
        (0..n).map(|i| format!("c-{i}")).collect()
    }

    fn net(s: &str) -> Ipv4Net {
        s.parse().unwrap()
    }

    #[test]
    fn starts_at_dot_two_and_is_deterministic() {
        let r = net("192.0.2.0/24");
        let a = assign(&names(3), r).unwrap();
        let b = assign(&names(3), r).unwrap();
        assert_eq!(a, b);
        assert_eq!(a["c-0"].to_string(), "192.0.2.2");
        assert_eq!(a["c-1"].to_string(), "192.0.2.3");
        assert_eq!(a["c-2"].to_string(), "192.0.2.4");
    }

    #[test]
    fn first_seen_order_wins() {
        let r = net("192.0.2.0/24");
        let m = assign(&["zz".to_string(), "aa".to_string()], r).unwrap();
        assert_eq!(m["zz"].to_string(), "192.0.2.2");
        assert_eq!(m["aa"].to_string(), "192.0.2.3");
    }

    #[test]
    fn reserved_addresses_are_never_handed_out() {
        let r = net("192.0.2.0/24");
        let m = assign(&names(253), r).unwrap();
        let used: Vec<String> = m.values().map(std::string::ToString::to_string).collect();
        assert!(!used.contains(&"192.0.2.0".to_string()));
        assert!(!used.contains(&"192.0.2.1".to_string()));
        assert!(!used.contains(&"192.0.2.255".to_string()));
        assert_eq!(probe_address(r).to_string(), "192.0.2.255");
    }

    #[test]
    fn exactly_n_fit_and_n_plus_one_does_not() {
        let r = net("192.0.2.0/24");
        assert_eq!(capacity(r), 253);
        assert!(assign(&names(253), r).is_ok());
        assert!(assign(&names(254), r).is_err());
    }

    #[test]
    fn a_slash_16_holds_the_whole_corpus() {
        let r = net("198.18.0.0/16");
        assert_eq!(capacity(r), 65_533);
        let m = assign(&names(300), r).unwrap();
        assert_eq!(m["c-0"].to_string(), "198.18.0.2");
        assert_eq!(m["c-299"].to_string(), "198.18.1.45");
    }
}
