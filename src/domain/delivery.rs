use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    net::Ipv4Addr,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{present, registry::Registry, valid_server_id};

pub const MAX_LISTENERS: usize = 128;
pub const TTL: Duration = Duration::from_secs(15);
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub server_id: String,
    pub registration_uid: String,
    pub route_revision: String,
    pub listener_port: u16,
    pub game_service_port: u16,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub direct_ipv4: Option<Ipv4Addr>,
}

pub(crate) fn valid_direct_ip(ip: Ipv4Addr) -> bool {
    !ip.is_unspecified() && !ip.is_loopback() && !ip.is_multicast() && !ip.is_broadcast()
}

pub(super) fn valid_revision(revision: &str) -> bool {
    revision.strip_prefix("sha256:").is_some_and(|s| {
        s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    })
}

pub fn valid_routes(routes: &[Route], registry: &Registry) -> bool {
    if registry.servers().len() + routes.len() > MAX_LISTENERS {
        return false;
    }
    let mut ports: HashSet<_> = registry.servers().map(|s| s.listener_port).collect();
    let mut addresses: HashSet<_> = registry.servers().map(|s| *s.endpoint.ip()).collect();
    let mut servers = HashSet::new();
    let mut uids = HashSet::new();
    routes.iter().all(|r| {
        valid_server_id(&r.server_id)
            && registry.get(&r.server_id).is_none()
            && servers.insert(&r.server_id)
            && !r.registration_uid.is_empty()
            && uids.insert(&r.registration_uid)
            && valid_revision(&r.route_revision)
            && r.listener_port != 0
            && r.game_service_port != 0
            && match r.direct_ipv4 {
                Some(ip) => valid_direct_ip(ip) && addresses.insert(ip),
                None => r.listener_port == r.game_service_port,
            }
            && ports.insert(r.listener_port)
    })
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct Relay {
    pub name: String,
    pub uid: String,
    pub ip: Ipv4Addr,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    pub route: Route,
    pub targets: BTreeSet<Relay>,
    pub resources: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub snapshot_id: String,
    pub receipt: String,
    pub ttl_ms: u64,
    pub routes: Vec<Route>,
}

#[derive(Default)]
pub struct Delivery {
    id: String,
    current: Vec<Entry>,
    offers: BTreeMap<Relay, (String, Instant)>,
    applied: BTreeMap<Relay, Instant>,
}

impl Delivery {
    pub fn issue(&mut self, entries: Vec<Entry>, relay: &Relay, now: Instant) -> Snapshot {
        if self.id.is_empty() || entries != self.current {
            *self = Self {
                id: Uuid::new_v4().to_string(),
                current: entries,
                ..Self::default()
            };
        }
        self.applied.retain(|_, expiry| *expiry > now);
        self.offers.retain(|_, (_, expiry)| *expiry > now);
        let receipt = Uuid::new_v4().to_string();
        // The relay starts its clock before the GET, at most one request
        // timeout earlier. Never count its ACK beyond that lower bound.
        self.offers.insert(
            relay.clone(),
            (receipt.clone(), now + TTL - REQUEST_TIMEOUT),
        );
        Snapshot {
            snapshot_id: self.id.clone(),
            receipt,
            ttl_ms: TTL.as_millis() as u64,
            routes: self
                .current
                .iter()
                .map(|entry| entry.route.clone())
                .collect(),
        }
    }

    // A replay cannot extend the validity of the original applied snapshot.
    pub fn ack(&mut self, relay: &Relay, id: &str, receipt: &str, now: Instant) -> bool {
        if self.id != id {
            return false;
        }
        let Some((expected, expiry)) = self.offers.get(relay) else {
            return false;
        };
        if expected != receipt || *expiry <= now {
            return false;
        }
        self.applied.insert(relay.clone(), *expiry);
        self.offers.remove(relay);
        true
    }

    pub fn installed(&self, entry: &Entry, now: Instant) -> bool {
        !entry.targets.is_empty()
            && self.current.contains(entry)
            && entry
                .targets
                .iter()
                .all(|relay| self.applied.get(relay).is_some_and(|expiry| *expiry > now))
    }

    pub fn evidence<'a>(
        &'a self,
        entry: &'a Entry,
        now: Instant,
    ) -> Option<(&'a str, Vec<&'a str>)> {
        self.installed(entry, now).then(|| {
            let uids = entry
                .targets
                .iter()
                .map(|relay| relay.uid.as_str())
                .collect();
            (self.id.as_str(), uids)
        })
    }
}

#[cfg(test)]
mod tests;
