use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    time::{Duration, Instant},
};

use super::{
    delivery::{Entry, MAX_LISTENERS, Relay, valid_revision},
    valid_server_id,
};

pub const RECENT: usize = 4;
pub const MAX_FLOWS: usize = 1024;
pub const PER_LISTENER: usize = 128;
const MAX_RELAYS: usize = 16;
const MAX_AGE: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Closed {
    Idle,
    Disconnected,
    Resolve,
    Connect,
    SendGame,
    ReceiveGame,
    SendClient,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Flow {
    pub id: u64,
    pub from_client: u64,
    pub to_game: u64,
    pub from_game: u64,
    pub to_client: u64,
    pub queue_full: u64,
    pub unsent: u64,
    pub closed: Option<Closed>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LimitDrops {
    pub listener: u64,
    pub source: u64,
    pub global: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Listener {
    pub server_id: String,
    pub listener_port: u16,
    pub route_revision: Option<String>,
    pub limit_drops: LimitDrops,
    pub flows: Vec<Flow>,
}

#[derive(Default)]
pub struct Reports(BTreeMap<Relay, (Instant, Vec<Listener>)>);

#[derive(Serialize)]
pub struct Sample<'a> {
    pub relay_pod_uid: &'a str,
    pub age_ms: u128,
    pub listener: &'a Listener,
}

pub enum Scope<'a> {
    Static(&'a str, u16),
    Dynamic(&'a Entry),
}

impl Scope<'_> {
    fn matches(&self, relay: &Relay, listener: &Listener) -> bool {
        match self {
            Self::Static(id, port) => {
                listener.server_id == *id
                    && listener.listener_port == *port
                    && listener.route_revision.is_none()
            }
            Self::Dynamic(entry) => {
                entry.targets.contains(relay)
                    && listener.server_id == entry.route.server_id
                    && listener.listener_port == entry.route.listener_port
                    && listener.route_revision.as_ref() == Some(&entry.route.route_revision)
            }
        }
    }
}

impl Reports {
    pub fn store(&mut self, relay: Relay, listeners: Vec<Listener>, now: Instant) -> bool {
        if listeners.len() > MAX_LISTENERS {
            return false;
        }
        let mut ids = HashSet::new();
        let mut total = 0;
        for listener in &listeners {
            if !valid_server_id(&listener.server_id)
                || !ids.insert(&listener.server_id)
                || listener.listener_port == 0
                || listener
                    .route_revision
                    .as_ref()
                    .is_some_and(|r| !valid_revision(r))
                || listener.flows.len() > PER_LISTENER + RECENT
            {
                return false;
            }
            let mut flow_ids = HashSet::new();
            if listener
                .flows
                .iter()
                .any(|f| f.id == 0 || !flow_ids.insert(f.id))
            {
                return false;
            }
            let closed = listener.flows.iter().filter(|f| f.closed.is_some()).count();
            let open = listener.flows.len() - closed;
            total += open;
            if closed > RECENT || open > PER_LISTENER || total > MAX_FLOWS {
                return false;
            }
        }
        self.0
            .retain(|_, (at, _)| now.duration_since(*at) < MAX_AGE);
        if self.0.len() >= MAX_RELAYS && !self.0.contains_key(&relay) {
            return false;
        }
        self.0.insert(relay, (now, listeners));
        true
    }

    pub fn samples(&self, scope: Scope<'_>, now: Instant) -> Vec<Sample<'_>> {
        self.0
            .iter()
            .filter_map(|(relay, (at, listeners))| {
                let age = now.duration_since(*at);
                if age >= MAX_AGE {
                    return None;
                }
                let listener = listeners.iter().find(|l| scope.matches(relay, l))?;
                Some(Sample {
                    relay_pod_uid: &relay.uid,
                    age_ms: age.as_millis(),
                    listener,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dynamic_read_filters_old_revisions_and_replaced_pods() {
        let relay = Relay {
            name: "pod".into(),
            uid: "uid".into(),
            ip: std::net::Ipv4Addr::LOCALHOST,
        };
        let now = Instant::now();
        let mut entry = Entry {
            route: crate::domain::delivery::Route {
                server_id: "first".into(),
                listener_port: 8888,
                game_service_port: 8888,
                route_revision: format!("sha256:{}", "a".repeat(64)),
                registration_uid: "registration".into(),
                direct_ipv4: None,
            },
            targets: [relay.clone()].into(),
            resources: Default::default(),
        };
        let listener = Listener {
            server_id: "first".into(),
            listener_port: 8888,
            route_revision: Some(entry.route.route_revision.clone()),
            limit_drops: LimitDrops::default(),
            flows: vec![],
        };
        let mut reports = Reports::default();
        assert!(reports.store(relay, vec![listener], now));
        assert_eq!(reports.samples(Scope::Dynamic(&entry), now).len(), 1);
        assert!(
            reports
                .samples(Scope::Static("first", 8888), now)
                .is_empty()
        );
        entry.route.route_revision = format!("sha256:{}", "b".repeat(64));
        assert!(reports.samples(Scope::Dynamic(&entry), now).is_empty());
        entry.route.route_revision = format!("sha256:{}", "a".repeat(64));
        entry.targets.clear();
        assert!(reports.samples(Scope::Dynamic(&entry), now).is_empty());
    }

    #[test]
    fn only_fresh_matching_bounded_samples_are_visible() {
        let relay = Relay {
            name: "pod".into(),
            uid: "uid".into(),
            ip: std::net::Ipv4Addr::LOCALHOST,
        };
        let now = Instant::now();
        let listener = Listener {
            server_id: "factory".into(),
            listener_port: 18777,
            route_revision: None,
            limit_drops: LimitDrops::default(),
            flows: vec![],
        };
        let mut reports = Reports::default();
        assert!(reports.store(relay.clone(), vec![listener.clone()], now));
        assert!(!reports.store(relay.clone(), vec![listener.clone(), listener.clone()], now));
        assert!(!reports.store(relay, vec![listener; MAX_LISTENERS + 1], now));
        assert_eq!(
            reports.samples(Scope::Static("factory", 18777), now).len(),
            1
        );
        assert!(
            reports
                .samples(Scope::Static("other", 18777), now)
                .is_empty()
        );
        assert!(
            reports
                .samples(Scope::Static("factory", 18778), now)
                .is_empty()
        );
        assert!(
            reports
                .samples(Scope::Static("factory", 18777), now + MAX_AGE)
                .is_empty()
        );
    }
}
