use super::Policy;
use crate::domain::{
    delivery::{REQUEST_TIMEOUT, Relay, TTL},
    registry::Server,
};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, net::SocketAddrV4, time::Instant};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Instance {
    pub pod: Relay,
    pub container: String,
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub endpoint: SocketAddrV4,
    pub game_service_port: u16,
    #[serde(flatten)]
    pub policy: Policy,
}
impl Route {
    pub fn new(server: &Server, policy: Policy) -> Self {
        Self {
            endpoint: server.endpoint,
            game_service_port: server.game_service_port,
            policy,
        }
    }
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub snapshot_id: String,
    pub receipt: String,
    pub ttl_ms: u64,
    pub policies: Vec<Route>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Applied,
    Pending,
    Failed,
}

/// Direct hostPorts are exclusive to one Recreate relay on the approved node.
pub struct Coverage {
    current: Option<Instance>,
    quarantine: Instant,
    offered: Option<(Snapshot, Instant)>,
    acknowledged: Option<(Vec<Route>, Instant)>,
    pending: HashMap<String, (u64, Instant)>,
}

impl Coverage {
    pub fn new(now: Instant) -> Self {
        Self {
            current: None,
            quarantine: now + TTL,
            offered: None,
            acknowledged: None,
            pending: HashMap::new(),
        }
    }

    pub fn current(&self) -> Option<&Instance> {
        self.current.as_ref()
    }

    pub fn invalidate(&mut self, id: &str) {
        self.offered = None;
        if let Some((rules, _)) = &mut self.acknowledged {
            rules.retain(|r| r.policy.server_id != id);
        }
    }

    pub fn issue(&mut self, instance: Instance, policies: Vec<Route>, now: Instant) -> Snapshot {
        if self.current.as_ref() != Some(&instance) {
            if self.current.is_some() {
                self.quarantine = now + TTL;
            }
            self.current = Some(instance);
            self.acknowledged = None;
        }
        if let Some((rules, _)) = &mut self.acknowledged {
            rules.retain(|r| policies.contains(r));
        }
        let snapshot = Snapshot {
            snapshot_id: Uuid::new_v4().to_string(),
            receipt: Uuid::new_v4().to_string(),
            ttl_ms: TTL.as_millis() as u64,
            policies,
        };
        self.offered = Some((snapshot.clone(), now + TTL - REQUEST_TIMEOUT));
        snapshot
    }

    pub fn ack(&mut self, instance: &Instance, id: &str, receipt: &str, now: Instant) -> bool {
        let Some((s, expiry)) = &self.offered else {
            return false;
        };
        if self.current.as_ref() != Some(instance)
            || s.snapshot_id != id
            || s.receipt != receipt
            || *expiry <= now
        {
            return false;
        }
        let (s, expiry) = self.offered.take().unwrap();
        self.acknowledged = Some((s.policies, expiry));
        true
    }

    pub fn status(&mut self, policy: &Policy, ready: Option<&Instance>, now: Instant) -> Status {
        let id = &policy.server_id;
        if now >= self.quarantine
            && ready.is_some()
            && self.current.as_ref() == ready
            && self.acknowledged.as_ref().is_some_and(|(routes, expiry)| {
                *expiry > now && routes.iter().any(|r| r.policy == *policy)
            })
        {
            self.pending.remove(id);
            return Status::Applied;
        }
        let pending = self
            .pending
            .entry(id.clone())
            .or_insert((policy.desired_revision, now));
        if pending.0 != policy.desired_revision {
            *pending = (policy.desired_revision, now);
        }
        if now.duration_since(pending.1) >= TTL {
            Status::Failed
        } else {
            Status::Pending
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{acl::State, registry::Registry};
    use std::time::Duration;

    #[test]
    fn stale_foreign_or_lost_receipts_never_confirm_an_edit() {
        let initial = Instant::now();
        let mut coverage = Coverage::new(initial);
        let registry = Registry::parse(include_str!(
            "../../../tests/fixtures/static-acl-registry.json"
        ))
        .unwrap();
        let server = registry.get("factory").unwrap();
        let policy = State::load(
            include_str!("../../../tests/fixtures/static-acl.json"),
            server,
        )
        .unwrap()
        .policy;
        let routes = vec![Route::new(server, policy.clone())];
        let pod = Instance {
            pod: Relay {
                name: "relay".into(),
                uid: "pod1".into(),
                ip: [10, 0, 0, 1].into(),
            },
            container: "a".into(),
        };
        let replacement = Instance {
            container: "b".into(),
            ..pod.clone()
        };
        let issue = |c: &mut Coverage, r: &Instance, now| c.issue(r.clone(), routes.clone(), now);
        let ack = |c: &mut Coverage, r: &Instance, s: &Snapshot, now| {
            c.ack(r, &s.snapshot_id, &s.receipt, now)
        };
        let status = |c: &mut Coverage, r: &Instance, now| c.status(&policy, Some(r), now);
        let s = issue(&mut coverage, &pod, initial);
        assert!(ack(&mut coverage, &pod, &s, initial));
        assert_eq!(status(&mut coverage, &pod, initial), Status::Pending);
        let now = initial + TTL;
        assert_eq!(status(&mut coverage, &pod, now), Status::Failed);
        let old = issue(&mut coverage, &pod, now);
        let s = issue(&mut coverage, &pod, now);
        assert!(!ack(&mut coverage, &pod, &old, now));
        assert!(!ack(&mut coverage, &replacement, &s, now));
        assert!(ack(&mut coverage, &pod, &s, now));
        assert!(!ack(&mut coverage, &pod, &s, now));
        assert_eq!(status(&mut coverage, &pod, now), Status::Applied);
        assert_eq!(status(&mut coverage, &replacement, now), Status::Pending);
        assert_eq!(
            status(&mut coverage, &pod, now + TTL - REQUEST_TIMEOUT),
            Status::Pending
        );
        let now = now + TTL;
        let s = issue(&mut coverage, &replacement, now);
        assert!(ack(&mut coverage, &replacement, &s, now));
        assert_ne!(status(&mut coverage, &replacement, now), Status::Applied);
        let now = now + TTL;
        let stale = issue(&mut coverage, &replacement, now);
        assert!(!ack(
            &mut coverage,
            &replacement,
            &stale,
            now + Duration::from_secs(10)
        ));
        let now = now + TTL;
        let s = issue(&mut coverage, &replacement, now);
        coverage.invalidate("factory");
        assert!(!ack(&mut coverage, &replacement, &s, now));
        let decoded: Snapshot = serde_json::from_slice(&serde_json::to_vec(&s).unwrap()).unwrap();
        assert_eq!(decoded.policies[0].policy, policy);
    }
}
