use super::{Sender, Update};
use crate::domain::{
    acl::{
        delivery::{Route, Snapshot},
        enforcement::Lease,
        valid_uuid,
    },
    delivery::{MAX_LISTENERS, TTL},
    registry::Registry,
};
use reqwest::{Client, StatusCode};
use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};
use tokio::{sync::oneshot, time::sleep};

const URL: &str = "https://astro-router-control.astro-router.svc:8445/internal/relay/ip-acls";
const MAX_BYTES: usize = 8 * 1024 * 1024;
const REFRESH: Duration = Duration::from_secs(2);

enum Fault {
    Unavailable,
    Invalid,
}

async fn fetch(client: &Client) -> Result<Snapshot, Fault> {
    let mut response = client
        .get(URL)
        .send()
        .await
        .map_err(|_| Fault::Unavailable)?;
    if response.status().is_server_error() {
        return Err(Fault::Unavailable);
    }
    if response.status() != StatusCode::OK {
        return Err(Fault::Invalid);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| Fault::Unavailable)? {
        if chunk.len() > MAX_BYTES - bytes.len() {
            return Err(Fault::Invalid);
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.trim_ascii_start().first() != Some(&b'{') {
        return Err(Fault::Invalid);
    }
    serde_json::from_slice(&bytes).map_err(|_| Fault::Invalid)
}

#[derive(Default)]
struct History(HashMap<String, Route>);

fn valid_envelope(snapshot: &Snapshot) -> bool {
    valid_uuid(&snapshot.snapshot_id)
        && valid_uuid(&snapshot.receipt)
        && snapshot.ttl_ms == TTL.as_millis() as u64
        && snapshot.policies.len() <= MAX_LISTENERS
}

impl History {
    // Do not renew from a rejected snapshot. Withdraw affected listeners now,
    // allowing identical unrelated routes only for their remaining lease.
    fn withdraw(&self, snapshot: &Snapshot, id: &str) -> bool {
        let Some(old) = self.0.get(id) else {
            return true;
        };
        if !valid_envelope(snapshot) {
            return true;
        }
        let mut matches = snapshot.policies.iter().filter(|route| {
            route.policy.server_id == id || route.policy.listener_port == old.policy.listener_port
        });
        matches.next() != Some(old) || matches.next().is_some()
    }

    // A withdrawal closes the listener without dropping its revision floor.
    fn validate(
        &mut self,
        registry: &Registry,
        snapshot: &Snapshot,
        deadline: Instant,
    ) -> Option<HashMap<String, Lease>> {
        if !valid_envelope(snapshot) || deadline <= Instant::now() {
            return None;
        }
        let mut leases = HashMap::new();
        let mut ports = HashSet::new();
        for route in &snapshot.policies {
            let id = &route.policy.server_id;
            let server = registry.get(id)?;
            if !ports.insert(route.policy.listener_port)
                || route.endpoint != server.endpoint
                || route.game_service_port != server.game_service_port
                || !route.policy.matches(server)
                || self.0.get(id).is_some_and(|old| {
                    old != route && old.policy.desired_revision >= route.policy.desired_revision
                })
            {
                return None;
            }
            leases.insert(id.clone(), Lease::compile(&route.policy, deadline)?);
        }
        for route in &snapshot.policies {
            self.0.insert(route.policy.server_id.clone(), route.clone());
        }
        Some(leases)
    }
}

async fn install(
    listeners: &HashMap<String, Sender>,
    mut leases: HashMap<String, Lease>,
    include: impl Fn(&str) -> bool,
) -> Result<(), String> {
    let mut installed = Vec::new();
    for (id, sender) in listeners {
        if !include(id) {
            continue;
        }
        let (applied, done) = oneshot::channel();
        sender
            .send(Update {
                lease: leases.remove(id),
                applied,
            })
            .await
            .map_err(|_| "ACL listener stopped")?;
        installed.push(done);
    }
    for done in installed {
        done.await.map_err(|_| "ACL revocation interrupted")?;
    }
    Ok(())
}

pub(in crate::adapters::relay) async fn run(
    client: Client,
    registry: &Registry,
    listeners: HashMap<String, Sender>,
) -> Result<(), String> {
    let mut history = History::default();
    loop {
        let deadline = Instant::now() + TTL;
        match fetch(&client).await {
            Ok(snapshot) => {
                if let Some(leases) = history.validate(registry, &snapshot, deadline) {
                    install(&listeners, leases, |_| true).await?;
                    if Instant::now() < deadline {
                        let body = serde_json::json!({"receipt":snapshot.receipt});
                        // The response cannot grant traffic or extend a lease.
                        // A lost ACK leaves coverage unconfirmed until the next refresh.
                        let _ = client
                            .post(format!("{URL}/{}/ack", snapshot.snapshot_id))
                            .header("content-type", "application/json")
                            .body(body.to_string())
                            .send()
                            .await;
                    }
                } else {
                    install(&listeners, HashMap::new(), |id| {
                        history.withdraw(&snapshot, id)
                    })
                    .await?;
                }
            }
            Err(Fault::Invalid) => install(&listeners, HashMap::new(), |_| true).await?,
            Err(Fault::Unavailable) => {}
        }
        sleep(REFRESH).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::acl::{Entry, Mode, State};
    use uuid::Uuid;

    fn fixture() -> (Registry, Snapshot) {
        let registry = Registry::parse(include_str!(
            "../../../../tests/fixtures/static-acl-registry.json"
        ))
        .unwrap();
        let server = registry.get("factory").unwrap();
        let policy = State::load(
            include_str!("../../../../tests/fixtures/static-acl.json"),
            server,
        )
        .unwrap()
        .policy;
        let snapshot = Snapshot {
            snapshot_id: Uuid::new_v4().to_string(),
            receipt: Uuid::new_v4().to_string(),
            ttl_ms: 15000,
            policies: vec![Route::new(server, policy)],
        };
        (registry, snapshot)
    }

    #[test]
    fn restart_withdrawal_and_stale_or_foreign_snapshots_cannot_grant_access() {
        let (registry, mut restricted) = fixture();
        let mut history = History::default();
        let future = Instant::now() + TTL;
        let mut open = restricted.clone();
        open.policies[0].policy.mode = Mode::Open;
        restricted.policies[0].policy.desired_revision = 2;
        assert!(history.validate(&registry, &open, future).is_some());
        assert!(history.validate(&registry, &restricted, future).is_some());
        assert!(history.validate(&registry, &open, future).is_none());
        open.policies[0].policy.desired_revision = 2;
        assert!(history.validate(&registry, &open, future).is_none());
        let mut withdrawn = restricted.clone();
        withdrawn.policies.clear();
        assert!(
            history
                .validate(&registry, &withdrawn, future)
                .unwrap()
                .is_empty()
        );
        assert!(history.validate(&registry, &open, future).is_none());
        let mut foreign = restricted.clone();
        foreign.policies[0].policy.binding_id = Uuid::new_v4().to_string();
        assert!(
            History::default()
                .validate(&registry, &foreign, future)
                .is_none()
        );
        foreign = restricted.clone();
        foreign.policies[0].endpoint.set_port(8780);
        assert!(history.validate(&registry, &foreign, future).is_none());
        let mut duplicate = restricted.clone();
        duplicate.policies.extend(restricted.policies.clone());
        assert!(history.validate(&registry, &duplicate, future).is_none());
        assert!(
            history
                .validate(&registry, &restricted, Instant::now())
                .is_none()
        );
    }

    #[test]
    fn bad_binding_withdraws_only_the_changed_world_without_renewing_its_peer() {
        let (registry, mut snapshot) = fixture();
        let second = registry.get("second").unwrap();
        let mut policy = snapshot.policies[0].policy.clone();
        policy.server_id = second.server_id.clone();
        policy.listener_port = second.listener_port;
        policy.binding_id = second.ip_acl_binding_id.clone().unwrap();
        snapshot.policies.push(Route::new(second, policy));
        let mut history = History::default();
        let deadline = Instant::now() + TTL;
        assert!(history.validate(&registry, &snapshot, deadline).is_some());
        snapshot.policies[0].policy.binding_id = Uuid::new_v4().to_string();
        assert!(history.validate(&registry, &snapshot, deadline).is_none());
        assert!(history.withdraw(&snapshot, "factory"));
        assert!(!history.withdraw(&snapshot, "second"));
    }

    #[test]
    fn all_128_full_policies_fit_the_snapshot_budget() {
        let (_, mut snapshot) = fixture();
        let mut route = snapshot.policies.pop().unwrap();
        route.policy.entries = (0..256)
            .map(|i| Entry {
                entry_id: Uuid::new_v4().to_string(),
                cidr: format!("222.222.222.{i}/32"),
                expires_at: Some("2030-01-01T00:00:00Z".into()),
            })
            .collect();
        for i in 0..MAX_LISTENERS {
            route.policy.server_id = format!("server-{i:033}");
            route.policy.listener_port = 65000 + i as u16;
            route.policy.binding_id = Uuid::new_v4().to_string();
            snapshot.policies.push(route.clone());
        }
        let bytes = serde_json::to_vec(&snapshot).unwrap();
        assert!(bytes.len() < MAX_BYTES);
        assert_eq!(
            serde_json::from_slice::<Snapshot>(&bytes)
                .unwrap()
                .policies
                .len(),
            128
        );
    }
}
