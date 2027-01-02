//! Isolated relay experiment. The controller and route inventory are fixtures.
//! No test endpoint is published. All game and client datagrams use real UDP.
use std::{collections::HashMap,net::SocketAddr,time::{Duration,Instant}};
use tokio::net::UdpSocket;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct FlowKey {
    world: usize,
    client: SocketAddr,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Grant {
    generation: u64,
    epoch: u64,
    frontend: usize,
    revision: u64,
    expires: Instant,
}

struct Owner {
    generation: u64,
    revision: u64,
    expires: Instant,
    routes: HashMap<FlowKey, Grant>,
}

impl Owner {
    fn new(now: Instant) -> Self {
        Self { generation: 1, revision: 1, expires: now + Duration::from_secs(10), routes: HashMap::new() }
    }

    fn authorize(&mut self, key: FlowKey, grant: Grant, now: Instant) -> bool {
        self.routes.insert(key, grant);
        true
    }
}

#[test]
fn rejects_retired_frontends_expired_grants_and_wrong_routes() {
    let now = Instant::now();
    let mut owner = Owner::new(now);
    let key = FlowKey { world: 0, client: "127.0.0.1:43000".parse().unwrap() };
    let old = Grant { generation: 1, epoch: 1, frontend: 0, revision: 1, expires: now + Duration::from_secs(5) };
    let current = Grant { frontend: 1, epoch: 2, ..old };
    assert!(owner.authorize(key, old, now));
    assert!(owner.authorize(key, current, now));
    assert!(!owner.authorize(key, old, now));
    assert!(!owner.authorize(key, Grant { frontend: 0, ..current }, now));
    assert!(!owner.authorize(key, Grant { generation: 0, ..current }, now));
    assert!(!owner.authorize(key, Grant { revision: 0, ..current }, now));
    assert!(!owner.authorize(key, current, current.expires));
    let longer = Grant { expires: now + Duration::from_secs(20), ..current };
    assert!(!owner.authorize(key, longer, owner.expires));
}
