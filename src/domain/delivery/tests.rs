use super::*;
use std::time::Duration;

fn route() -> Route {
    Route {
        server_id: "first".into(),
        registration_uid: "uid".into(),
        route_revision: format!("sha256:{}", "a".repeat(64)),
        listener_port: 35769,
        game_service_port: 35769,
        direct_ipv4: None,
    }
}

fn relay(uid: &str, ip: u8) -> Relay {
    Relay {
        uid: uid.into(),
        name: format!("relay-{uid}"),
        ip: [10, 42, 0, ip].into(),
    }
}

#[test]
fn direct_snapshot_preserves_translated_ports_without_relaxing_playit() {
    use serde_json::json;
    let registry = Registry::parse(include_str!("../../../tests/fixtures/registry.json")).unwrap();
    let playit = serde_json::to_value(route()).unwrap();
    assert!(playit.get("direct_ipv4").is_none());
    let mut first = playit.clone();
    first["listener_port"] = json!(18779);
    first["game_service_port"] = json!(8778);
    let valid = |items| {
        serde_json::from_value::<Vec<Route>>(items)
            .is_ok_and(|routes| valid_routes(&routes, &registry))
    };
    assert!(!valid(json!([first])));
    first["direct_ipv4"] = json!("192.0.2.3");
    assert!(valid(json!([first])));
    let mut second = first.clone();
    second["server_id"] = json!("another");
    second["registration_uid"] = json!("uid-b");
    second["listener_port"] = json!(18780);
    second["game_service_port"] = json!(8777);
    assert!(!valid(json!([first, second])));
    second["direct_ipv4"] = json!("192.0.2.4");
    assert!(valid(json!([first, second])));
    for (key, value) in [
        ("direct_ipv4", json!("192.0.2.1")),
        ("direct_ipv4", json!("0.0.0.0")),
        ("direct_ipv4", json!("224.0.0.1")),
        ("direct_ipv4", json!("127.0.0.1")),
        ("listener_port", json!(18777)),
        ("listener_port", json!(18779)),
        ("listener_port", json!(0)),
        ("game_service_port", json!(0)),
    ] {
        let mut invalid = second.clone();
        invalid[key] = value;
        assert!(!valid(json!([first, invalid])), "{key}");
    }
    let mut null = playit;
    null["direct_ipv4"] = json!(null);
    assert!(!valid(json!([null])));
}

#[test]
fn only_all_current_relays_with_live_single_use_receipts_install_a_route() {
    let now = Instant::now();
    let a = relay("a", 1);
    let b = relay("b", 2);
    let mut state = Delivery::default();
    let mut entry = Entry {
        route: route(),
        targets: Default::default(),
        resources: Default::default(),
    };
    let first = state.issue(vec![entry.clone()], &a, now);
    assert!(state.ack(&a, &first.snapshot_id, &first.receipt, now));
    assert!(!state.installed(&entry, now));
    entry.targets.extend([a.clone(), b.clone()]);
    let snapshot = state.issue(vec![entry.clone()], &a, now);
    assert!(!state.ack(&a, &first.snapshot_id, &first.receipt, now));
    assert!(!state.ack(&b, &snapshot.snapshot_id, &snapshot.receipt, now));
    assert!(state.ack(&a, &snapshot.snapshot_id, &snapshot.receipt, now));
    assert!(!state.ack(&a, &snapshot.snapshot_id, &snapshot.receipt, now));
    assert!(!state.installed(&entry, now));
    let other = state.issue(vec![entry.clone()], &b, now);
    assert_eq!(snapshot.snapshot_id, other.snapshot_id);
    assert!(state.ack(&b, &other.snapshot_id, &other.receipt, now));
    assert!(state.installed(&entry, now));
    assert_eq!(
        state.evidence(&entry, now),
        Some((snapshot.snapshot_id.as_str(), vec!["a", "b"]))
    );
    assert!(state.evidence(&entry, now + TTL).is_none());
    assert!(!Delivery::default().installed(&entry, now));
    assert!(!state.installed(&entry, now + TTL));
    assert!(!state.installed(&entry, now + TTL - REQUEST_TIMEOUT));
    let stale = state.issue(vec![entry.clone()], &a, now);
    assert!(!state.ack(&a, &stale.snapshot_id, &stale.receipt, now + TTL));
    entry.targets.remove(&b);
    entry.targets.insert(relay("replacement", 2));
    assert!(!state.installed(&entry, now + Duration::from_secs(1)));
    assert_ne!(
        snapshot.snapshot_id,
        state.issue(vec![entry], &a, now).snapshot_id
    );
}

#[test]
fn refuse_cross_world_or_duplicate_bindings() {
    let registry = Registry::parse(include_str!("../../../tests/fixtures/registry.json")).unwrap();
    let valid = route();
    assert!(valid_routes(std::slice::from_ref(&valid), &registry));
    let mut invalid = valid.clone();
    invalid.server_id = "factory".into();
    assert!(!valid_routes(&[invalid], &registry));
    assert!(!valid_routes(&[valid.clone(), valid.clone()], &registry));
    let mut wrong = valid;
    wrong.game_service_port = 8777;
    assert!(!valid_routes(&[wrong], &registry));
}
