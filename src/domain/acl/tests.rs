use super::*;
use crate::domain::registry::Registry;
use serde_json::json;

const SEED: &str = include_str!("../../../tests/fixtures/static-acl.json");
const EXPIRY: &str = "2030-01-01T00:00:00Z";

fn submit(
    state: &mut State,
    key: &str,
    revision: u64,
    action: Change,
    now: i64,
) -> Result<bool, Error> {
    let command = Command {
        actor: "operator".into(),
        key: key.into(),
        binding_id: state.policy.binding_id.clone(),
        revision,
        action,
    };
    state.mutate(&command, now)
}

#[test]
fn normalize_validate_and_reject_duplicate_or_stale_commands() {
    assert_eq!(normalize("203.0.113.7").unwrap(), "203.0.113.7/32");
    assert_eq!(normalize("198.51.100.11/29").unwrap(), "198.51.100.8/29");
    for bad in [
        "0.0.0.0/0",
        "127.0.0.01",
        "::1",
        "192.0.2.9/01",
        "192.0.2.9/+1",
        "192.0.2.9/33",
        "192.0.2.9/",
        " 192.0.2.9",
    ] {
        assert_eq!(normalize(bad), Err(Error::Invalid));
    }
    for bad in [
        "2030-01-01T00:00:00+00:00",
        "2030-01-01T00:00:00.0Z",
        "2030-02-30T01:02:03Z",
        "2030-01-01T00:00:60Z",
    ] {
        assert!(timestamp(bad).is_none());
    }
    let mut state: State = serde_json::from_str(SEED).unwrap();
    let change = Change::Add {
        cidr: "203.0.113.7/32".into(),
        expires_at: Some(EXPIRY.into()),
    };
    let now = timestamp(EXPIRY).unwrap();
    assert_eq!(
        submit(&mut state, "A", 1, change.clone(), now),
        Err(Error::Invalid)
    );
    assert_eq!(
        submit(&mut state, "A", 1, change.clone(), now - 1),
        Ok(true)
    );
    let id = state.policy.entries[0].entry_id.clone();
    let mut state: State = serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    assert_eq!(submit(&mut state, "A", 1, change.clone(), now), Ok(false));
    assert_eq!(state.policy.entries[0].entry_id, id);
    assert_eq!(
        submit(&mut state, "A", 2, change.clone(), now),
        Err(Error::KeyConflict)
    );
    assert_eq!(
        submit(&mut state, "B", 2, change.clone(), now - 1),
        Err(Error::Conflict)
    );
    let remove = Change::Remove { entry_id: id };
    assert_eq!(
        submit(&mut state, "C", 1, remove.clone(), now),
        Err(Error::Stale)
    );
    assert_eq!(submit(&mut state, "C", 2, remove.clone(), now), Ok(true));
    assert_eq!(submit(&mut state, "C", 2, remove, now), Ok(false));
    assert_eq!(submit(&mut state, "A", 1, change, now), Err(Error::Stale));
    assert!(state.policy.entries.is_empty());
    assert_eq!(state.policy.desired_revision, 3);
}

#[test]
fn reject_corrupt_or_reassigned_storage() {
    let registry = Registry::parse(include_str!(
        "../../../tests/fixtures/static-acl-registry.json"
    ))
    .unwrap();
    let server = registry.get("factory").unwrap();
    let state = State::load(SEED, server).unwrap();
    assert!(state.policy.matches(server));
    assert!(State::load(SEED, registry.get("second").unwrap()).is_err());
    for (field, value) in [
        ("listener_port", json!(8778)),
        ("server_id", json!("other")),
        ("binding_id", json!("22222222-2222-4222-8222-222222222222")),
        ("desired_revision", json!(0)),
        ("desired_revision", json!(MAX_REVISION + 1)),
        ("unexpected", json!("open")),
        ("mode", json!("invalid")),
        (
            "entries",
            json!([{"cidr":"192.0.2.1/24","entry_id":"aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa","expires_at":null}]),
        ),
    ] {
        let mut bad: serde_json::Value = serde_json::from_str(SEED).unwrap();
        bad[field] = value;
        assert!(State::load(&bad.to_string(), server).is_err(), "{field}");
    }
}

#[test]
fn same_mode_and_bounded_retries() {
    let mut state: State = serde_json::from_str(SEED).unwrap();
    let mode = Change::Set {
        mode: Mode::Allowlist,
    };
    for i in 0..512 {
        assert_eq!(
            submit(&mut state, &format!("mode-{i}"), 1, mode.clone(), 1),
            Ok(true)
        );
    }
    assert_eq!(state.policy.desired_revision, 1);
    assert_eq!(submit(&mut state, "mode-0", 1, mode.clone(), 1), Ok(false));
    assert_eq!(
        submit(&mut state, "new", 1, mode.clone(), 1),
        Err(Error::Unavailable)
    );
    assert_eq!(submit(&mut state, "new", 1, mode, 86401), Ok(true));
    assert_eq!(state.replays.len(), 1);
}

#[test]
fn bounded_policy_rejects_an_extra_network_and_retains_expired_rows() {
    let mut state: State = serde_json::from_str(SEED).unwrap();
    let expiry = timestamp(EXPIRY).unwrap();
    for i in 0..256 {
        let change = Change::Add {
            cidr: format!("192.0.2.{i}/32"),
            expires_at: Some(EXPIRY.into()),
        };
        assert_eq!(
            submit(&mut state, &format!("entry-{i}"), i + 1, change, expiry - 1),
            Ok(true)
        );
    }
    let extra = Change::Add {
        cidr: "198.51.100.1/32".into(),
        expires_at: None,
    };
    assert_eq!(
        submit(&mut state, "extra", 257, extra, expiry),
        Err(Error::Conflict)
    );
    assert!(serde_json::to_vec(&state.policy).unwrap().len() < 64 * 1024);
    let mut bad = serde_json::to_value(&state).unwrap();
    bad["entries"][0]
        .as_object_mut()
        .unwrap()
        .remove("expires_at");
    assert!(serde_json::from_value::<State>(bad).is_err());
    state.policy.desired_revision = MAX_REVISION;
    assert_eq!(
        submit(
            &mut state,
            "overflow",
            MAX_REVISION,
            Change::Set { mode: Mode::Open },
            expiry
        ),
        Err(Error::Unavailable)
    );
}
