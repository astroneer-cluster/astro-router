use std::process::{Command, Output};

use serde_json::{Value, json};

const UID: &str = "84c0d959-a65d-40cd-bbc1-947991ebc532";
const V1: &str = "sha256:4f869d4f472e11047c633097472045c06dc51379a006ed8e6d6c83abffbf7171";
const V2: &str = "sha256:58996174fa49988129b2eea84abb7183d2a5d6d31a5da8612d04ed2473145c8a";

#[test]
fn capabilities_reports_terminating_registration_support_without_cluster_access() {
    let output = Command::new(env!("CARGO_BIN_EXE_astro-router"))
        .env_clear()
        .arg("capabilities")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        output.stdout,
        b"skip-terminating-registrations/v1\nstatic-ip-acl/v1\n"
    );
    assert!(output.stderr.is_empty());
}

#[test]
fn resource_check_rejects_untrusted_paths_and_invalid_ports_before_cluster_access() {
    for (id, origin, port) in [
        ("../other", "pilot-relay", "35769"),
        ("pilot", "pilot-relay?watch=true", "35769"),
        ("pilot", "other.ns", "35769"),
        ("pilot", "pilot-relay", "0"),
        ("pilot", "pilot-relay", "65536"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_astro-router"))
            .env_clear()
            .args(["check-route-resources", id, origin, port])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains("invalid route inputs"));
    }
}

fn check(file: &str, id: &str, uid: &str, revision: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_astro-router"))
        .env_clear()
        .env("ROUTER_REGISTRY_FILE", "tests/fixtures/registry.json")
        .env("ROUTER_RESERVATIONS_FILE", format!("tests/fixtures/{file}"))
        .args(["check-route", id, uid, revision])
        .output()
        .unwrap()
}

#[test]
fn validates_the_shared_revisions_and_derives_only_the_candidate_target() {
    for (file, revision, port, listener, service) in [
        ("reservations.json", V1, 8777, 18779, 8778),
        ("reservations-v2.json", V2, 35769, 35769, 35769),
    ] {
        let output = check(file, "contract-test", UID, revision);
        assert!(output.status.success(), "{output:?}");
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            json!({
                "slot_id": "slot-03",
                "endpoint": format!("192.0.2.3:{port}"),
                "listener_port": listener,
                "game_service": "contract-test-game.astro-servers.svc",
                "game_service_port": service,
                "game_pod_port": port
            })
        );
    }
}

#[test]
fn denies_missing_files_legacy_owners_changed_uids_and_stale_revisions() {
    for (file, id, uid, revision, error) in [
        (
            "missing",
            "contract-test",
            UID,
            V2,
            "ROUTER_RESERVATIONS_FILE",
        ),
        ("reservations.json", "factory", UID, V1, "owner"),
        ("reservations-v2.json", "contract-test", "old", V2, "owner"),
        ("reservations-v2.json", "contract-test", UID, V1, "revision"),
    ] {
        let output = check(file, id, uid, revision);
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains(error), "{stderr}");
        assert!(!stderr.contains(uid));
    }
}
