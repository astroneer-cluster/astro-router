use std::process::{Command, Output};

use serde_json::{Value, json};

const UID: &str = "84c0d959-a65d-40cd-bbc1-947991ebc532";
const V1: &str = "sha256:4f869d4f472e11047c633097472045c06dc51379a006ed8e6d6c83abffbf7171";
const V2: &str = "sha256:fab33c749ce1cb8ec352164d3ff82f4eb21d4685c6a0cbf3a931b608f66f2c2e";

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
    for (file, revision, port) in [
        ("reservations.json", V1, 8777),
        ("reservations-v2.json", V2, 35769),
    ] {
        let output = check(file, "contract-test", UID, revision);
        assert!(output.status.success(), "{output:?}");
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            json!({
                "slot_id": "slot-03",
                "endpoint": format!("192.0.2.3:{port}"),
                "listener_port": 18779,
                "game_service": "contract-test-game.astro-servers.svc",
                "game_service_port": 8778,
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
