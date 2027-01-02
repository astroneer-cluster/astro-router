use std::collections::VecDeque;
use std::sync::Mutex;

use serde_json::{Value, json};

use super::*;
use crate::domain::registry::Registry;

const START: &str = "2026-12-19T00:00:01Z";

fn running(uid: &str, started_at: &str) -> Workload {
    Workload::Running(GameInstance::new("factory", uid, started_at).unwrap())
}

struct FakeKubernetes(Mutex<VecDeque<Workload>>);

impl Workloads for FakeKubernetes {
    async fn read(&self, server: &Server) -> Result<Workload, Unavailable> {
        if server.server_id == "second" {
            return Ok(Workload::Stopped);
        }
        assert_eq!(server.server_id, "factory");
        self.0.lock().unwrap().pop_front().ok_or(Unavailable)
    }
}

struct FakeChecker(Option<Value>);

impl Health for FakeChecker {
    async fn status(&self, game: &GameInstance) -> Result<CheckerStatus, &'static str> {
        assert_eq!(game.server_id(), "factory");
        let sample = self.0.clone().ok_or("timeout")?;
        Ok(serde_json::from_value(sample).unwrap())
    }
}

fn ready() -> Value {
    json!({
        "server_id":"factory", "pod_uid":"podA", "world":{"name":"Factory"},
        "local":{
            "state":"ready", "udp_bound":true, "rcon_responded":true,
            "probe_started_at":"2026-12-19T00:00:02Z",
            "checked_at":"2026-12-19T00:00:03Z", "sample_age_ms":100
        }
    })
}

fn registry() -> Registry {
    Registry::parse(r#"{"servers":[
        {"server_id":"factory","policy":"always_on","endpoint":"192.0.2.1:8777","listener_port":18777},
        {"server_id":"second","policy":"on_demand","endpoint":"192.0.2.2:8777","listener_port":18778}
    ]}"#).unwrap()
}

#[tokio::test]
async fn two_servers_report_independent_state_policy_and_check_times() {
    let servers = registry();
    let workloads = FakeKubernetes(Mutex::new(
        [running("podA", START), running("podA", START)].into(),
    ));
    let checker = FakeChecker(Some(ready()));
    let status = read_status(servers.get("factory").unwrap(), &workloads, &checker)
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(status).unwrap(),
        json!({
            "server_id":"factory", "policy":"always_on", "desired_state":"running",
            "observed_state":"ready", "reason":"ready", "checked_at":"2026-12-19T00:00:03Z"
        })
    );
    let status = read_status(servers.get("second").unwrap(), &workloads, &checker)
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(status).unwrap(),
        json!({
            "server_id":"second", "policy":"on_demand", "desired_state":"stopped",
            "observed_state":"stopped", "reason":"scaled_down", "checked_at":null
        })
    );
}

#[tokio::test]
async fn rejects_replacement_or_restart_and_discards_a_sample_if_recheck_fails() {
    let servers = registry();
    let server = servers.get("factory").unwrap();
    let checker = FakeChecker(Some(ready()));
    for changed in [
        running("podB", START),
        running("podA", "2026-12-19T00:00:04Z"),
    ] {
        let workloads = FakeKubernetes(Mutex::new([running("podA", START), changed].into()));
        let status = read_status(server, &workloads, &checker).await.unwrap();
        assert_eq!(status.reason, "instance_changed");
        assert_eq!(status.observed_state, "starting");
        assert!(status.checked_at.is_none());
    }
    let workloads = FakeKubernetes(Mutex::new([running("podA", START)].into()));
    assert!(read_status(server, &workloads, &checker).await.is_err());
}

#[tokio::test]
async fn a_sample_can_expire_during_the_final_workload_read() {
    struct SlowKubernetes;
    impl Workloads for SlowKubernetes {
        async fn read(&self, _: &Server) -> Result<Workload, Unavailable> {
            tokio::time::sleep(std::time::Duration::from_millis(3)).await;
            Ok(running("podA", START))
        }
    }

    let servers = registry();
    let mut sample = ready();
    sample["local"]["sample_age_ms"] = json!(30_000);
    let status = read_status(
        servers.get("factory").unwrap(),
        &SlowKubernetes,
        &FakeChecker(Some(sample)),
    )
    .await
    .unwrap();
    assert_eq!(status.reason, "stale_sample");
    assert!(status.ready_instance.is_none());
}

#[tokio::test]
async fn distinguishes_unavailable_mismatched_stale_and_loading_checks() {
    let servers = registry();
    let mut mismatch = ready();
    mismatch["server_id"] = json!("second");
    let mut stale = ready();
    stale["local"]["sample_age_ms"] = json!(30001);
    let mut loading = ready();
    loading["local"]["state"] = json!("starting");
    let mut unhealthy = ready();
    unhealthy["local"]["rcon_responded"] = json!(false);
    for (sample, state, reason) in [
        (None, "unknown", "checker_unavailable"),
        (Some(mismatch), "unknown", "checker_mismatch"),
        (Some(stale), "unknown", "stale_sample"),
        (Some(loading), "starting", "world_loading"),
        (Some(unhealthy), "degraded", "unhealthy"),
    ] {
        let workloads = FakeKubernetes(Mutex::new(
            [running("podA", START), running("podA", START)].into(),
        ));
        let status = read_status(
            servers.get("factory").unwrap(),
            &workloads,
            &FakeChecker(sample),
        )
        .await
        .unwrap();
        assert_eq!(status.observed_state, state);
        assert_eq!(status.reason, reason);
    }
}
