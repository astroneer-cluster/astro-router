use std::sync::{
    Mutex as Lock,
    atomic::{AtomicUsize, Ordering},
};

use super::*;
use crate::domain::{CheckerStatus, GameInstance, lifecycle::Phase, registry::Registry};

mod recovery;
mod startup;

struct Fake {
    state: Lock<State>,
    scale_calls: AtomicUsize,
}

impl Workloads for Fake {
    async fn read(&self, _: &Server) -> Result<Workload, Unavailable> {
        if self.scale_calls.load(Ordering::Relaxed) == 0 {
            return Ok(Workload::Stopped);
        }
        Ok(Workload::Running(
            GameInstance::new("factory", "pod", "2026-12-19T00:00:00Z").unwrap(),
        ))
    }
}

impl Platform for Fake {
    type Version = ();
    async fn load(&self, _: &Server) -> Result<(State, ()), Unavailable> {
        Ok((self.state.lock().unwrap().clone(), ()))
    }
    async fn save(&self, _: &Server, state: &State, _: ()) -> Result<(), Unavailable> {
        *self.state.lock().unwrap() = state.clone();
        Ok(())
    }
    async fn scale(&self, _: &Server, action: Action) -> Result<(), Unavailable> {
        assert_eq!(action, Action::Start);
        self.scale_calls.fetch_add(1, Ordering::Relaxed);
        // Simulate an applied scale with a lost response.
        Err(Unavailable)
    }
}

struct Checker(bool);

impl Health for Checker {
    async fn status(&self, _: &GameInstance) -> Result<CheckerStatus, &'static str> {
        if !self.0 {
            return Err("checker unavailable");
        }
        Ok(serde_json::from_value(serde_json::json!({
            "server_id":"factory", "pod_uid":"pod","world":{"name":"factory"},
            "local":{"state":"ready","udp_bound":true,"rcon_responded":true,
                "checked_at":"2026-12-19T00:00:02Z","probe_started_at":"2026-12-19T00:00:01Z",
                "sample_age_ms":25}
        }))
        .unwrap())
    }
}

const PROTECTED: &str = r#"{"servers":[{"server_id":"factory","policy":"always_on",
    "endpoint":"192.0.2.1:8777","listener_port":18777,
    "recovery":{"authority":"storage-a","max_age_seconds":15}}]}"#;

#[tokio::test]
async fn missing_writer_history_holds_automatic_and_manual_starts_until_deadline() {
    let registry = Registry::parse(PROTECTED).unwrap();
    let server = registry.get("factory").unwrap();
    let platform = Fake {
        state: Lock::new(
            serde_json::from_str(r#"{"server_id":"factory","intent":"automatic","operations":[]}"#)
                .unwrap(),
        ),
        scale_calls: AtomicUsize::new(0),
    };
    let worker = Lifecycle::default();
    worker
        .reconcile(&platform, server, &Checker(true))
        .await
        .unwrap();
    let id = worker
        .submit(&platform, server, "actor", "start", Action::Start)
        .await
        .unwrap()
        .operation_id;
    worker
        .reconcile(&platform, server, &Checker(true))
        .await
        .unwrap();
    assert_eq!(platform.scale_calls.load(Ordering::Relaxed), 0);
    assert!(
        read_status(server, &platform, &Checker(true))
            .await
            .is_err()
    );
    let mut saved = serde_json::to_value(&*platform.state.lock().unwrap()).unwrap();
    assert_eq!(saved["attempts"], 0);
    saved["operations"][0]["deadline"] = 1.into();
    *platform.state.lock().unwrap() = serde_json::from_value(saved).unwrap();
    worker
        .reconcile(&platform, server, &Checker(true))
        .await
        .unwrap();
    let operation = worker
        .lookup(&platform, server, "actor", &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation.reason.as_deref(), Some("startup_timeout"));
    assert_eq!(platform.scale_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn concurrent_starts_and_ambiguous_scale_survive_controller_restart() {
    let registry = Registry::parse(r#"{"servers":[{"server_id":"factory","policy":"on_demand","endpoint":"192.0.2.1:8777","listener_port":18777}]}"#).unwrap();
    let server = registry.get("factory").unwrap();
    let platform = Fake {
        state: Lock::new(
            serde_json::from_str(r#"{"server_id":"factory","intent":"automatic","operations":[]}"#)
                .unwrap(),
        ),
        scale_calls: AtomicUsize::new(0),
    };
    let worker = Lifecycle::default();
    let (a, b) = tokio::join!(
        worker.submit(&platform, server, "actor", "a", Action::Start),
        worker.submit(&platform, server, "actor", "b", Action::Start),
    );
    let id = a.unwrap().operation_id;
    assert_eq!(id, b.unwrap().operation_id);
    assert!(
        worker
            .reconcile(&platform, server, &Checker(false))
            .await
            .is_err()
    );
    assert_eq!(platform.scale_calls.load(Ordering::Relaxed), 1);
    let restarted = Lifecycle::default();
    restarted
        .reconcile(&platform, server, &Checker(false))
        .await
        .unwrap();
    assert_eq!(
        platform
            .state
            .lock()
            .unwrap()
            .lookup("actor", &id)
            .unwrap()
            .state,
        Phase::Running
    );
    restarted
        .reconcile(&platform, server, &Checker(true))
        .await
        .unwrap();
    assert_eq!(
        platform
            .state
            .lock()
            .unwrap()
            .lookup("actor", &id)
            .unwrap()
            .state,
        Phase::Succeeded
    );
    assert_eq!(platform.scale_calls.load(Ordering::Relaxed), 1);
}
