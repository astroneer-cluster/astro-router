use super::*;
use crate::domain::acl::{Change, Mode};
use std::sync::atomic::{AtomicBool, Ordering};

struct Memory {
    value: Mutex<(String, usize)>,
    lost: AtomicBool,
}

impl Memory {
    fn new(lost: bool) -> Self {
        Self {
            value: Mutex::new((
                include_str!("../../../tests/fixtures/static-acl.json").into(),
                1,
            )),
            lost: AtomicBool::new(lost),
        }
    }
}

impl Store for Memory {
    type Version = usize;
    async fn read(&self, server: &Server) -> Result<(State, usize), Unavailable> {
        let (raw, version) = self.value.lock().await.clone();
        tokio::task::yield_now().await;
        Ok((State::load(&raw, server).map_err(|_| Unavailable)?, version))
    }
    async fn write(&self, _: &Server, state: &State, version: usize) -> Result<(), Unavailable> {
        let mut value = self.value.lock().await;
        if value.1 != version {
            return Err(Unavailable);
        }
        *value = (serde_json::to_string(state).unwrap(), version + 1);
        if self.lost.swap(false, Ordering::Relaxed) {
            return Err(Unavailable);
        }
        Ok(())
    }
    async fn instance(
        &self,
        pod: &Relay,
        _: &Registry,
        _: &str,
    ) -> Result<Option<(Instance, bool)>, Unavailable> {
        Ok(Some((
            Instance {
                pod: pod.clone(),
                container: "a".into(),
            },
            true,
        )))
    }
}

fn registry() -> Registry {
    Registry::parse(include_str!(
        "../../../tests/fixtures/static-acl-registry.json"
    ))
    .unwrap()
}

fn command(key: &str) -> Command {
    Command {
        actor: "operator".into(),
        key: key.into(),
        binding_id: "11111111-1111-4111-8111-111111111111".into(),
        revision: 1,
        action: Change::Set { mode: Mode::Open },
    }
}

#[tokio::test]
async fn concurrent_writers_use_original_version_and_a_lost_reply_is_replayable() {
    let app = Control::new(Memory::new(true), registry(), "node".into());
    let server = app.registry.get("factory").unwrap();
    let a = command("first");
    let b = command("other");
    let (left, right) = tokio::join!(app.policy(server, Some(&a)), app.policy(server, Some(&b)));
    let (accepted, stale, key) = if left.is_ok() {
        (left, right, a)
    } else {
        (right, left, b)
    };
    assert_eq!(stale.unwrap_err(), Error::Stale);
    let (state, status) = accepted.unwrap();
    assert_eq!(status, Status::Pending);
    assert_eq!(state.desired_revision, 2);
    let (raw, version) = app.store.value.lock().await.clone();
    assert_eq!(version, 2);
    let restarted = Control::new(Memory::new(false), registry(), "node".into());
    *restarted.store.value.lock().await = (raw, version);
    assert_eq!(restarted.policy(server, Some(&key)).await.unwrap().0, state);
    assert_eq!(restarted.store.value.lock().await.1, 2);
}

#[tokio::test]
async fn unavailable_world_is_withdrawn_and_commit_rejects_outstanding_receipt() {
    let app = Control::new(Memory::new(false), registry(), "node".into());
    let relay = Relay {
        name: "relay".into(),
        uid: "pod1".into(),
        ip: [10, 0, 0, 1].into(),
    };
    let instance = app.authenticate(&relay).await.unwrap().unwrap();
    let snapshot = app.snapshot(instance.clone()).await;
    assert_eq!(snapshot.policies.len(), 1);
    assert_eq!(snapshot.policies[0].policy.server_id, "factory");
    let missing = app.registry.get("second").unwrap();
    assert_eq!(
        app.policy(missing, None).await.unwrap_err(),
        Error::Unavailable
    );
    app.policy(
        app.registry.get("factory").unwrap(),
        Some(&command("change")),
    )
    .await
    .unwrap();
    assert!(
        !app.ack(&instance, &snapshot.snapshot_id, &snapshot.receipt)
            .await
    );
    let refreshed = app.snapshot(instance.clone()).await;
    assert_eq!(refreshed.policies[0].policy.desired_revision, 2);
    assert!(
        app.ack(&instance, &refreshed.snapshot_id, &refreshed.receipt)
            .await
    );
    assert!(
        !app.ack(&instance, &refreshed.snapshot_id, &refreshed.receipt)
            .await
    );
}
