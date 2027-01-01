use super::*;
use serde_json::{Value, json};

fn proof() -> Value {
    json!({
        "authority":"storage-a",
        "attempt":{
            "id":"aaaabbbb-1111-4444-bbbb-888888888888", "server_id":"factory",
            "volume":{"statefulset_uid":"set", "pvc_uid":"claim", "pv_uid":"volume",
                "driver":"csi", "handle":"world"},
            "previous":{"node_name":"old", "node_uid":"node-a", "pod_uid":"pod-a"},
            "previous_generation":6
        },
        "grant":{"generation":7, "effective_at":100,
            "target":{"node_name":"new", "node_uid":"node-b", "pod_uid":"pod"}},
        "observed_at":now()
    })
}

fn writer_state() -> State {
    serde_json::from_value(json!({
        "server_id":"factory", "intent":"automatic", "operations":[],
        "recovery":{
            "policy":{"authority":"storage-a","max_age_seconds":15},
            "attempt":proof()["attempt"]
        }
    }))
    .unwrap()
}

#[test]
fn first_writer_is_recognized_only_on_its_enrolled_claim_and_generation() {
    let mut saved = serde_json::to_value(writer_state()).unwrap();
    saved["recovery"]["attempt"]["previous_generation"] = json!(1);
    let state: State = serde_json::from_value(saved).unwrap();
    let history = state.recovery.unwrap();
    let game = GameInstance::new("factory", "pod-a", "2026-12-19T00:00:00Z").unwrap();
    let mut mounted = json!({
        "volume":proof()["attempt"]["volume"],
        "writer":proof()["attempt"]["previous"],
        "generation":1
    });
    assert!(history.mounted(&serde_json::from_value(mounted.clone()).unwrap(), &game));
    mounted["generation"] = json!(2);
    assert!(!history.mounted(&serde_json::from_value(mounted).unwrap(), &game));
}

#[test]
fn authenticated_observation_must_be_complete_and_consistent_with_the_grant() {
    let history = writer_state().recovery.unwrap();
    let evidence = proof();
    let mut data = json!({
        "observed_at":evidence["observed_at"],
        "evidence":evidence,
        "mount":{"volume":evidence["attempt"]["volume"],
            "writer":evidence["grant"]["target"],"generation":7}
    });
    let accepts =
        |data| serde_json::from_value::<Snapshot>(data).is_ok_and(|s| s.accepted(&history, now()));
    assert!(accepts(data.clone()));
    for (field, value) in [
        ("/mount/generation", json!(6)),
        ("/mount/writer/pod_uid", json!("other")),
        ("/mount/volume/handle", json!("other")),
        (
            "/observed_at",
            json!(evidence["observed_at"].as_i64().unwrap() - 1),
        ),
        ("/evidence", Value::Null),
    ] {
        let mut invalid = data.clone();
        *invalid.pointer_mut(field).unwrap() = value;
        assert!(!accepts(invalid), "{field}");
    }
    data["mount"] = Value::Null;
    assert!(accepts(data.clone()));
    data.as_object_mut().unwrap().remove("mount");
    assert!(!accepts(data));
}

#[test]
fn persisted_recovery_requires_a_pre_loss_identity_and_a_monotonic_grant() {
    let mut saved = serde_json::to_value(writer_state()).unwrap();
    saved["recovery"]["admitted"] = proof()["grant"].clone();
    let restored: State = serde_json::from_value(saved.clone()).unwrap();
    assert!(restored.valid_for("factory"));
    let history = restored.recovery.unwrap();
    let mut change = proof();
    change["grant"]["target"]["pod_uid"] = json!("replacement-on-node-b");
    let accepts = |v| history.accepts(&serde_json::from_value(v).unwrap(), now());
    assert!(!accepts(change.clone()));
    change["grant"]["generation"] = json!(8);
    assert!(accepts(change.clone()));
    change["grant"]["target"] = json!({"node_name":"third","node_uid":"node-c","pod_uid":"pod-c"});
    assert!(accepts(change.clone()));
    change["grant"]["target"] =
        json!({"node_name":"old","node_uid":"node-a","pod_uid":"new-on-original"});
    assert!(!accepts(change));
    for path in [
        "/recovery/attempt/id",
        "/recovery/attempt/volume/pv_uid",
        "/recovery/attempt/previous/node_uid",
        "/recovery/admitted/target/pod_uid",
    ] {
        let mut invalid = saved.clone();
        *invalid.pointer_mut(path).unwrap() = json!("");
        assert!(
            !serde_json::from_value::<State>(invalid)
                .unwrap()
                .valid_for("factory")
        );
    }
    saved["recovery"] = Value::Null;
    assert!(serde_json::from_value::<State>(saved).is_err());
}

#[test]
fn exclusion_must_identify_the_attempt_writer_volume_and_fresh_generation() {
    let history = writer_state().recovery.unwrap();
    let at = now();
    let accepts = |data| history.accepts(&serde_json::from_value(data).unwrap(), at);
    let mut good = proof();
    good["observed_at"] = json!(at - 15);
    assert!(accepts(good.clone()));
    for (path, value) in [
        ("/authority", json!("other")),
        ("/attempt/id", json!("other")),
        ("/attempt/server_id", json!("second")),
        ("/attempt/previous/pod_uid", json!("foreign-pod")),
        ("/attempt/previous/node_uid", json!("foreign-node")),
        ("/attempt/previous/node_name", json!("foreign-name")),
        ("/attempt/volume/statefulset_uid", json!("other-set")),
        ("/attempt/volume/pvc_uid", json!("other-claim")),
        ("/attempt/volume/pv_uid", json!("other-volume")),
        ("/attempt/volume/driver", json!("other-driver")),
        ("/attempt/volume/handle", json!("other-world")),
        ("/grant/generation", json!(6)),
        ("/grant/target/pod_uid", json!("pod-a")),
        ("/grant/target/node_uid", json!("node-a")),
        ("/grant/target/node_name", json!("old")),
        ("/grant/effective_at", json!(at)),
        ("/observed_at", json!(at - 16)),
        ("/observed_at", json!(at + 1)),
    ] {
        let mut bad = good.clone();
        *bad.pointer_mut(path).unwrap() = value;
        assert!(!accepts(bad), "{path}");
    }
}

struct Replica {
    state: Lock<State>,
    live_uid: Lock<Option<String>>,
    proof: Lock<Option<Value>>,
    mount: Lock<Option<Value>>,
    starts: AtomicUsize,
}

impl Replica {
    fn new() -> Self {
        Self {
            state: Lock::new(writer_state()),
            live_uid: Lock::new(None),
            proof: Lock::new(Some(proof())),
            mount: Lock::new(None),
            starts: AtomicUsize::new(0),
        }
    }

    fn attach(&self) {
        *self.mount.lock().unwrap() = Some(json!({
            "volume":proof()["attempt"]["volume"],
            "writer":proof()["grant"]["target"],
            "generation":7
        }));
    }
}

#[test]
fn only_the_current_writer_without_pending_work_can_skip_an_idle_tick() {
    let mut state = writer_state();
    assert_eq!(state.idle_writer_uid(), Some("pod-a"));
    state.recovery.as_mut().unwrap().admitted =
        Some(serde_json::from_value(proof()["grant"].clone()).unwrap());
    assert_eq!(state.idle_writer_uid(), Some("pod"));
    state.submit("actor", "key", Action::Start, now()).unwrap();
    assert_eq!(state.idle_writer_uid(), None);
    state.advance(
        Action::Start,
        crate::domain::lifecycle::Actual::Unready,
        now() + 901,
    );
    assert_eq!(state.idle_writer_uid(), None);
    for intent in [Intent::Stopped, Intent::Maintenance] {
        let mut state = writer_state();
        state.intent = intent;
        assert_eq!(state.idle_writer_uid(), None);
    }
}

#[tokio::test]
async fn standby_replays_stop_and_interrupts_maintenance_without_starting_a_replacement() {
    let registry = Registry::parse(PROTECTED).unwrap();
    let server = registry.get("factory").unwrap();
    for (action, expected) in [
        (Action::Stop, Phase::Succeeded),
        (Action::Start, Phase::Interrupted),
    ] {
        let platform = Replica::new();
        let operation = Lifecycle::default()
            .submit(&platform, server, "actor", "request", action)
            .await
            .unwrap();
        if action == Action::Start {
            platform.state.lock().unwrap().intent = Intent::Maintenance;
        }
        let standby = Lifecycle::default();
        standby
            .reconcile(&platform, server, &Checker(true))
            .await
            .unwrap();
        let replay = standby
            .submit(&platform, server, "actor", "request", action)
            .await
            .unwrap();
        assert_eq!(operation.operation_id, replay.operation_id);
        assert_eq!(replay.state, expected);
        assert_eq!(platform.starts.load(Ordering::Relaxed), 0);
        assert!(
            Lifecycle::status(&platform, server, &Checker(true))
                .await
                .is_err()
        );
    }
}

impl Workloads for Replica {
    async fn read(&self, _: &Server) -> Result<Workload, Unavailable> {
        if self.mount.lock().unwrap().is_some() {
            Ok(Workload::Running(
                GameInstance::new("factory", "pod", "2026-12-19T00:00:00Z").unwrap(),
            ))
        } else {
            Ok(Workload::Stopped)
        }
    }
}

impl Platform for Replica {
    type Version = State;
    async fn unchanged_writer(&self, _: &Server, uid: &str) -> Result<bool, Unavailable> {
        Ok(self.live_uid.lock().unwrap().as_deref() == Some(uid))
    }
    async fn load(&self, _: &Server) -> Result<(State, State), Unavailable> {
        let state = self.state.lock().unwrap().clone();
        Ok((state.clone(), state))
    }
    async fn save(&self, _: &Server, state: &State, previous: State) -> Result<(), Unavailable> {
        let mut current = self.state.lock().unwrap();
        if *current != previous {
            return Err(Unavailable);
        }
        *current = serde_json::from_slice(&serde_json::to_vec(state).unwrap()).unwrap();
        assert!(current.valid_for("factory"));
        Ok(())
    }
    async fn scale(&self, _: &Server, _: Action) -> Result<(), Unavailable> {
        panic!("unfenced scale")
    }
    async fn recovery(
        &self,
        _: &Server,
        _: &History,
        _: Option<&GameInstance>,
    ) -> Result<Snapshot, Unavailable> {
        let current = self.proof.lock().unwrap().clone().ok_or(Unavailable)?;
        Ok(Snapshot {
            observed_at: current["observed_at"].as_i64().unwrap(),
            evidence: Some(serde_json::from_value(current).unwrap()),
            mount: serde_json::from_value(self.mount.lock().unwrap().clone().into()).unwrap(),
        })
    }
    async fn start_replacement(&self, _: &Server, history: &History) -> Result<(), Unavailable> {
        assert!(history.admitted.is_some());
        assert!(self.state.lock().unwrap().recovery.as_ref() == Some(history));
        self.starts.fetch_add(1, Ordering::Relaxed);
        self.attach();
        Err(Unavailable) // The response was lost after the attachment.
    }
}

#[tokio::test]
async fn idle_tick_skips_only_the_recorded_pod_and_cannot_authorize_status_or_a_start() {
    let registry = Registry::parse(PROTECTED).unwrap();
    let server = registry.get("factory").unwrap();
    let platform = Replica::new();
    let worker = Lifecycle::default();
    platform.attach();
    *platform.live_uid.lock().unwrap() = Some("pod-a".into());
    worker
        .reconcile(&platform, server, &Checker(true))
        .await
        .unwrap();
    assert!(
        platform
            .state
            .lock()
            .unwrap()
            .recovery
            .as_ref()
            .unwrap()
            .admitted
            .is_none()
    );
    assert!(
        Lifecycle::status(&platform, server, &Checker(true))
            .await
            .is_err()
    );

    *platform.live_uid.lock().unwrap() = Some("pod".into());
    worker
        .reconcile(&platform, server, &Checker(true))
        .await
        .unwrap();
    assert!(
        platform
            .state
            .lock()
            .unwrap()
            .recovery
            .as_ref()
            .unwrap()
            .admitted
            .is_some()
    );
    let op = worker
        .submit(&platform, server, "actor", "key", Action::Start)
        .await
        .unwrap();
    worker
        .reconcile(&platform, server, &Checker(false))
        .await
        .unwrap();
    assert!(platform.state.lock().unwrap().active().is_some());
    worker
        .reconcile(&platform, server, &Checker(true))
        .await
        .unwrap();
    assert_eq!(
        worker
            .lookup(&platform, server, "actor", &op.operation_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        Phase::Succeeded
    );
}

#[tokio::test]
async fn expired_operation_or_changed_policy_cannot_be_revived_by_a_healthy_replacement() {
    let registry = Registry::parse(PROTECTED).unwrap();
    let server = registry.get("factory").unwrap();
    let platform = Replica::new();
    let worker = Lifecycle::default();
    platform.attach();
    worker
        .reconcile(&platform, server, &Checker(true))
        .await
        .unwrap();
    let other = Registry::parse(&PROTECTED.replace("storage-a", "storage-b")).unwrap();
    assert!(
        Lifecycle::status(&platform, other.get("factory").unwrap(), &Checker(true))
            .await
            .is_err()
    );
    platform
        .state
        .lock()
        .unwrap()
        .submit("actor", "old", Action::Start, now() - 901)
        .unwrap();
    worker
        .reconcile(&platform, server, &Checker(true))
        .await
        .unwrap();
    assert!(platform.state.lock().unwrap().exhausted());
    assert!(
        Lifecycle::status(&platform, server, &Checker(true))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn replay_after_lost_scale_requires_the_same_grant_and_current_game() {
    let registry = Registry::parse(PROTECTED).unwrap();
    let server = registry.get("factory").unwrap();
    let platform = Replica::new();
    let worker = Lifecycle::default();
    let start = worker
        .submit(&platform, server, "actor", "start", Action::Start)
        .await
        .unwrap();
    worker
        .reconcile(&platform, server, &Checker(true))
        .await
        .unwrap();
    assert_eq!(platform.starts.load(Ordering::Relaxed), 0);
    assert!(
        worker
            .reconcile(&platform, server, &Checker(true))
            .await
            .is_err()
    );
    let leader = Lifecycle::default();
    let replay = leader
        .submit(&platform, server, "actor", "start", Action::Start)
        .await
        .unwrap();
    assert_eq!(replay.operation_id, start.operation_id);
    let mut conflict = proof();
    conflict["grant"]["target"]["pod_uid"] = json!("other-pod");
    for evidence in [None, Some(conflict)] {
        *platform.proof.lock().unwrap() = evidence;
        leader
            .reconcile(&platform, server, &Checker(true))
            .await
            .unwrap();
        assert!(
            Lifecycle::status(&platform, server, &Checker(true))
                .await
                .is_err()
        );
        assert!(platform.state.lock().unwrap().active().is_some());
    }
    *platform.proof.lock().unwrap() = Some(proof());
    for (path, value) in [
        ("/volume/handle", json!("other-world")),
        ("/writer/node_uid", json!("node-a")),
        ("/writer/pod_uid", json!("pod-a")),
        ("/generation", json!(6)),
    ] {
        *platform
            .mount
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .pointer_mut(path)
            .unwrap() = value;
        assert!(
            Lifecycle::status(&platform, server, &Checker(true))
                .await
                .is_err(),
            "{path}"
        );
        platform.attach();
    }
    leader
        .reconcile(&platform, server, &Checker(false))
        .await
        .unwrap();
    assert!(platform.state.lock().unwrap().active().is_some());
    leader
        .reconcile(&platform, server, &Checker(true))
        .await
        .unwrap();
    let completed = leader
        .lookup(&platform, server, "actor", &start.operation_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed.state, Phase::Succeeded);
    assert_eq!(platform.starts.load(Ordering::Relaxed), 1);
    assert_eq!(
        Lifecycle::status(&platform, server, &Checker(true))
            .await
            .unwrap()
            .observed_state,
        "ready"
    );
}

struct ChangeDuringProbe<'a>(&'a Replica, fn(&Replica));

impl Health for ChangeDuringProbe<'_> {
    async fn status(&self, game: &GameInstance) -> Result<CheckerStatus, &'static str> {
        (self.1)(self.0);
        Checker(true).status(game).await
    }
}

#[tokio::test]
async fn replacement_loses_readiness_on_leadership_loss_retarget_or_operator_change() {
    let registry = Registry::parse(PROTECTED).unwrap();
    let server = registry.get("factory").unwrap();
    let platform = Replica::new();
    platform.attach();
    Lifecycle::default()
        .reconcile(&platform, server, &Checker(true))
        .await
        .unwrap();
    let changes: [fn(&Replica); 5] = [
        |p| *p.proof.lock().unwrap() = None,
        |p| p.proof.lock().unwrap().as_mut().unwrap()["grant"]["generation"] = json!(8),
        |p| p.mount.lock().unwrap().as_mut().unwrap()["writer"]["pod_uid"] = json!("other"),
        |p| p.state.lock().unwrap().intent = Intent::Stopped,
        |p| p.state.lock().unwrap().intent = Intent::Maintenance,
    ];
    for change in changes {
        assert!(
            Lifecycle::status(&platform, server, &ChangeDuringProbe(&platform, change))
                .await
                .is_err()
        );
        *platform.proof.lock().unwrap() = Some(proof());
        platform.attach();
        platform.state.lock().unwrap().intent = Intent::Automatic;
    }
}
