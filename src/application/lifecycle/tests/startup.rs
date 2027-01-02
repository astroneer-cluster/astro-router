use super::*;
use serde_json::json;

#[derive(Clone, Copy)]
struct Sample {
    pod: &'static str,
    started: &'static str,
    age_ms: u64,
}

struct ServerDuringReplay {
    state: Lock<State>,
    current: Lock<Sample>,
    change: Lock<Option<Sample>>,
}

impl Workloads for ServerDuringReplay {
    async fn read(&self, _: &Server) -> Result<Workload, Unavailable> {
        let sample = *self.current.lock().unwrap();
        Ok(Workload::Running(
            GameInstance::new("factory", sample.pod, sample.started).unwrap(),
        ))
    }
}

impl Health for ServerDuringReplay {
    async fn status(&self, _: &GameInstance) -> Result<CheckerStatus, &'static str> {
        let sample = *self.current.lock().unwrap();
        Ok(serde_json::from_value(json!({
            "server_id":"factory", "pod_uid":sample.pod,"world":{"name":"factory"},
            "local":{"state":"ready","udp_bound":true,"rcon_responded":true,
                "checked_at":"2026-12-19T00:00:04Z","probe_started_at":"2026-12-19T00:00:03Z",
                "sample_age_ms":sample.age_ms}
        }))
        .unwrap())
    }
}

impl Platform for ServerDuringReplay {
    type Version = State;
    async fn load(&self, _: &Server) -> Result<(State, State), Unavailable> {
        let change = self.change.lock().unwrap().take();
        if let Some(change) = change {
            // The first load is the replay, holding the server lock. Let the
            // worker finish its probe before the game or checker changes.
            tokio::task::yield_now().await;
            *self.current.lock().unwrap() = change;
        }
        let state = self.state.lock().unwrap().clone();
        Ok((state.clone(), state))
    }

    async fn save(&self, _: &Server, state: &State, previous: State) -> Result<(), Unavailable> {
        let mut saved = self.state.lock().unwrap();
        assert!(*saved == previous);
        *saved = state.clone();
        Ok(())
    }

    async fn scale(&self, _: &Server, _: Action) -> Result<(), Unavailable> {
        panic!("the game is already running")
    }
}

#[tokio::test]
async fn replay_contention_discards_ready_even_without_a_configmap_write() {
    let registry = Registry::parse(r#"{"servers":[{"server_id":"factory","policy":"on_demand","endpoint":"192.0.2.1:8777","listener_port":18777}]}"#).unwrap();
    let server = registry.get("factory").unwrap();
    let original = Sample {
        pod: "pod",
        started: "2026-12-19T00:00:00Z",
        age_ms: 10,
    };
    for change in [
        Sample {
            pod: "new",
            ..original
        },
        Sample {
            started: "2026-12-19T00:00:02Z",
            ..original
        },
        Sample {
            age_ms: 30_001,
            ..original
        },
    ] {
        let mut state = State::automatic("factory");
        let op = state.submit("actor", "key", Action::Start, now()).unwrap();
        state.advance(Action::Start, Actual::Stopped, now());
        let platform = ServerDuringReplay {
            state: Lock::new(state.clone()),
            current: Lock::new(original),
            change: Lock::new(Some(change)),
        };
        let worker = Lifecycle::default();
        let (replay, tick) = tokio::join!(
            biased;
            worker.submit(&platform, server, "actor", "key", Action::Start),
            worker.reconcile(&platform, server, &platform),
        );
        assert_eq!(replay.unwrap().operation_id, op.operation_id);
        tick.unwrap();
        assert!(*platform.state.lock().unwrap() == state);

        let restarted = Lifecycle::default();
        if change.age_ms > 30_000 {
            restarted
                .reconcile(&platform, server, &platform)
                .await
                .unwrap();
            assert!(*platform.state.lock().unwrap() == state);
            platform.current.lock().unwrap().age_ms = 10;
        }
        restarted
            .reconcile(&platform, server, &platform)
            .await
            .unwrap();
        let saved = platform.state.lock().unwrap();
        assert_eq!(
            saved.lookup("actor", &op.operation_id).unwrap().state,
            Phase::Succeeded
        );
    }
}
