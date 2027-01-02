use serde_json::{Value, json};

use super::{API, Kubernetes, Server, Unavailable, set_url, token, version};
use crate::{
    application::lifecycle::Platform,
    domain::lifecycle::{
        Action, State,
        recovery::{History, Snapshot},
    },
};

fn state_url(id: &str) -> String {
    format!("{API}/api/v1/namespaces/astro-router/configmaps/astro-router-state-{id}")
}

fn load_state(id: &str, cm: &Value) -> Result<State, Unavailable> {
    version(cm, "astro-router", &format!("astro-router-state-{id}"))?;
    let encoded = cm["data"]["state.json"].as_str().ok_or(Unavailable)?;
    let state: State = serde_json::from_str(encoded).map_err(|_| Unavailable)?;
    state.valid_for(id).then_some(state).ok_or(Unavailable)
}

pub(super) fn scale_body(
    id: &str,
    set: &Value,
    action: Action,
) -> Result<Option<Value>, Unavailable> {
    let resource_version = version(set, "astro-servers", id)?;
    let policy = &set["spec"]["persistentVolumeClaimRetentionPolicy"];
    // Kubernetes defaults both settings to Retain when omitted.
    if !policy.is_null()
        && (!policy.is_object()
            || ["whenScaled", "whenDeleted"]
                .iter()
                .any(|field| policy.get(field).is_some_and(|value| value != "Retain")))
    {
        return Err(Unavailable);
    }
    let replicas = set["spec"]["replicas"]
        .as_u64()
        .filter(|n| *n <= 1)
        .ok_or(Unavailable)?;
    let requested = u64::from(action == Action::Start);
    if replicas == requested {
        return Ok(None);
    }
    Ok(Some(json!({
        "apiVersion":"autoscaling/v1", "kind":"Scale",
        "metadata":{"name":id,"namespace":"astro-servers","resourceVersion":resource_version},
        "spec":{"replicas":requested}
    })))
}

impl Platform for Kubernetes {
    type Version = Value;

    async fn unchanged_writer(&self, server: &Server, uid: &str) -> Result<bool, Unavailable> {
        if self
            .provider
            .as_ref()
            .is_none_or(|p| p.profile != crate::adapters::RecoveryProfile::LonghornQemu)
        {
            return Ok(false);
        }
        let name = format!("{}-0", server.server_id);
        let url = format!("{API}/api/v1/namespaces/astro-servers/pods/{name}");
        let Some(pod) = self.get::<Value>(url, &token().await?).await? else {
            return Ok(false);
        };
        Ok(version(&pod, "astro-servers", &name).is_ok() && pod["metadata"]["uid"] == uid)
    }

    async fn prepare_recovery(
        &self,
        server: &Server,
        state: &mut State,
    ) -> Result<(), Unavailable> {
        self.prepare_writer(server, state).await
    }

    async fn recovery(
        &self,
        server: &Server,
        history: &History,
        probed: Option<&crate::domain::GameInstance>,
    ) -> Result<Snapshot, Unavailable> {
        let (snapshot, world) = self.current_mount(server, history).await?;
        if probed.is_some() && world.game.as_ref() != probed {
            return Err(Unavailable);
        }
        Ok(snapshot)
    }

    async fn load(&self, server: &Server) -> Result<(State, Value), Unavailable> {
        let id = &server.server_id;
        let cm = self
            .get(state_url(id), &token().await?)
            .await?
            .ok_or(Unavailable)?;
        let state = load_state(id, &cm)?;
        if state
            .recovery
            .as_ref()
            .is_some_and(|history| Some(&history.policy) != server.recovery.as_ref())
        {
            return Err(Unavailable);
        }
        Ok((state, cm))
    }

    async fn save(&self, server: &Server, state: &State, mut cm: Value) -> Result<(), Unavailable> {
        cm["data"]["state.json"] =
            Value::String(serde_json::to_string(state).map_err(|_| Unavailable)?);
        let token = token().await?;
        self.authorize_mutation(&server.server_id, &token, None)
            .await?;
        self.put(state_url(&server.server_id), &cm, &token).await
    }

    async fn scale(&self, server: &Server, action: Action) -> Result<(), Unavailable> {
        if action == Action::Start && server.recovery.is_some() {
            return Err(Unavailable);
        }
        let token = token().await?;
        let id = &server.server_id;
        let set = self.get(set_url(id), &token).await?.ok_or(Unavailable)?;
        if let Some(body) = scale_body(id, &set, action)? {
            self.authorize_mutation(id, &token, Some(&set)).await?;
            self.put(format!("{}/scale", set_url(id)), &body, &token)
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{
        lifecycle::{Actual, Intent, Phase, Reject},
        registry::Policy,
    };

    const STOPPED: &str = include_str!("../../../tests/fixtures/lifecycle-v0.3.0.json");
    const MAINTENANCE: &str = include_str!("../../../tests/fixtures/lifecycle-v0.4.0.json");

    fn configmap(encoded: &str) -> Value {
        json!({"metadata":{"name":"astro-router-state-factory","namespace":"astro-router",
            "resourceVersion":"17"},"data":{"state.json":encoded}})
    }

    #[test]
    fn static_state_survives_upgrade_replay_and_restart_in_the_legacy_format() {
        for fixture in [STOPPED, MAINTENANCE] {
            let original: Value = serde_json::from_str(fixture).unwrap();
            let mut state = load_state("factory", &configmap(fixture)).unwrap();
            let stop = state.submit("owner", "stop", Action::Stop, 123).unwrap();
            assert_eq!(
                stop.operation_id,
                original["operations"][0]["operation"]["operation_id"]
            );
            assert_eq!(stop.state, Phase::Succeeded);
            assert!(state.lookup("operator", &stop.operation_id).is_none());
            assert_eq!(serde_json::to_value(&state).unwrap(), original);

            if state.intent == Intent::Stopped {
                assert_eq!(state.target(Policy::AlwaysOn), Some(Action::Stop));
                continue;
            }
            assert_eq!(state.intent, Intent::Maintenance);
            assert_eq!(state.target(Policy::AlwaysOn), None);
            assert!(matches!(
                state.submit("owner", "new", Action::Start, 123),
                Err(Reject::Conflict)
            ));
            let start = state
                .submit("operator", "join", Action::Start, 123)
                .unwrap();
            assert_eq!(start.state, Phase::Running);
            assert_eq!(state.active().unwrap().operation_id, start.operation_id);
            assert_eq!(serde_json::to_value(&state).unwrap(), original);
            state.interrupt(123);
            let written = serde_json::to_string(&state).unwrap();
            let mut restarted = load_state("factory", &configmap(&written)).unwrap();
            let replay = restarted
                .submit("owner", "start", Action::Start, 124)
                .unwrap();
            assert_eq!(replay.operation_id, start.operation_id);
            assert_eq!(replay.state, Phase::Interrupted);
            assert_eq!(restarted.intent, Intent::Maintenance);
            assert!(restarted == state);
        }
    }

    #[test]
    fn an_upgraded_inflight_start_keeps_its_backoff_and_deadline() {
        let mut data: Value = serde_json::from_str(MAINTENANCE).unwrap();
        data["intent"] = json!("running");
        let mut state = load_state("factory", &configmap(&data.to_string())).unwrap();
        let start = state
            .submit("operator", "join", Action::Start, 123)
            .unwrap();
        assert_eq!(state.advance(Action::Start, Actual::Stopped, 123), None);
        assert_eq!(
            state.advance(Action::Start, Actual::Stopped, 124),
            Some(Action::Start)
        );
        let saved = serde_json::to_value(&state).unwrap();
        assert_eq!(saved["attempts"], 2);
        assert_eq!(saved["retry_at"], 128);
        let mut restarted = load_state("factory", &configmap(&saved.to_string())).unwrap();
        assert_eq!(restarted.advance(Action::Start, Actual::Ready, 1020), None);
        let result = restarted.lookup("owner", &start.operation_id).unwrap();
        assert_eq!(result.reason.as_deref(), Some("startup_timeout"));
    }

    #[test]
    fn rejects_future_lifecycle_fields_instead_of_dropping_them_on_save() {
        for path in [
            "",
            "/operations/1",
            "/operations/1/operation",
            "/operations/1/requests/0",
        ] {
            let mut data: Value = serde_json::from_str(MAINTENANCE).unwrap();
            data.pointer_mut(path).unwrap()["future"] = json!(true);
            let cm = configmap(&data.to_string());
            assert!(
                load_state("factory", &cm).is_err(),
                "accepted a new field at {path}"
            );
        }
    }

    #[test]
    fn validates_state_identity_and_requires_existing_state_and_resource_version() {
        let mut cm = configmap(r#"{"server_id":"factory","intent":"automatic","operations":[]}"#);
        assert!(load_state("factory", &cm).is_ok());
        assert!(load_state("other", &cm).is_err());
        cm["data"]["state.json"] =
            json!(r#"{"server_id":"second","intent":"automatic","operations":[]}"#);
        assert!(load_state("factory", &cm).is_err());
        cm["data"] = json!({});
        assert!(load_state("factory", &cm).is_err());
    }

    #[test]
    fn scale_is_conditional_retention_safe_and_skips_matching_replicas() {
        let mut set = json!({
            "metadata":{"name":"factory","namespace":"astro-servers","resourceVersion":"17","uid":"uid"},
            "spec":{"replicas":1}
        });
        let body = scale_body("factory", &set, Action::Stop).unwrap().unwrap();
        assert_eq!(body["metadata"]["resourceVersion"], "17");
        assert_eq!(body["spec"]["replicas"], 0);
        assert!(
            scale_body("factory", &set, Action::Start)
                .unwrap()
                .is_none()
        );
        assert!(scale_body("other", &set, Action::Stop).is_err());
        set["spec"]["persistentVolumeClaimRetentionPolicy"] = json!({"whenScaled":"Delete"});
        assert!(scale_body("factory", &set, Action::Stop).is_err());
        set["spec"]["persistentVolumeClaimRetentionPolicy"] = json!({"whenScaled":"Retain"});
        set["metadata"]["resourceVersion"] = json!(null);
        assert!(scale_body("factory", &set, Action::Stop).is_err());
    }
}
