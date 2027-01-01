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

    #[test]
    fn validates_state_identity_and_requires_existing_state_and_resource_version() {
        let mut cm = json!({"metadata":{"name":"astro-router-state-factory","namespace":"astro-router",
            "resourceVersion":"17"},"data":{"state.json":r#"{"server_id":"factory","intent":"automatic","operations":[]}"#}});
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
