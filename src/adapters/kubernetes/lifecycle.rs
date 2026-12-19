use serde_json::{Value, json};

use super::{API, Kubernetes, Server, Unavailable, set_url, token};
use crate::{
    application::lifecycle::Platform,
    domain::lifecycle::{Action, State},
};

fn state_url(id: &str) -> String {
    format!("{API}/api/v1/namespaces/astro-router/configmaps/astro-router-state-{id}")
}

fn version<'a>(object: &'a Value, namespace: &str, name: &str) -> Result<&'a str, Unavailable> {
    let metadata = &object["metadata"];
    if metadata["name"] != name
        || metadata["namespace"] != namespace
        || !metadata["deletionTimestamp"].is_null()
    {
        return Err(Unavailable);
    }
    metadata["resourceVersion"]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or(Unavailable)
}

fn load_state(id: &str, cm: &Value) -> Result<State, Unavailable> {
    version(cm, "astro-router", &format!("astro-router-state-{id}"))?;
    let encoded = cm["data"]["state.json"].as_str().ok_or(Unavailable)?;
    let state: State = serde_json::from_str(encoded).map_err(|_| Unavailable)?;
    state.valid_for(id).then_some(state).ok_or(Unavailable)
}

fn scale_body(id: &str, set: &Value, action: Action) -> Result<Option<Value>, Unavailable> {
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

impl Kubernetes {
    async fn put(&self, url: String, body: &Value, token: &str) -> Result<(), Unavailable> {
        let response = self
            .0
            .put(url)
            .bearer_auth(token)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(serde_json::to_vec(body).map_err(|_| Unavailable)?)
            .send()
            .await
            .map_err(|_| Unavailable)?;
        // Conflicts and ambiguous writes are resolved by a fresh read on retry.
        if response.status() != reqwest::StatusCode::OK {
            return Err(Unavailable);
        }
        Ok(())
    }
}

impl Platform for Kubernetes {
    type Version = Value;

    async fn load(&self, server: &Server) -> Result<(State, Value), Unavailable> {
        let id = &server.server_id;
        let cm = self
            .get(state_url(id), &token().await?)
            .await?
            .ok_or(Unavailable)?;
        Ok((load_state(id, &cm)?, cm))
    }

    async fn save(&self, server: &Server, state: &State, mut cm: Value) -> Result<(), Unavailable> {
        cm["data"]["state.json"] =
            Value::String(serde_json::to_string(state).map_err(|_| Unavailable)?);
        self.put(state_url(&server.server_id), &cm, &token().await?)
            .await
    }

    async fn scale(&self, server: &Server, action: Action) -> Result<(), Unavailable> {
        let token = token().await?;
        let id = &server.server_id;
        let set = self.get(set_url(id), &token).await?.ok_or(Unavailable)?;
        if let Some(body) = scale_body(id, &set, action)? {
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
