use std::fs;

mod acl;
mod election;
mod lifecycle;
pub mod provisioning;
mod recovery;
pub mod routes;

use reqwest::{Certificate, Client, StatusCode, redirect};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;

use crate::{
    application::{Unavailable, Workload, Workloads},
    domain::{GameInstance, election::REQUEST_TIMEOUT, registry::Server},
};

const SERVICE_ACCOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";
const API: &str = "https://kubernetes.default.svc";
const MAX_RESOURCE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone)]
pub struct Kubernetes {
    client: Client,
    fresh_client: Option<Client>,
    leadership: Option<election::Permit>,
    provider: Option<recovery::Provider>,
}

#[derive(Debug)]
enum RequestError {
    Transient,
    Conflict,
    Invalid,
}

impl RequestError {
    fn status(code: StatusCode) -> Self {
        match code {
            StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT => Self::Transient,
            StatusCode::CONFLICT => Self::Conflict,
            _ => Self::Invalid,
        }
    }
}

impl Kubernetes {
    fn api_client() -> Result<reqwest::ClientBuilder, &'static str> {
        let pem = fs::read(format!("{SERVICE_ACCOUNT}/ca.crt"))
            .map_err(|_| "cannot read Kubernetes CA")?;
        let roots = Certificate::from_pem_bundle(&pem)
            .ok()
            .filter(|roots| !roots.is_empty())
            .ok_or("invalid Kubernetes CA")?;
        Ok(Client::builder()
            .tls_certs_only(roots)
            .https_only(true)
            .redirect(redirect::Policy::none())
            .no_proxy()
            .timeout(REQUEST_TIMEOUT)
            .retry(reqwest::retry::never()))
    }

    pub fn in_cluster() -> Result<Self, &'static str> {
        let client = Self::api_client()?
            .build()
            .map_err(|_| "invalid Kubernetes client configuration")?;
        Ok(Self {
            client,
            fresh_client: None,
            leadership: None,
            provider: None,
        })
    }

    async fn get<T: DeserializeOwned>(
        &self,
        url: String,
        token: &str,
    ) -> Result<Option<T>, Unavailable> {
        self.get_bounded(&url, token, 1)
            .await
            .map_err(|_| Unavailable)
    }

    async fn get_bounded<T: DeserializeOwned>(
        &self,
        url: &str,
        token: &str,
        retries: usize,
    ) -> Result<Option<T>, RequestError> {
        use std::time::Duration;
        use tokio::time::{sleep, timeout};
        let Some(fresh) = &self.fresh_client else {
            return Self::get_once(&self.client, url, token).await;
        };
        // A pooled connection may still reach a failed API server. Leave
        // time for a new Service connection within the same request budget.
        let read = async {
            let mut client = &self.client;
            for _ in 0..retries {
                let attempt = Self::get_once(client, url, token);
                match timeout(Duration::from_millis(900), attempt).await {
                    Err(_) | Ok(Err(RequestError::Transient)) => {
                        client = fresh;
                        sleep(Duration::from_millis(100)).await;
                    }
                    Ok(result) => return result,
                }
            }
            Self::get_once(client, url, token).await
        };
        timeout(REQUEST_TIMEOUT, read)
            .await
            .map_err(|_| RequestError::Transient)?
    }

    async fn get_once<T: DeserializeOwned>(
        client: &Client,
        url: &str,
        token: &str,
    ) -> Result<Option<T>, RequestError> {
        let mut response = client
            .get(url)
            .bearer_auth(token)
            .send()
            .await
            .map_err(|_| RequestError::Transient)?;
        match response.status() {
            StatusCode::NOT_FOUND => return Ok(None),
            StatusCode::OK => {}
            code => return Err(RequestError::status(code)),
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| RequestError::Transient)?
        {
            if chunk.len() > MAX_RESOURCE_BYTES - body.len() {
                return Err(RequestError::Invalid);
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&body)
            .map(Some)
            .map_err(|_| RequestError::Invalid)
    }
}

impl Kubernetes {
    async fn put(&self, url: String, body: &Value, token: &str) -> Result<(), Unavailable> {
        self.put_once(&url, body, token)
            .await
            .map_err(|_| Unavailable)
    }

    async fn put_once(&self, url: &str, body: &Value, token: &str) -> Result<(), RequestError> {
        let response = self
            .client
            .put(url)
            .bearer_auth(token)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(serde_json::to_vec(body).map_err(|_| RequestError::Invalid)?)
            .send()
            .await
            .map_err(|_| RequestError::Transient)?;
        // Conflicts and ambiguous writes are resolved by a fresh read on retry.
        if response.status() != reqwest::StatusCode::OK {
            return Err(RequestError::status(response.status()));
        }
        Ok(())
    }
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

async fn token() -> Result<String, Unavailable> {
    // Kubelet refreshes projected ServiceAccount tokens while the process runs.
    let token = tokio::fs::read_to_string(format!("{SERVICE_ACCOUNT}/token"))
        .await
        .map_err(|_| Unavailable)?;
    let token = token.trim();
    if token.is_empty() {
        return Err(Unavailable);
    }
    Ok(token.to_owned())
}

fn set_url(id: &str) -> String {
    format!("{API}/apis/apps/v1/namespaces/astro-servers/statefulsets/{id}")
}

impl Workloads for Kubernetes {
    async fn read(&self, server: &Server) -> Result<Workload, Unavailable> {
        let token = token().await?;
        let id = &server.server_id;
        let set = set_url(id);
        let pod = format!("{API}/api/v1/namespaces/astro-servers/pods/{id}-0");
        let (set, pod) = tokio::try_join!(self.get(set, &token), self.get(pod, &token))?;
        assess(id, set.ok_or(Unavailable)?, pod)
    }
}

#[derive(Deserialize)]
struct StatefulSet {
    metadata: Metadata,
    spec: ReplicaSpec,
}

#[derive(Deserialize)]
struct ReplicaSpec {
    replicas: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Metadata {
    name: String,
    namespace: String,
    uid: String,
    deletion_timestamp: Option<String>,
    #[serde(default)]
    owner_references: Vec<Owner>,
}

#[derive(Deserialize)]
struct Owner {
    name: String,
    uid: String,
    kind: String,
    controller: Option<bool>,
}

#[derive(Deserialize)]
struct Pod {
    metadata: Metadata,
    #[serde(default)]
    status: PodStatus,
}

#[derive(Default, Deserialize)]
struct PodStatus {
    #[serde(default, rename = "containerStatuses")]
    containers: Vec<Container>,
}

#[derive(Deserialize)]
struct Container {
    name: String,
    state: State,
}

#[derive(Deserialize)]
struct State {
    running: Option<Running>,
}

#[derive(Deserialize)]
struct Running {
    #[serde(rename = "startedAt")]
    started_at: String,
}

fn assess(id: &str, set: StatefulSet, pod: Option<Pod>) -> Result<Workload, Unavailable> {
    let replicas = set.spec.replicas;
    if set.metadata.name != id
        || set.metadata.namespace != "astro-servers"
        || set.metadata.uid.is_empty()
        || set.metadata.deletion_timestamp.is_some()
        || replicas > 1
    {
        return Err(Unavailable);
    }
    let Some(pod) = pod else {
        return Ok(if replicas == 0 {
            Workload::Stopped
        } else {
            Workload::Starting
        });
    };
    let owned = pod.metadata.owner_references.iter().any(|owner| {
        owner.controller == Some(true)
            && owner.kind == "StatefulSet"
            && owner.name == id
            && owner.uid == set.metadata.uid
    });
    if !owned || pod.metadata.namespace != "astro-servers" || pod.metadata.name != format!("{id}-0")
    {
        return Err(Unavailable);
    }
    if replicas == 0 {
        return Ok(Workload::Stopping);
    }
    if pod.metadata.deletion_timestamp.is_some() {
        return Ok(Workload::Starting);
    }
    let running = pod
        .status
        .containers
        .iter()
        .find(|container| container.name == "game")
        .and_then(|game| game.state.running.as_ref());
    let Some(game) = running else {
        return Ok(Workload::Starting);
    };
    GameInstance::new(id, &pod.metadata.uid, &game.started_at)
        .map(Workload::Running)
        .map_err(|_| Unavailable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn workload(replicas: u32, pod: Option<Value>) -> Result<Workload, Unavailable> {
        let set = json!({
            "metadata":{"name":"factory","namespace":"astro-servers","uid":"set-a"},
            "spec":{"replicas":replicas}
        });
        assess(
            "factory",
            serde_json::from_value(set).unwrap(),
            pod.map(|value| serde_json::from_value(value).unwrap()),
        )
    }

    fn running_pod() -> Value {
        json!({
            "metadata":{"name":"factory-0","uid":"pod-a","namespace":"astro-servers",
                "ownerReferences":[{"name":"factory","kind":"StatefulSet","uid":"set-a","controller":true}]},
            "status":{"containerStatuses":[
                {"name":"astro-checker","state":{"running":{"startedAt":"2026-12-19T00:00:00Z"}}},
                {"name":"game","state":{"running":{"startedAt":"2026-12-19T00:00:01Z"}}}
            ]}
        })
    }

    #[test]
    fn projects_only_the_registered_game_container() {
        let pod = running_pod();
        let workload = workload(1, Some(pod)).unwrap();
        let Workload::Running(game) = workload else {
            panic!("expected running")
        };
        assert!(game == GameInstance::new("factory", "pod-a", "2026-12-19T00:00:01Z").unwrap());
    }

    #[test]
    fn detects_scale_and_replacement_in_progress() {
        assert!(matches!(workload(0, None), Ok(Workload::Stopped)));
        assert!(matches!(
            workload(0, Some(running_pod())),
            Ok(Workload::Stopping)
        ));
        assert!(matches!(workload(1, None), Ok(Workload::Starting)));
        let mut pod = running_pod();
        pod["metadata"]["deletionTimestamp"] = json!("2026-12-19T00:00:02Z");
        assert!(matches!(workload(1, Some(pod)), Ok(Workload::Starting)));
        let mut pod = running_pod();
        pod["status"]["containerStatuses"][1]["state"] = json!({"waiting":{}});
        assert!(matches!(workload(1, Some(pod)), Ok(Workload::Starting)));
    }

    #[test]
    fn rejects_foreign_pods_and_invalid_replica_counts() {
        assert!(workload(2, None).is_err());
        for field in ["name", "namespace"] {
            let mut pod = running_pod();
            pod["metadata"][field] = json!("other");
            assert!(workload(1, Some(pod)).is_err());
        }
        let mut pod = running_pod();
        pod["metadata"]["ownerReferences"][0]["uid"] = json!("replaced");
        assert!(workload(1, Some(pod)).is_err());
    }
}
