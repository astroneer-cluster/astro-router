use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddrV4,
    time::Duration,
};

use serde::Serialize;
use serde_json::Value;

use super::{API, Kubernetes, set_url, token};
use crate::adapters::registered_servers;
use crate::application::Unavailable;
use crate::domain::delivery::Relay;
use crate::domain::{registry::Registry, reservations::valid_origin_name, valid_server_id};

mod live;
mod validation;
pub use live::{Approved, DiscoveryError, View};

const UID_LABEL: &str = "games.astroneer-cluster.github.io/registration-uid";
const GROUP: &str = "games.astroneer-cluster.github.io/v1alpha1";
const INVENTORY: &str = "astro-route-reservations";
const INVALID: &str = "invalid route inputs";

#[derive(Serialize, Debug, PartialEq, Eq)]
struct Observation {
    server_id: String,
    route_revision: String,
    relay_pod_uids: BTreeSet<String>,
    #[serde(skip)]
    endpoint: SocketAddrV4,
    #[serde(skip)]
    listener_port: u16,
    #[serde(skip)]
    game_service_port: u16,
    #[serde(skip)]
    targets: BTreeSet<Relay>,
    #[serde(skip)]
    versions: BTreeMap<String, (String, String)>,
}

struct Objects {
    registration: Value,
    inventory: Value,
    workload: Value,
    game: Value,
    checker: Value,
    origin: Value,
    slices: Value,
}

struct RouteReader<Get>(Get);

pub async fn check(id: &str, origin: &str, port: &str) -> Result<String, String> {
    let port = port.parse::<u16>().map_err(|_| INVALID)?;
    if !valid_server_id(id) || !valid_origin_name(origin) || port == 0 {
        return Err(INVALID.into());
    }
    let registry = registered_servers()?;
    let client = Kubernetes::in_cluster()?;
    let inspect = async {
        let token = token().await.map_err(|_| "cannot read Kubernetes token")?;
        let reader = RouteReader(|url| client.get::<Value>(url, &token));
        let unavailable = |_| "route resources unavailable";
        let registration = reader.registration(id).await.map_err(unavailable)?;
        let observation = reader
            .read(id, origin, &registration)
            .await
            .map_err(unavailable)?
            .validate(&registry, id, origin, port)?;
        let second = reader
            .read(id, origin, &registration)
            .await
            .map_err(unavailable)?;
        if observation != second.validate(&registry, id, origin, port)? {
            return Err("route changed during inspection");
        }
        Ok(observation)
    };
    let result = tokio::time::timeout(Duration::from_secs(15), inspect)
        .await
        .map_err(|_| "route inspection timed out")??;
    serde_json::to_string(&result).map_err(|_| "cannot serialize observation".into())
}

impl<Get, Response> RouteReader<Get>
where
    Get: Fn(String) -> Response,
    Response: Future<Output = Result<Option<Value>, Unavailable>>,
{
    async fn registration(&self, id: &str) -> Result<Value, DiscoveryError> {
        let url = format!("{API}/apis/{GROUP}/namespaces/astro-servers/astroneerservers/{id}");
        (self.0)(url)
            .await?
            .filter(|registration| registration["metadata"]["deletionTimestamp"].is_null())
            .ok_or(DiscoveryError::Missing)
    }

    async fn confirm(&self, id: &str, expected: &Value) -> Result<Value, DiscoveryError> {
        let current = self.registration(id).await?;
        if current["metadata"]["uid"] != expected["metadata"]["uid"]
            || current["metadata"]["resourceVersion"] != expected["metadata"]["resourceVersion"]
        {
            return Err(DiscoveryError::Unavailable);
        }
        Ok(current)
    }

    async fn read(
        &self,
        id: &str,
        origin: &str,
        expected: &Value,
    ) -> Result<Objects, DiscoveryError> {
        let fetch = |url: String| async move { (self.0)(url).await?.ok_or(Unavailable) };
        let servers = format!("{API}/api/v1/namespaces/astro-servers");
        let resources = tokio::try_join!(
            fetch(format!("{servers}/configmaps/{INVENTORY}")),
            fetch(set_url(id)),
            fetch(format!("{servers}/services/{id}-game")),
            fetch(format!("{servers}/services/{id}-checker")),
            fetch(format!(
                "{API}/api/v1/namespaces/astro-router/services/{origin}"
            )),
            fetch(format!(
                "{API}/apis/discovery.k8s.io/v1/namespaces/astro-router/endpointslices?labelSelector=kubernetes.io%2Fservice-name%3D{origin}"
            )),
        );
        // A concurrent deletion can remove a Service or workload while these reads
        // are in flight. Only a missing or retiring registration excuses that error.
        let registration = self.confirm(id, expected).await?;
        let (inventory, workload, game, checker, origin, slices) = resources?;
        Ok(Objects {
            registration,
            inventory,
            workload,
            game,
            checker,
            origin,
            slices,
        })
    }
}

impl Kubernetes {
    pub(super) async fn authorize_slot(&self, view: &View, token: &str) -> Result<(), Unavailable> {
        let id = &view.server.server_id;
        RouteReader(|url| self.get::<Value>(url, token))
            .confirm(id, &view.registration)
            .await
            .map_err(|_| Unavailable)?;
        self.authorize_mutation(id, token, Some(&view.workload))
            .await
    }
}

#[cfg(test)]
mod tests;
