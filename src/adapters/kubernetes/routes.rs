use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddrV4,
    time::Duration,
};

use serde::Serialize;
use serde_json::Value;

use super::{API, Kubernetes, set_url, token};
use crate::adapters::registered_servers;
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

pub async fn check(id: &str, origin: &str, port: &str) -> Result<String, String> {
    let port = port.parse::<u16>().map_err(|_| INVALID)?;
    if !valid_server_id(id) || !valid_origin_name(origin) || port == 0 {
        return Err(INVALID.into());
    }
    let registry = registered_servers()?;
    let client = Kubernetes::in_cluster()?;
    let inspect = async {
        let observation = Objects::read(&client, id, origin)
            .await?
            .validate(&registry, id, origin, port)?;
        let second = Objects::read(&client, id, origin).await?;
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

impl Objects {
    async fn read(client: &Kubernetes, id: &str, origin: &str) -> Result<Self, &'static str> {
        let token = token().await.map_err(|_| "cannot read Kubernetes token")?;
        let fetch = |url: String| {
            let token = &token;
            async move {
                client
                    .get::<Value>(url, token)
                    .await
                    .ok()
                    .flatten()
                    .ok_or("route resources unavailable")
            }
        };
        let servers = format!("{API}/api/v1/namespaces/astro-servers");
        let (registration, inventory, workload, game, checker, origin, slices) = tokio::try_join!(
            fetch(format!(
                "{API}/apis/{GROUP}/namespaces/astro-servers/astroneerservers/{id}"
            )),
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
        )?;
        Ok(Self {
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

#[cfg(test)]
mod tests;
