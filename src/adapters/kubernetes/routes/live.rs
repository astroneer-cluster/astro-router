use super::*;
use crate::{
    application::Unavailable,
    domain::{
        delivery::{Entry, Route},
        lifecycle::provisioning::Binding,
        registry::{Policy, Server},
        reservations::Inventory,
    },
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Origin {
    slot_id: String,
    service: String,
    port: u16,
}

pub struct Approved(BTreeMap<String, Origin>);

impl Approved {
    pub fn parse(bytes: &[u8]) -> Result<Self, &'static str> {
        let mut slots = BTreeMap::new();
        let mut pairs = BTreeSet::new();
        for origin in serde_json::from_slice::<Vec<Origin>>(bytes).map_err(|_| INVALID)? {
            if !valid_server_id(&origin.slot_id)
                || !valid_origin_name(&origin.service)
                || origin.port == 0
                || !pairs.insert((origin.service.clone(), origin.port))
                || slots.insert(origin.slot_id.clone(), origin).is_some()
            {
                return Err(INVALID);
            }
        }
        if slots.is_empty() {
            return Err(INVALID);
        }
        Ok(Self(slots))
    }
}

pub struct View {
    pub entry: Entry,
    pub server: Server,
    pub slot: String,
    pub binding: Binding,
    pub registration: Value,
    pub workload: Value,
}

#[derive(Debug)]
pub enum DiscoveryError {
    Rejected(String),
    Missing,
    Unavailable,
}

impl From<Unavailable> for DiscoveryError {
    fn from(_: Unavailable) -> Self {
        Self::Unavailable
    }
}

impl Kubernetes {
    pub async fn inventory(&self, registry: &Registry) -> Result<Inventory, DiscoveryError> {
        let url = format!("{API}/api/v1/namespaces/astro-servers/configmaps/{INVENTORY}");
        let cm = self
            .get::<Value>(url, &token().await?)
            .await?
            .ok_or(Unavailable)?;
        super::super::version(&cm, "astro-servers", INVENTORY)?;
        let raw = cm["data"]["reservations.json"]
            .as_str()
            .ok_or(Unavailable)?;
        Ok(Inventory::parse(raw.as_bytes(), registry).map_err(|_| Unavailable)?)
    }

    pub async fn route_view(
        &self,
        registry: &Registry,
        approved: &Approved,
        id: &str,
        slot: Option<&str>,
    ) -> Result<View, DiscoveryError> {
        if !valid_server_id(id) || registry.get(id).is_some() {
            return Err(DiscoveryError::Missing);
        }
        let url = format!("{API}/apis/{GROUP}/namespaces/astro-servers/astroneerservers/{id}");
        let registration = self
            .get::<Value>(url, &token().await?)
            .await?
            .ok_or(DiscoveryError::Missing)?;
        let uid = registration["metadata"]["uid"]
            .as_str()
            .ok_or(Unavailable)?;
        let status = &registration["status"];
        if status["resourcesPrepared"] != true || status["state"] == "failed" {
            return Err(DiscoveryError::Missing);
        }
        let reject = || DiscoveryError::Rejected(uid.to_owned());
        let origin = slot.and_then(|s| approved.0.get(s)).ok_or_else(reject)?;
        let read = || async {
            let objects = Objects::read(self, id, &origin.service)
                .await
                .map_err(|_| Unavailable)?;
            let observation = objects
                .candidate(registry, id, &origin.service, origin.port)
                .map_err(|_| reject())?;
            Ok::<_, DiscoveryError>((observation, objects))
        };
        let (first, _) = read().await?;
        let (second, objects) = read().await?;
        let inventory = Inventory::parse(
            objects.inventory["data"]["reservations.json"]
                .as_str()
                .ok_or(Unavailable)?
                .as_bytes(),
            registry,
        )
        .map_err(|_| reject())?;
        if !inventory
            .assignments()
            .any(|(owner, slot)| owner == id && slot == origin.slot_id)
        {
            return Err(reject());
        }
        if first != second
            || registration["metadata"]["resourceVersion"]
                != objects.registration["metadata"]["resourceVersion"]
            || objects.registration["metadata"]["uid"] != uid
        {
            return Err(DiscoveryError::Unavailable);
        }
        let endpoint = &status["endpoint"];
        let ip = endpoint["ipv4"]
            .as_str()
            .ok_or(Unavailable)?
            .parse()
            .map_err(|_| Unavailable)?;
        if endpoint["port"] != origin.port {
            return Err(reject());
        }
        let resources = second
            .versions
            .into_iter()
            .filter_map(|(name, (uid, _))| {
                (!name.contains("/EndpointSlice/")).then_some((name, uid))
            })
            .collect();
        let route = Route {
            server_id: id.into(),
            registration_uid: uid.into(),
            route_revision: second.route_revision,
            listener_port: origin.port,
            game_service_port: origin.port,
        };
        Ok(View {
            slot: origin.slot_id.clone(),
            binding: Binding {
                registration_uid: uid.to_owned(),
                api_operation_id: registration["spec"]["operationId"]
                    .as_str()
                    .ok_or_else(reject)?
                    .to_owned(),
                statefulset_uid: objects.workload["metadata"]["uid"]
                    .as_str()
                    .ok_or_else(reject)?
                    .to_owned(),
                route_revision: route.route_revision.clone(),
            },
            registration,
            workload: objects.workload,
            entry: Entry {
                route,
                targets: second.targets,
                resources,
            },
            server: Server {
                server_id: id.into(),
                policy: Policy::OnDemand,
                endpoint: std::net::SocketAddrV4::new(ip, origin.port),
                listener_port: origin.port,
                game_service_port: origin.port,
            },
        })
    }

    pub async fn authentic_relay(&self, relay: &Relay) -> Result<bool, Unavailable> {
        if !valid_origin_name(&relay.name) || relay.uid.is_empty() {
            return Ok(false);
        }
        let url = format!("{API}/api/v1/namespaces/astro-router/pods/{}", relay.name);
        let Some(pod) = self.get::<Value>(url, &token().await?).await? else {
            return Ok(false);
        };
        Ok(is_relay(&pod, relay))
    }
}

fn is_relay(pod: &Value, relay: &Relay) -> bool {
    super::super::version(pod, "astro-router", &relay.name).is_ok()
        && pod["kind"] == "Pod"
        && pod["apiVersion"] == "v1"
        && pod["metadata"]["uid"] == relay.uid
        && pod["metadata"]["labels"]["app.kubernetes.io/name"] == "astro-router-relay"
        && pod["spec"]["serviceAccountName"] == "astro-router-relay"
        && pod["spec"]["hostNetwork"] != true
        && pod["status"]["phase"] == "Running"
        && pod["status"]["podIP"] == relay.ip.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn require_authenticated_pod_source_uid_and_service_account() {
        let relay = Relay {
            name: "relay-a".into(),
            uid: "pod-a".into(),
            ip: [10, 42, 0, 3].into(),
        };
        let pod = json!({"kind":"Pod","apiVersion":"v1","metadata":{"name":"relay-a","uid":"pod-a","namespace":"astro-router","resourceVersion":"3","labels":{"app.kubernetes.io/name":"astro-router-relay"}},"spec":{"serviceAccountName":"astro-router-relay"},"status":{"phase":"Running","podIP":"10.42.0.3"}});
        assert!(is_relay(&pod, &relay));
        for ptr in [
            "/metadata/uid",
            "/spec/serviceAccountName",
            "/status/podIP",
            "/status/phase",
        ] {
            let mut bad = pod.clone();
            *bad.pointer_mut(ptr).unwrap() = json!("other");
            assert!(!is_relay(&bad, &relay));
        }
    }
    #[test]
    fn reject_duplicate_or_untrusted_origins() {
        let item = json!({"slot_id":"slot-03","service":"playit-origin","port":35769});
        let approve = |items: Value| Approved::parse(items.to_string().as_bytes()).is_ok();
        assert!(approve(json!([item])));
        assert!(!approve(json!([item, item])));
        assert!(!approve(
            json!([{"slot_id":"slot-03","service":"../secret","port":35769}])
        ));
    }
}
