use super::{API, Kubernetes, Unavailable, token, version};
use crate::{
    application::acl::Store,
    domain::{
        acl::{State, delivery::Instance},
        delivery::Relay,
        registry::{Registry, Server},
    },
};
use serde_json::Value;

fn name(server: &Server) -> String {
    format!("astro-router-acl-{}", server.server_id)
}
fn url(server: &Server) -> String {
    format!(
        "{API}/api/v1/namespaces/astro-router/configmaps/{}",
        name(server)
    )
}

fn decode(cm: &Value, server: &Server) -> Result<State, Unavailable> {
    version(cm, "astro-router", &name(server))?;
    if cm["apiVersion"] != "v1" || cm["kind"] != "ConfigMap" || cm["immutable"] == true {
        return Err(Unavailable);
    }
    let raw = cm["data"]["acl.json"].as_str().ok_or(Unavailable)?;
    State::load(raw, server).map_err(|_| Unavailable)
}

impl Store for Kubernetes {
    type Version = Value;
    async fn read(&self, server: &Server) -> Result<(State, Value), Unavailable> {
        let cm = self
            .get::<Value>(url(server), &token().await?)
            .await?
            .ok_or(Unavailable)?;
        Ok((decode(&cm, server)?, cm))
    }
    async fn write(
        &self,
        server: &Server,
        state: &State,
        mut cm: Value,
    ) -> Result<(), Unavailable> {
        cm["data"]["acl.json"] =
            Value::String(serde_json::to_string(state).map_err(|_| Unavailable)?);
        self.put(url(server), &cm, &token().await?).await
    }
    async fn instance(
        &self,
        relay: &Relay,
        registry: &Registry,
        node: &str,
    ) -> Result<Option<(Instance, bool)>, Unavailable> {
        let Some(pod) = self.relay_pod(relay).await? else {
            return Ok(None);
        };
        Ok(identity(&pod, relay, registry, node))
    }
}

fn identity(
    pod: &Value,
    relay: &Relay,
    registry: &Registry,
    node: &str,
) -> Option<(Instance, bool)> {
    let spec = &pod["spec"];
    if spec["nodeSelector"]["kubernetes.io/hostname"] != node
        || spec["automountServiceAccountToken"] != false
    {
        return None;
    }
    let container = spec["containers"]
        .as_array()?
        .iter()
        .find(|c| c["name"] == "relay")?;
    let ports = container["ports"].as_array()?;
    if !registry
        .servers()
        .filter(|s| s.ip_acl_binding_id.is_some())
        .all(|s| {
            ports.iter().any(|p| {
                p["containerPort"] == s.listener_port
                    && p["hostPort"] == s.listener_port
                    && p["protocol"] == "UDP"
            })
        })
    {
        return None;
    }
    let status = &pod["status"];
    let running = status["containerStatuses"]
        .as_array()?
        .iter()
        .find(|c| c["name"] == "relay" && c["state"]["running"].is_object())?;
    let container = running["containerID"]
        .as_str()
        .filter(|s| !s.is_empty())?
        .to_owned();
    let ready = running["ready"] == true
        && status["conditions"].as_array().is_some_and(|items| {
            items
                .iter()
                .any(|c| c["type"] == "Ready" && c["status"] == "True")
        });
    Some((
        Instance {
            pod: relay.clone(),
            container,
        },
        ready,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn host_port_assignment_and_running_identity_are_required_before_acknowledging() {
        let relay = Relay {
            name: "relay".into(),
            uid: "pod1".into(),
            ip: [10, 0, 0, 1].into(),
        };
        let registry = Registry::parse(include_str!(
            "../../../tests/fixtures/static-acl-registry.json"
        ))
        .unwrap();
        let mut pod = json!({
            "spec":{"nodeSelector":{"kubernetes.io/hostname":"node1"},"automountServiceAccountToken":false,
                "containers":[{"name":"relay","ports":[{"hostPort":8777,"containerPort":8777,"protocol":"UDP"},
                    {"hostPort":8778,"containerPort":8778,"protocol":"UDP"}]}]},
            "status":{"containerStatuses":[{"name":"relay","containerID":"containerd://id","state":{"running":{}},"ready":true}],
                "conditions":[{"type":"Ready","status":"True"}]}
        });
        assert!(identity(&pod, &relay, &registry, "node1").unwrap().1);
        assert!(identity(&pod, &relay, &registry, "node2").is_none());
        pod["status"]["conditions"] = json!([]);
        assert!(!identity(&pod, &relay, &registry, "node1").unwrap().1);
        pod["spec"]["containers"][0]["ports"][1]["hostPort"] = json!(8779);
        assert!(identity(&pod, &relay, &registry, "node1").is_none());
    }

    #[test]
    fn storage_requires_the_live_named_configmap_and_resource_version() {
        let registry = Registry::parse(include_str!(
            "../../../tests/fixtures/static-acl-registry.json"
        ))
        .unwrap();
        let server = registry.get("factory").unwrap();
        let mut cm = json!({"apiVersion":"v1","kind":"ConfigMap",
            "metadata":{"namespace":"astro-router","name":"astro-router-acl-factory","resourceVersion":"8"},
            "data":{"acl.json":include_str!("../../../tests/fixtures/static-acl.json")}});
        assert!(decode(&cm, server).is_ok());
        assert!(decode(&cm, registry.get("second").unwrap()).is_err());
        for f in ["name", "namespace", "resourceVersion"] {
            let mut bad = cm.clone();
            bad["metadata"][f] = json!("");
            assert!(decode(&bad, server).is_err());
        }
        cm["metadata"]["deletionTimestamp"] = json!("2030-01-01T00:00:00Z");
        assert!(decode(&cm, server).is_err());
    }
}
