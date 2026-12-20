use std::{
    collections::{BTreeMap, BTreeSet},
    net::{Ipv4Addr, SocketAddrV4},
};

use serde_json::{Value, json};

use super::{GROUP, INVENTORY, Objects, Observation, Registry, Relay, UID_LABEL, live::Origin};
use crate::{
    adapters::kubernetes::version,
    domain::reservations::{Candidate, Inventory},
};

const SERVERS: &str = "astro-servers";
const ROUTER: &str = "astro-router";
const DISCOVERY: &str = "discovery.k8s.io/v1";
const INVALID_OBJECT: &str = "invalid route resource identity";
const INVALID_SERVICE: &str = "invalid route service";
const INVALID_WORKLOAD: &str = "invalid game workload";
const INVALID_SLICE: &str = "invalid relay endpoint coverage";

type Versions = BTreeMap<String, (String, String)>;

fn nonempty(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| !s.trim().is_empty())
}

fn identify<'a>(
    versions: &mut Versions,
    object: &'a Value,
    api: &str,
    kind: &str,
    namespace: &str,
    name: &str,
) -> Result<&'a str, &'static str> {
    let rv = version(object, namespace, name).map_err(|_| INVALID_OBJECT)?;
    let uid = nonempty(&object["metadata"]["uid"]).ok_or(INVALID_OBJECT)?;
    let key = format!("{namespace}/{kind}/{name}");
    // A typed EndpointSliceList can supply the type metadata for its items.
    let inherited = kind == "EndpointSlice"
        && object.get("apiVersion").is_none()
        && object.get("kind").is_none();
    if (!inherited && (object["apiVersion"] != api || object["kind"] != kind))
        || versions
            .insert(key, (uid.to_string(), rv.to_string()))
            .is_some()
    {
        return Err(INVALID_OBJECT);
    }
    Ok(uid)
}

pub(super) enum OriginCheck<'a> {
    Diagnostic(&'a str, u16),
    Approved(&'a Origin),
}

impl<'a> OriginCheck<'a> {
    fn resolve(self, route: &Candidate<'_>) -> Result<(&'a str, u16), &'static str> {
        let mismatch = "unapproved route origin";
        match self {
            Self::Diagnostic(name, port) if route.origin == Some((name, port)) => Ok((name, port)),
            Self::Approved(origin) if route.slot_id == origin.slot_id => {
                let pair = (origin.service.as_str(), origin.port);
                let matches = match origin.direct_ipv4 {
                    Some(ip) => {
                        route.ingress.is_none()
                            && route.endpoint == SocketAddrV4::new(ip, origin.port)
                    }
                    None => route.ingress == Some("playit") && route.origin == Some(pair),
                };
                matches.then_some(pair).ok_or(mismatch)
            }
            _ => Err(mismatch),
        }
    }
}

impl Objects {
    pub(super) fn validate(
        &self,
        registry: &Registry,
        id: &str,
        origin: &str,
        port: u16,
    ) -> Result<Observation, &'static str> {
        let observation = self.candidate(registry, id, OriginCheck::Diagnostic(origin, port))?;
        if observation.targets.is_empty() {
            return Err("no ready relay endpoints");
        }
        Ok(observation)
    }

    pub(super) fn candidate(
        &self,
        registry: &Registry,
        id: &str,
        check: OriginCheck<'_>,
    ) -> Result<Observation, &'static str> {
        let mut versions = Versions::new();
        let uid = identify(
            &mut versions,
            &self.registration,
            GROUP,
            "AstroneerServer",
            SERVERS,
            id,
        )?;
        let status = &self.registration["status"];
        if self.registration["spec"]["serverId"] != id
            || status["resourcesPrepared"] != true
            || !matches!(
                (status["state"].as_str(), status["stage"].as_str()),
                (Some("running"), Some("install_route" | "start_server"))
                    | (Some("succeeded"), Some("start_server"))
            )
        {
            return Err("registration is not prepared");
        }
        let revision = nonempty(&status["routeRevision"]).ok_or("missing route revision")?;
        identify(
            &mut versions,
            &self.inventory,
            "v1",
            "ConfigMap",
            SERVERS,
            INVENTORY,
        )?;
        let contents =
            nonempty(&self.inventory["data"]["reservations.json"]).ok_or("missing reservations")?;
        let inventory = Inventory::parse(contents.as_bytes(), registry)?;
        let route = inventory.candidate(id, uid, revision)?;
        let (origin, port) = check.resolve(&route)?;
        if status["endpoint"]["ipv4"] != route.endpoint.ip().to_string()
            || status["endpoint"]["port"] != route.endpoint.port()
        {
            return Err("route origin or public endpoint mismatch");
        }
        identify(
            &mut versions,
            &self.workload,
            "apps/v1",
            "StatefulSet",
            SERVERS,
            id,
        )?;
        identify(
            &mut versions,
            &self.game,
            "v1",
            "Service",
            SERVERS,
            &format!("{id}-game"),
        )?;
        identify(
            &mut versions,
            &self.checker,
            "v1",
            "Service",
            SERVERS,
            &format!("{id}-checker"),
        )?;
        self.validate_game(id, uid, &route)?;
        let origin_uid = identify(&mut versions, &self.origin, "v1", "Service", ROUTER, origin)?;
        let port_name = self.origin_port_name(port, route.listener_port)?;
        let targets = self.eligible_relays(
            &mut versions,
            origin,
            origin_uid,
            port_name,
            route.listener_port,
        )?;
        Ok(Observation {
            server_id: id.into(),
            route_revision: revision.into(),
            endpoint: route.endpoint,
            listener_port: route.listener_port,
            game_service_port: route.game_service_port,
            relay_pod_uids: targets.iter().map(|target| target.uid.clone()).collect(),
            targets,
            versions,
        })
    }

    fn validate_game(
        &self,
        id: &str,
        uid: &str,
        route: &Candidate<'_>,
    ) -> Result<(), &'static str> {
        let selector = json!({
            "app.kubernetes.io/name":"astroneer-game",
            "app.kubernetes.io/instance":id,
            (UID_LABEL):uid
        });
        let spec = &self.workload["spec"];
        let template = &spec["template"];
        for resource in [&self.workload, &self.game, &self.checker, template] {
            let labels = &resource["metadata"]["labels"];
            if selector
                .as_object()
                .unwrap()
                .iter()
                .any(|(key, value)| labels[key] != *value)
            {
                return Err("resource registration labels mismatch");
            }
        }
        let game = private_service(&self.game, &selector)?;
        let checker = private_service(&self.checker, &selector)?;
        if self.game["spec"]["publishNotReadyAddresses"] != true
            || game.len() != 1
            || !service_port(game, "game", "UDP", route.game_service_port)
            || checker.len() != 2
            || !service_port(checker, "health", "TCP", 8443)
            || !service_port(checker, "management", "TCP", 8444)
        {
            return Err(INVALID_SERVICE);
        }
        if spec["serviceName"] != format!("{id}-pods")
            || spec["replicas"].as_u64().is_none_or(|n| n > 1)
            || spec["selector"] != json!({"matchLabels":selector})
        {
            return Err(INVALID_WORKLOAD);
        }
        let containers = template["spec"]["containers"]
            .as_array()
            .filter(|c| c.len() == 2)
            .ok_or(INVALID_WORKLOAD)?;
        let game = named(containers, "game").ok_or(INVALID_WORKLOAD)?;
        let checker = named(containers, "checker").ok_or(INVALID_WORKLOAD)?;
        let env = checker["env"]
            .as_array()
            .and_then(|env| named(env, "CHECKER_SERVER_ID"))
            .ok_or(INVALID_WORKLOAD)?;
        let server_id = env["value"] == id && env.get("valueFrom").is_none();
        let from_label = env.get("value").is_none()
            && env["valueFrom"]["fieldRef"]["fieldPath"]
                == "metadata.labels['app.kubernetes.io/instance']";
        if !(server_id || from_label)
            || game["ports"]
                .as_array()
                .is_none_or(|ports| ports.len() != 1)
            || checker["ports"]
                .as_array()
                .is_none_or(|ports| ports.len() != 2)
            || !pod_port(game, "game", "UDP", route.game_pod_port)
            || !pod_port(checker, "health", "TCP", 8443)
            || !pod_port(checker, "management", "TCP", 8444)
        {
            return Err(INVALID_WORKLOAD);
        }
        Ok(())
    }

    fn origin_port_name(&self, port: u16, listener: u16) -> Result<&str, &'static str> {
        let selector = json!({"app.kubernetes.io/name":"astro-router-relay"});
        let ports = private_service(&self.origin, &selector)?;
        let mut matching = ports
            .iter()
            .filter(|p| p["port"] == port && p["protocol"] == "UDP");
        let mapping = matching.next().ok_or(INVALID_SERVICE)?;
        let name = nonempty(&mapping["name"]).ok_or(INVALID_SERVICE)?;
        if matching.next().is_some()
            || self.origin["spec"]["publishNotReadyAddresses"] == true
            || named(ports, name).is_none()
            || mapping["targetPort"] != listener
        {
            return Err(INVALID_SERVICE);
        }
        Ok(name)
    }

    fn eligible_relays(
        &self,
        versions: &mut Versions,
        service: &str,
        uid: &str,
        port_name: &str,
        listener: u16,
    ) -> Result<BTreeSet<Relay>, &'static str> {
        let list = &self.slices;
        if list["apiVersion"] != DISCOVERY
            || list["kind"] != "EndpointSliceList"
            || (!list["metadata"]["continue"].is_null() && list["metadata"]["continue"] != "")
        {
            return Err(INVALID_SLICE);
        }
        let mut relays = BTreeSet::new();
        let mut uids = BTreeSet::new();
        let mut names = BTreeSet::new();
        let mut addresses = BTreeSet::new();
        for slice in list["items"].as_array().ok_or(INVALID_SLICE)? {
            let meta = &slice["metadata"];
            let name = nonempty(&meta["name"]).ok_or(INVALID_SLICE)?;
            identify(versions, slice, DISCOVERY, "EndpointSlice", ROUTER, name)?;
            let owners = meta["ownerReferences"].as_array().ok_or(INVALID_SLICE)?;
            let owner = named(owners, service).ok_or(INVALID_SLICE)?;
            if meta["labels"]["kubernetes.io/service-name"] != service
                || meta["labels"]["endpointslice.kubernetes.io/managed-by"]
                    != "endpointslice-controller.k8s.io"
                || owner["apiVersion"] != "v1"
                || owner["kind"] != "Service"
                || owner["uid"] != uid
                || owner["controller"] != true
                || slice["addressType"] != "IPv4"
            {
                return Err(INVALID_SLICE);
            }
            // The EndpointSlice controller publishes null lists for zero Pods.
            let endpoints = slice_entries(slice, "endpoints")?;
            let ports = slice_entries(slice, "ports")?;
            if endpoints.is_empty() && ports.is_empty() {
                continue;
            }
            let port = named(ports, port_name).ok_or(INVALID_SLICE)?;
            if port["protocol"] != "UDP" || port["port"] != listener {
                return Err(INVALID_SLICE);
            }
            for endpoint in endpoints {
                let conditions = &endpoint["conditions"];
                if conditions["ready"] == false {
                    continue;
                }
                let target = &endpoint["targetRef"];
                let uid = nonempty(&target["uid"]).ok_or(INVALID_SLICE)?;
                let pod = nonempty(&target["name"]).ok_or(INVALID_SLICE)?;
                let ips = endpoint["addresses"]
                    .as_array()
                    .filter(|a| a.len() == 1)
                    .ok_or(INVALID_SLICE)?;
                let ip = ipv4(&ips[0]).ok_or(INVALID_SLICE)?;
                if conditions["ready"] != true
                    || conditions["terminating"] == true
                    || conditions["serving"] == false
                    || target["namespace"] != ROUTER
                    || target["kind"] != "Pod"
                    || !names.insert(pod)
                    || !uids.insert(uid)
                    || !addresses.insert(ip)
                {
                    return Err(INVALID_SLICE);
                }
                relays.insert(Relay {
                    uid: uid.into(),
                    name: pod.into(),
                    ip,
                });
            }
        }
        Ok(relays)
    }
}

fn slice_entries<'a>(slice: &'a Value, key: &str) -> Result<&'a [Value], &'static str> {
    match slice.get(key) {
        Some(Value::Null) => Ok(&[]),
        Some(Value::Array(entries)) => Ok(entries),
        _ => Err(INVALID_SLICE),
    }
}

fn named<'a>(entries: &'a [Value], name: &str) -> Option<&'a Value> {
    let mut found = entries.iter().filter(|item| item["name"] == name);
    let entry = found.next()?;
    found.next().is_none().then_some(entry)
}

fn ipv4(value: &Value) -> Option<Ipv4Addr> {
    value.as_str()?.parse::<Ipv4Addr>().ok().filter(|ip| {
        !ip.is_unspecified() && !ip.is_loopback() && !ip.is_multicast() && !ip.is_broadcast()
    })
}

fn private_service<'a>(service: &'a Value, selector: &Value) -> Result<&'a [Value], &'static str> {
    let spec = &service["spec"];
    if spec["type"] != "ClusterIP"
        || spec["selector"] != *selector
        || ipv4(&spec["clusterIP"]).is_none()
        || !spec["externalName"].is_null()
        || !spec["externalIPs"].is_null() && spec["externalIPs"] != json!([])
    {
        return Err(INVALID_SERVICE);
    }
    spec["ports"]
        .as_array()
        .map(Vec::as_slice)
        .ok_or(INVALID_SERVICE)
}

fn service_port(ports: &[Value], name: &str, protocol: &str, port: u16) -> bool {
    named(ports, name)
        .is_some_and(|p| p["port"] == port && p["protocol"] == protocol && p["targetPort"] == name)
}

fn pod_port(container: &Value, name: &str, protocol: &str, port: u16) -> bool {
    container["ports"]
        .as_array()
        .and_then(|ports| named(ports, name))
        .is_some_and(|p| p["containerPort"] == port && p["protocol"] == protocol)
}
