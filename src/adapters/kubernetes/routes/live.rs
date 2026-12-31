use super::*;
use crate::domain::{
    delivery::{Entry, MAX_LISTENERS, Route, valid_direct_ip},
    lifecycle::provisioning::Binding,
    present,
    registry::{Policy, Server},
    reservations::Inventory,
};
use serde::Deserialize;
use std::net::Ipv4Addr;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Origin {
    pub(super) slot_id: String,
    pub(super) service: String,
    pub(super) port: u16,
    #[serde(default, deserialize_with = "present")]
    pub(super) direct_ipv4: Option<Ipv4Addr>,
}

pub struct Approved(BTreeMap<String, Origin>);

impl Approved {
    pub fn parse(bytes: &[u8]) -> Result<Self, &'static str> {
        let mut slots = BTreeMap::new();
        let mut pairs = BTreeSet::new();
        let mut addresses = BTreeSet::new();
        for origin in serde_json::from_slice::<Vec<Origin>>(bytes).map_err(|_| INVALID)? {
            if !valid_server_id(&origin.slot_id)
                || !valid_origin_name(&origin.service)
                || origin.port == 0
                || origin.direct_ipv4.is_some_and(|ip| {
                    origin.port != 8777 || !valid_direct_ip(ip) || !addresses.insert(ip)
                })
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

    pub fn assignments<'a>(
        &'a self,
        inventory: &'a Inventory,
    ) -> impl Iterator<Item = (&'a str, &'a str)> {
        inventory
            .assignments()
            .filter(|(_, slot)| self.0.contains_key(*slot))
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
        let token = token().await?;
        RouteReader(|url| self.get::<Value>(url, &token))
            .view(registry, approved, id, slot)
            .await
    }

    pub async fn route_entries(
        &self,
        registry: &Registry,
        approved: &Approved,
    ) -> Result<Vec<Entry>, DiscoveryError> {
        let inventory = self.inventory(registry).await?;
        let token = token().await?;
        RouteReader(|url| self.get::<Value>(url, &token))
            .entries(registry, approved, &inventory)
            .await
    }

    pub async fn authentic_relay(&self, relay: &Relay) -> Result<bool, Unavailable> {
        Ok(self.relay_pod(relay).await?.is_some())
    }

    pub(in crate::adapters::kubernetes) async fn relay_pod(
        &self,
        relay: &Relay,
    ) -> Result<Option<Value>, Unavailable> {
        if !valid_origin_name(&relay.name) || relay.uid.is_empty() {
            return Ok(None);
        }
        let url = format!("{API}/api/v1/namespaces/astro-router/pods/{}", relay.name);
        Ok(self
            .get::<Value>(url, &token().await?)
            .await?
            .filter(|pod| is_relay(pod, relay)))
    }
}

impl<Get, Response> RouteReader<Get>
where
    Get: Fn(String) -> Response,
    Response: Future<Output = Result<Option<Value>, Unavailable>>,
{
    async fn entries(
        &self,
        registry: &Registry,
        approved: &Approved,
        inventory: &Inventory,
    ) -> Result<Vec<Entry>, DiscoveryError> {
        let mut entries = Vec::new();
        for (id, slot) in approved.assignments(inventory) {
            match self.view(registry, approved, id, Some(slot)).await {
                Ok(view) => entries.push(view.entry),
                Err(DiscoveryError::Missing | DiscoveryError::Rejected(_)) => continue,
                Err(err) => return Err(err),
            }
        }
        if entries.len() + registry.servers().len() > MAX_LISTENERS {
            return Err(DiscoveryError::Unavailable);
        }
        entries.sort_by_key(|entry| entry.route.listener_port);
        Ok(entries)
    }

    async fn view(
        &self,
        registry: &Registry,
        approved: &Approved,
        id: &str,
        slot: Option<&str>,
    ) -> Result<View, DiscoveryError> {
        if !valid_server_id(id) || registry.get(id).is_some() {
            return Err(DiscoveryError::Missing);
        }
        let registration = self.registration(id).await?;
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
            let objects = self.read(id, &origin.service, &registration).await?;
            let observation = objects
                .candidate(registry, id, validation::OriginCheck::Approved(origin))
                .map_err(|_| reject())?;
            Ok::<_, DiscoveryError>((observation, objects))
        };
        let (first, _) = read().await?;
        let (second, objects) = read().await?;
        View::from_observations(registration, origin, first, second, objects)
    }
}

impl View {
    fn from_observations(
        registration: Value,
        origin: &Origin,
        first: Observation,
        second: Observation,
        objects: Objects,
    ) -> Result<Self, DiscoveryError> {
        let id = second.server_id.as_str();
        let uid = registration["metadata"]["uid"]
            .as_str()
            .ok_or(Unavailable)?;
        let reject = || DiscoveryError::Rejected(uid.to_owned());
        if first != second
            || registration["metadata"]["resourceVersion"]
                != objects.registration["metadata"]["resourceVersion"]
            || objects.registration["metadata"]["uid"] != uid
        {
            return Err(DiscoveryError::Unavailable);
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
            listener_port: second.listener_port,
            game_service_port: second.game_service_port,
            direct_ipv4: origin.direct_ipv4,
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
                endpoint: second.endpoint,
                listener_port: second.listener_port,
                game_service_port: second.game_service_port,
                ip_acl_path: None,
                ip_acl_binding_id: None,
                recovery: None,
            },
        })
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
    use std::{cell::Cell, future::ready};

    const ID: &str = "contract-test";
    const REVISION: &str =
        "sha256:4f869d4f472e11047c633097472045c06dc51379a006ed8e6d6c83abffbf7171";

    fn direct_fixture() -> Objects {
        let mut objects = super::super::tests::fixture();
        objects.inventory["data"]["reservations.json"] =
            json!(include_str!("../../../../tests/fixtures/reservations.json"));
        objects.registration["status"]["routeRevision"] = json!(REVISION);
        objects.registration["status"]["endpoint"]["port"] = json!(8777);
        objects.workload["spec"]["template"]["spec"]["containers"][0]["ports"][0]["containerPort"] =
            json!(8777);
        objects.game["spec"]["ports"][0]["port"] = json!(8778);
        objects.origin["spec"]["ports"][0]["port"] = json!(8777);
        objects.origin["spec"]["ports"][0]["targetPort"] = json!(18779);
        for (index, slice) in objects.slices["items"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .enumerate()
        {
            slice["ports"][0]["port"] = json!(18779);
            slice["endpoints"][0]["nodeName"] = json!(format!("worker-{index}"));
        }
        objects
    }

    fn direct() -> Origin {
        Origin {
            slot_id: "slot-03".into(),
            service: "slot-03-relay".into(),
            port: 8777,
            direct_ipv4: Some([192, 0, 2, 3].into()),
        }
    }

    fn resource(objects: &Objects, url: &str) -> Value {
        if url.ends_with("/configmaps/astro-route-reservations") {
            objects.inventory.clone()
        } else if url == set_url(ID) {
            objects.workload.clone()
        } else if url.ends_with("/services/contract-test-game") {
            objects.game.clone()
        } else if url.ends_with("/services/contract-test-checker") {
            objects.checker.clone()
        } else if url.ends_with("/services/slot-03-relay") {
            objects.origin.clone()
        } else if url.contains("/endpointslices?") {
            objects.slices.clone()
        } else {
            panic!("unexpected read: {url}")
        }
    }

    #[tokio::test]
    async fn refresh_withdraws_terminating_registration_without_reading_removed_resources() {
        use crate::domain::delivery::Delivery;
        use std::time::Instant;

        let registry =
            Registry::parse(include_str!("../../../../tests/fixtures/registry.json")).unwrap();
        let mut objects = direct_fixture();
        let mut pool: Value = serde_json::from_str(
            objects.inventory["data"]["reservations.json"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        pool["slots"][3]["owner"] =
            json!({"kind":"registration","serverId":"retained","uid":"other-uid"});
        objects.inventory["data"]["reservations.json"] = json!(pool.to_string());
        objects.registration["metadata"]["deletionTimestamp"] = Value::Null;
        let inventory = Inventory::parse(pool.to_string().as_bytes(), &registry).unwrap();
        let approved = Approved::parse(
            br#"[
            {"slot_id":"slot-03","service":"slot-03-relay","port":8777,"direct_ipv4":"192.0.2.3"},
            {"slot_id":"slot-04","service":"slot-04-relay","port":8777,"direct_ipv4":"192.0.2.4"}
        ]"#,
        )
        .unwrap();
        assert_eq!(approved.assignments(&inventory).count(), 2);
        let mut retired = objects.registration.clone();
        retired["metadata"]["name"] = json!("retained");
        retired["metadata"]["uid"] = json!("other-uid");
        retired["metadata"]["deletionTimestamp"] = json!("2026-12-27T12:00:00Z");
        let reader = RouteReader(|url: String| {
            let resource = if url.ends_with("/astroneerservers/retained") {
                retired.clone()
            } else if url.ends_with("/astroneerservers/contract-test") {
                objects.registration.clone()
            } else {
                assert!(
                    !url.contains("retained") && !url.contains("slot-04"),
                    "{url}"
                );
                resource(&objects, &url)
            };
            ready(Ok(Some(resource)))
        });
        let entries = reader
            .entries(&registry, &approved, &inventory)
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        let healthy = entries[0].clone();
        assert_eq!(healthy.route.server_id, ID);
        let mut old = healthy.clone();
        old.route.server_id = "retained".into();
        old.route.registration_uid = "other-uid".into();
        old.route.listener_port = 18780;
        old.route.direct_ipv4 = Some([192, 0, 2, 4].into());
        let mut delivery = Delivery::default();
        let now = Instant::now();
        for relay in &healthy.targets {
            let snapshot = delivery.issue(vec![healthy.clone(), old.clone()], relay, now);
            assert!(delivery.ack(relay, &snapshot.snapshot_id, &snapshot.receipt, now));
        }
        assert!(delivery.installed(&old, now));
        for relay in &healthy.targets {
            let snapshot = delivery.issue(entries.clone(), relay, now);
            assert_eq!(snapshot.routes, std::slice::from_ref(&healthy.route));
            assert!(delivery.ack(relay, &snapshot.snapshot_id, &snapshot.receipt, now));
        }
        assert!(!delivery.installed(&old, now));
        assert!(delivery.installed(&healthy, now));
    }

    #[tokio::test]
    async fn write_recheck_requires_the_same_live_registration() {
        let expected = direct_fixture().registration;
        let check = async |current: Option<Value>| {
            RouteReader(|_| ready(Ok(current.clone())))
                .confirm(ID, &expected)
                .await
        };
        assert!(check(Some(expected.clone())).await.is_ok());
        assert!(matches!(check(None).await, Err(DiscoveryError::Missing)));
        let mut deleting = expected.clone();
        deleting["metadata"]["deletionTimestamp"] = json!("2026-12-27T12:00:00Z");
        assert!(matches!(
            check(Some(deleting)).await,
            Err(DiscoveryError::Missing)
        ));
        for field in ["uid", "resourceVersion"] {
            let mut changed = expected.clone();
            changed["metadata"][field] = json!("changed");
            assert!(matches!(
                check(Some(changed)).await,
                Err(DiscoveryError::Unavailable)
            ));
        }
    }

    #[tokio::test]
    async fn terminating_registration_wins_over_missing_workload_during_either_read() {
        let registry =
            Registry::parse(include_str!("../../../../tests/fixtures/registry.json")).unwrap();
        let approved = Approved(BTreeMap::from([("slot-03".into(), direct())]));
        let objects = direct_fixture();
        for (deleting_on, missing_on) in [(1, 0), (2, 0), (2, 1), (3, 0), (3, 2), (0, 1), (0, 2)] {
            let registrations = Cell::new(0);
            let workloads = Cell::new(0);
            let reader = RouteReader(|url: String| {
                if url.ends_with("/astroneerservers/contract-test") {
                    registrations.set(registrations.get() + 1);
                    let mut registration = objects.registration.clone();
                    if registrations.get() == deleting_on {
                        registration["metadata"]["deletionTimestamp"] =
                            json!("2026-12-27T12:00:00Z");
                    }
                    return ready(Ok(Some(registration)));
                }
                if url == set_url(ID) {
                    workloads.set(workloads.get() + 1);
                    if workloads.get() == missing_on {
                        return ready(Ok(None));
                    }
                }
                ready(Ok(Some(resource(&objects, &url))))
            });
            let view = reader.view(&registry, &approved, ID, Some("slot-03")).await;
            if deleting_on == 0 {
                assert!(matches!(view, Err(DiscoveryError::Unavailable)));
            } else {
                assert!(matches!(view, Err(DiscoveryError::Missing)));
                assert_eq!(workloads.get(), deleting_on - 1);
            }
        }
    }

    fn observe(objects: Objects, origin: &Origin) -> Result<View, DiscoveryError> {
        let registry =
            Registry::parse(include_str!("../../../../tests/fixtures/registry.json")).unwrap();
        let read = || {
            objects
                .candidate(&registry, ID, validation::OriginCheck::Approved(origin))
                .map_err(|_| DiscoveryError::Rejected(ID.to_owned()))
        };
        View::from_observations(
            objects.registration.clone(),
            origin,
            read()?,
            read()?,
            objects,
        )
    }

    #[test]
    fn background_reads_skip_retained_slots_outside_the_approved_pool() {
        let registry =
            Registry::parse(include_str!("../../../../tests/fixtures/registry.json")).unwrap();
        let mut pool: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/reservations.json"))
                .unwrap();
        pool["slots"][3]["owner"] =
            json!({"kind":"registration","serverId":"retained","uid":"other-uid"});
        let inventory = Inventory::parse(pool.to_string().as_bytes(), &registry).unwrap();
        let approved = Approved::parse(br#"[{"slot_id":"slot-03","service":"slot-03-relay","port":8777,"direct_ipv4":"192.0.2.3"}]"#).unwrap();
        assert_eq!(inventory.assignments().count(), 2);
        assert_eq!(
            approved.assignments(&inventory).collect::<Vec<_>>(),
            [(ID, "slot-03")]
        );
    }

    #[test]
    fn direct_live_view_delivers_verified_ports_and_requires_all_current_relay_acks() {
        use crate::domain::delivery::{Delivery, TTL};
        use std::time::Instant;
        let view = observe(direct_fixture(), &direct()).unwrap();
        assert_eq!(view.server.endpoint.to_string(), "192.0.2.3:8777");
        assert_eq!(view.server.listener_port, 18779);
        assert_eq!(view.server.game_service_port, 8778);
        assert_eq!(view.binding.route_revision, REVISION);
        assert_eq!(view.slot, "slot-03");
        let entry = view.entry;
        let now = Instant::now();
        let mut delivery = Delivery::default();
        assert_eq!(entry.targets.len(), 2);
        for relay in &entry.targets {
            let snapshot = delivery.issue(vec![entry.clone()], relay, now);
            assert_eq!(
                serde_json::to_value(&snapshot.routes).unwrap(),
                json!([{
                    "server_id":ID, "registration_uid":"84c0d959-a65d-40cd-bbc1-947991ebc532",
                    "route_revision":REVISION, "listener_port":18779, "game_service_port":8778,
                    "direct_ipv4":"192.0.2.3"
                }])
            );
            assert!(!delivery.installed(&entry, now));
            assert!(delivery.ack(relay, &snapshot.snapshot_id, &snapshot.receipt, now));
        }
        assert!(delivery.installed(&entry, now));
        assert!(!delivery.installed(&entry, now + TTL));
        let mut changed = direct_fixture();
        changed.slices["items"][1]["endpoints"][0]["targetRef"]["uid"] = json!("replacement");
        let replacement = observe(changed, &direct()).unwrap();
        assert!(!delivery.installed(&replacement.entry, now));
    }

    #[test]
    fn direct_live_view_rejects_unapproved_or_changed_bindings_and_preserves_playit() {
        let mut origin = direct();
        origin.direct_ipv4 = None;
        assert!(observe(direct_fixture(), &origin).is_err());
        origin.port = 35769;
        let playit = observe(super::super::tests::fixture(), &origin).unwrap();
        assert!(playit.entry.route.direct_ipv4.is_none());
        assert!(observe(super::super::tests::fixture(), &direct()).is_err());
        origin = direct();
        origin.direct_ipv4 = Some([192, 0, 2, 4].into());
        assert!(observe(direct_fixture(), &origin).is_err());
        origin = direct();
        origin.slot_id = "slot-04".into();
        assert!(observe(direct_fixture(), &origin).is_err());
        for (field, path, value) in [
            ("registration", "/metadata/uid", json!("different")),
            ("registration", "/status/routeRevision", json!("stale")),
            ("registration", "/status/endpoint/port", json!(8778)),
            ("origin", "/spec/ports/0/targetPort", json!(18780)),
            ("slices", "/items/1/ports/0/port", json!(18780)),
            ("game", "/spec/ports/0/port", json!(8777)),
            (
                "workload",
                "/spec/template/spec/containers/0/ports/0/containerPort",
                json!(8778),
            ),
        ] {
            let mut objects = direct_fixture();
            let resource = match field {
                "registration" => &mut objects.registration,
                "origin" => &mut objects.origin,
                "slices" => &mut objects.slices,
                "game" => &mut objects.game,
                "workload" => &mut objects.workload,
                _ => unreachable!(),
            };
            *resource.pointer_mut(path).unwrap() = value;
            assert!(observe(objects, &direct()).is_err(), "{field} {path}");
        }
    }
    #[test]
    fn direct_origins_require_distinct_unicast_addresses_and_udp_8777() {
        let item = json!({"slot_id":"slot-03","service":"slot-03-relay","port":8777,"direct_ipv4":"192.0.2.3"});
        let approve = |items: Value| Approved::parse(items.to_string().as_bytes()).is_ok();
        assert!(approve(json!([item])));
        let mut other = item.clone();
        other["slot_id"] = json!("slot-04");
        other["service"] = json!("slot-04-relay");
        assert!(!approve(json!([item, other])));
        other["direct_ipv4"] = json!("192.0.2.4");
        assert!(approve(json!([item, other])));
        other["port"] = json!(18780);
        assert!(!approve(json!([other])));
        for invalid in [
            json!(null),
            json!("0.0.0.0"),
            json!("127.0.0.1"),
            json!("224.0.0.1"),
            json!("255.255.255.255"),
        ] {
            let mut bad = item.clone();
            bad["direct_ipv4"] = invalid;
            assert!(!approve(json!([bad])));
        }
    }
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
