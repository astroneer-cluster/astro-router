use super::*;
use serde_json::json;

const ID: &str = "contract-test";
const ORIGIN: &str = "slot-03-relay";
const RELAY_UID: &str = "54ee72d1-3640-4a48-9082-000000000008";
const REVISION: &str = "sha256:58996174fa49988129b2eea84abb7183d2a5d6d31a5da8612d04ed2473145c8a";
const PORT: u16 = 35769;

fn registry() -> Registry {
    Registry::parse(include_str!("../../../../tests/fixtures/registry.json")).unwrap()
}

fn shared_fixture() -> Objects {
    let data: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/route-preflight.json"
    ))
    .unwrap();
    Objects {
        registration: data["registration"].clone(),
        inventory: data["inventory"].clone(),
        workload: data["workload"].clone(),
        game: data["game"].clone(),
        checker: data["checker"].clone(),
        origin: data["origin"].clone(),
        slices: data["slices"].clone(),
    }
}

pub(super) fn fixture() -> Objects {
    let mut objects = shared_fixture();
    let slice = &objects.slices["items"][0];
    let mut other = slice.clone();
    other["metadata"]["name"] = json!("another-slice");
    other["metadata"]["uid"] = json!("another-slice-uid");
    other["endpoints"][0]["targetRef"]["name"] = json!("relay-a");
    other["endpoints"][0]["targetRef"]["uid"] = json!("relay-a-uid");
    other["endpoints"][0]["addresses"][0] = json!("10.42.0.100");
    objects.slices["items"].as_array_mut().unwrap().push(other);
    objects
}

fn inspect(objects: &Objects) -> Result<Observation, &'static str> {
    objects.validate(&registry(), ID, ORIGIN, PORT)
}

#[test]
fn checks_the_shared_preflight_fixture_without_reported_installation() {
    let mut objects = shared_fixture();
    assert_eq!(
        serde_json::to_value(inspect(&objects).unwrap()).unwrap(),
        json!({"server_id":ID, "route_revision":REVISION, "relay_pod_uids":[RELAY_UID]})
    );
    objects.slices["items"][0]["endpoints"][0]["conditions"]["ready"] = json!(false);
    assert!(inspect(&objects).is_err());
    assert!(
        objects
            .candidate(
                &registry(),
                ID,
                validation::OriginCheck::Diagnostic(ORIGIN, PORT)
            )
            .unwrap()
            .targets
            .is_empty()
    );
}

#[test]
fn empty_controller_slices_keep_bootstrap_pending_without_relaxing_ownership_or_ports() {
    let mut objects = shared_fixture();
    let candidate = |objects: &Objects| {
        objects.candidate(
            &registry(),
            ID,
            validation::OriginCheck::Diagnostic(ORIGIN, PORT),
        )
    };
    for empty in [Value::Null, json!([])] {
        let slice = &mut objects.slices["items"][0];
        slice["ports"] = empty.clone();
        slice["endpoints"] = empty;
        assert!(candidate(&objects).unwrap().targets.is_empty());
        assert!(inspect(&objects).is_err());
    }
    objects.slices["items"][0]["metadata"]["ownerReferences"][0]["uid"] = json!("stale");
    assert!(candidate(&objects).is_err());
    objects = shared_fixture();
    objects.slices["items"][0]["ports"] = Value::Null;
    assert!(candidate(&objects).is_err());
    objects.slices["items"] = json!([]);
    assert!(candidate(&objects).unwrap().targets.is_empty());
}

#[test]
fn observes_all_ready_relays_when_the_game_has_no_pod_or_endpoint() {
    let mut objects = fixture();
    let first = inspect(&objects).unwrap();
    assert_eq!(
        serde_json::to_value(&first).unwrap(),
        json!({
            "server_id":ID, "route_revision":REVISION, "relay_pod_uids":[RELAY_UID,"relay-a-uid"]
        })
    );
    objects.slices["items"][0]["endpoints"][0]["conditions"]["ready"] = json!(false);
    let second = inspect(&objects).unwrap();
    assert_eq!(second.relay_pod_uids.len(), 1);
    assert!(second.relay_pod_uids.contains("relay-a-uid"));
    objects.workload["metadata"]["resourceVersion"] = json!("13");
    assert_ne!(second, inspect(&objects).unwrap());
}

#[test]
fn rejects_foreign_unprepared_or_stale_registrations_and_origins() {
    let objects = fixture();
    assert!(objects.validate(&registry(), ID, "wrong", PORT).is_err());
    assert!(objects.validate(&registry(), ID, ORIGIN, 8777).is_err());
    for (path, value) in [
        ("/metadata/uid", json!("another")),
        ("/metadata/name", json!("other")),
        ("/metadata/namespace", json!("astro-router")),
        ("/spec/serverId", json!("other")),
        ("/status/endpoint/port", json!(8777)),
        ("/status/endpoint/ipv4", json!("192.0.2.9")),
        ("/status/routeRevision", json!("old")),
        ("/status/resourcesPrepared", json!(false)),
        ("/status/stage", json!("prepare_resources")),
        ("/status/state", json!("failed")),
    ] {
        let mut objects = fixture();
        *objects.registration.pointer_mut(path).unwrap() = value;
        assert!(inspect(&objects).is_err(), "{path}");
    }
}

#[test]
fn rejects_broadened_selectors_and_wrong_workload_ports() {
    for (path, value) in [
        ("/spec/selector/matchLabels", json!({})),
        ("/spec/template/metadata/labels", json!({})),
        ("/metadata/labels", json!({})),
        ("/spec/replicas", json!(2)),
        (
            "/spec/template/spec/containers/0/ports/0/containerPort",
            json!(8777),
        ),
        (
            "/spec/template/spec/containers/1/env/0/value",
            json!("other"),
        ),
        (
            "/spec/template/spec/containers/1/ports/0/protocol",
            json!("UDP"),
        ),
    ] {
        let mut objects = fixture();
        *objects.workload.pointer_mut(path).unwrap() = value;
        assert!(inspect(&objects).is_err(), "{path}");
    }
    for index in 0..3 {
        for (path, value) in [
            ("/spec/selector", json!({})),
            ("/spec/clusterIP", json!("None")),
            ("/spec/type", json!("NodePort")),
            ("/spec/ports/0/port", json!(9999)),
            ("/spec/ports/0/targetPort", json!(1234)),
        ] {
            let mut objects = fixture();
            let service = [&mut objects.game, &mut objects.checker, &mut objects.origin][index]
                .pointer_mut(path)
                .unwrap();
            *service = value;
            assert!(inspect(&objects).is_err(), "{path} {index}");
        }
    }
    let mut objects = fixture();
    objects.game["spec"]["publishNotReadyAddresses"] = json!(false);
    assert!(inspect(&objects).is_err());
    let mut objects = fixture();
    let containers = objects.workload["spec"]["template"]["spec"]["containers"]
        .as_array_mut()
        .unwrap();
    containers[1]["ports"].as_array_mut().unwrap().push(json!({
        "name":"game","protocol":"UDP","containerPort":9999
    }));
    containers.swap(0, 1);
    assert!(inspect(&objects).is_err());
}

#[test]
fn rejects_incomplete_ambiguous_or_stale_origin_coverage() {
    for (path, value) in [
        ("/items", json!([])),
        ("/items/0/metadata/ownerReferences/0/uid", json!("old")),
        ("/items/0/metadata/labels", json!({})),
        (
            "/items/0/metadata/labels/endpointslice.kubernetes.io~1managed-by",
            json!("manual"),
        ),
        ("/items/0/ports/0/port", json!(18779)),
        ("/items/0/ports/0/protocol", json!("TCP")),
        ("/items/0/ports/0/name", json!("different")),
        ("/items/0/endpoints/0/targetRef/uid", json!("relay-a-uid")),
        ("/items/0/endpoints/0/targetRef/namespace", json!("other")),
        (
            "/items/0/endpoints/0/conditions",
            json!({"ready":true,"terminating":true}),
        ),
    ] {
        let mut objects = fixture();
        *objects.slices.pointer_mut(path).unwrap() = value;
        assert!(inspect(&objects).is_err(), "{path}");
    }
    let mut objects = fixture();
    objects.slices["metadata"]["continue"] = json!("more");
    assert!(inspect(&objects).is_err());
}

#[test]
fn requires_exact_origin_target_and_consistent_metadata() {
    let mut objects = fixture();
    objects.origin["spec"]["ports"][0]["targetPort"] = json!("wrong");
    assert!(inspect(&objects).is_err());
    let mut objects = fixture();
    objects.checker["metadata"]["labels"]["app.kubernetes.io/instance"] = json!("other");
    assert!(inspect(&objects).is_err());
    let mut objects = fixture();
    objects.slices["items"][0]["endpoints"][0]["targetRef"]["name"] = json!("relay-a");
    assert!(inspect(&objects).is_err());
}

#[test]
fn matches_a_shared_origin_by_udp_port_and_name_on_every_slice() {
    let mut objects = fixture();
    let data = &mut objects.inventory["data"]["reservations.json"];
    let mut slots: Value = serde_json::from_str(data.as_str().unwrap()).unwrap();
    slots["slots"][3]["originService"] = json!(ORIGIN);
    *data = json!(slots.to_string());
    objects.origin["spec"]["ports"] = json!([
        {"name":"world-b","port":35770,"protocol":"UDP","targetPort":35770},
        {"name":"world-a","port":35769,"protocol":"UDP","targetPort":35769}
    ]);
    for slice in objects.slices["items"].as_array_mut().unwrap() {
        slice["ports"] = json!([
            {"name":"world-a","port":35769,"protocol":"UDP"},
            {"name":"world-b","port":35770,"protocol":"UDP"}
        ]);
    }
    assert_eq!(inspect(&objects).unwrap().relay_pod_uids.len(), 2);
    let port = &mut objects.slices["items"][1]["ports"][0];
    port["name"] = json!("wrong");
    assert!(inspect(&objects).is_err());
    objects.slices["items"][1]["ports"][0]["name"] = json!("world-a");
    objects.origin["spec"]["ports"][0]["name"] = json!("world-a");
    assert!(inspect(&objects).is_err());
}

#[test]
fn handles_items_with_type_metadata_inherited_from_the_typed_list() {
    let mut objects = fixture();
    let item = objects.slices["items"][0].as_object_mut().unwrap();
    item.remove("apiVersion");
    item.remove("kind");
    assert!(inspect(&objects).is_ok());
    objects.slices["items"][0]["kind"] = json!("Service");
    assert!(inspect(&objects).is_err());
}
