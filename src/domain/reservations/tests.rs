use super::*;
use serde_json::{Value, json};

const V1: &str = include_str!("../../../tests/fixtures/reservations.json");
const V2: &str = include_str!("../../../tests/fixtures/reservations-v2.json");
const REGISTRY: &str = include_str!("../../../tests/fixtures/registry.json");

fn parse(json: &str) -> Result<Inventory, &'static str> {
    Inventory::parse(json.as_bytes(), &Registry::parse(REGISTRY).unwrap())
}

fn changed(fixture: &str, index: usize, updates: Value) -> String {
    let mut inventory: Value = serde_json::from_str(fixture).unwrap();
    inventory["slots"][index]
        .as_object_mut()
        .unwrap()
        .extend(updates.as_object().unwrap().clone());
    inventory.to_string()
}

#[test]
fn direct_v1_and_playit_v2_discover_only_registration_owned_assignments() {
    for source in [V1, V2] {
        let inventory = parse(source).unwrap();
        assert_eq!(
            inventory.assignments().collect::<Vec<_>>(),
            [("contract-test", "slot-03")]
        );
    }
}

#[test]
fn rejects_invalid_or_conflicting_slots_even_when_unassigned() {
    for fixture in [V1, V2] {
        for changes in [
            json!({"id":"slot-01"}),
            json!({"id":"servers"}),
            json!({"ipv4":"192.0.2.1","advertisedIpv4":"192.0.2.1",
                "port":8777,"advertisedPort":8777,"gamePodPort":8777}),
            json!({"advertisedIpv4":"192.0.2.99"}),
            json!({"listenerPort":18777}),
            json!({"listenerPort":0}),
            json!({"gameServicePort":0}),
            json!({"owner":{"kind":"registration","serverId":"abc","uid":""}}),
            json!({"owner":{"kind":"registration","serverId":"a.b","uid":"ok"}}),
            json!({"owner":{"kind":"registration","serverId":"abc","uid":"bad\nuid"}}),
            json!({"owner":{"kind":"registration","serverId":"factory","uid":"other"}}),
            json!({"owner":{"kind":"registration","serverId":"other","uid":"84c0d959-a65d-40cd-bbc1-947991ebc532"}}),
            json!({"owner":{"kind":"legacy","serverId":"unknown"}}),
        ] {
            assert!(
                parse(&changed(fixture, 3, changes.clone())).is_err(),
                "{changes}"
            );
        }
    }
}

#[test]
fn rejects_malformed_encodings_and_unknown_or_mixed_versions() {
    for input in [
        "[]".to_string(),
        "[1,[]]".to_string(),
        V1.replace("\"version\": 1", "\"version\": 99"),
        V2.replace("\"version\": 2", "\"version\": 1"),
        V1.replace("\"version\": 1", "\"version\": 2"),
        V1.replace("\"slots\":", "\"version\": 1, \"slots\":"),
        V2.replace("\"port\":", "\"port\": 8777, \"port\":"),
        V1.replace("\"kind\":", "\"kind\": \"legacy\", \"kind\":"),
        V1.replace("\"uid\":", "\"uid\": \"uid\", \"uid\":"),
        changed(V1, 3, json!({"ingress":"direct"})),
        changed(V1, 3, json!({"port":8778})),
        changed(
            V1,
            3,
            json!({"ipv4":"192.0.2.3", "advertisedIpv4":"192.0.2.3"}),
        ),
        changed(V2, 3, json!({"backend":"external.example"})),
        changed(V2, 3, json!({"owner":null})),
        changed(V2, 3, json!({"owner":["registration","other","some-uid"]})),
        changed(V2, 3, json!({"originServicePort":65536})),
        changed(
            V2,
            3,
            json!({"ipv4":"192.0.2.003","advertisedIpv4":"192.0.2.003"}),
        ),
    ] {
        assert!(parse(&input).is_err(), "{input}");
    }
}

#[test]
fn checks_legacy_bindings_in_both_directions() {
    for changes in [
        json!({"listenerPort": 18781}),
        json!({"ipv4":"192.0.2.8","advertisedIpv4":"192.0.2.8"}),
        json!({"gameServicePort": 8778}),
        json!({"owner":{"kind":"registration","serverId":"factory","uid":"new"}}),
    ] {
        assert!(
            parse(&changed(V2, 0, changes.clone())).is_err(),
            "{changes}"
        );
    }
    let mut inventory: Value = serde_json::from_str(V1).unwrap();
    inventory["slots"].as_array_mut().unwrap().remove(0);
    assert!(parse(&inventory.to_string()).is_err());
    let mut registry: Value = serde_json::from_str(REGISTRY).unwrap();
    registry["servers"][0]["game_service_port"] = json!(8778);
    let registry = Registry::parse(&registry.to_string()).unwrap();
    for fixture in [V1, V2] {
        let changed = changed(fixture, 0, json!({"gameServicePort":8778}));
        assert!(Inventory::parse(changed.as_bytes(), &registry).is_err());
    }
}

#[test]
fn validates_v2_ingress_and_template_bindings() {
    for changes in [
        json!({"originService":"foo.bar"}),
        json!({"originService":"-foo"}),
        json!({"originService":"x-"}),
        json!({"originService":"0a"}),
        json!({"originService":"A"}),
        json!({"originService":"a".repeat(64)}),
        json!({"originServicePort":0}),
        json!({"ingress":"unknown"}),
        json!({"tunnelId":null}),
        json!({"tunnelId":"00000000-0000-0000-0000-000000000000"}),
        json!({"tunnelId":"3b297abd-cf0a-4321-8123-000000000003"}),
        json!({"tunnelId":"3B297ABD-CF0A-4321-8123-000000000004"}),
        json!({"tunnelId":"3b297abdcf0a43218123000000000004"}),
        json!({"advertisedPort":8777}),
        json!({"gamePodPort":8777}),
        json!({"gamePodPort":0,"port":0,"advertisedPort":0}),
        json!({"ipv4":"224.0.0.1","advertisedIpv4":"224.0.0.1"}),
        json!({"ipv4":"255.255.255.255","advertisedIpv4":"255.255.255.255"}),
        json!({"ipv4":"0.0.0.0","advertisedIpv4":"0.0.0.0"}),
    ] {
        assert!(
            parse(&changed(V2, 3, changes.clone())).is_err(),
            "{changes}"
        );
    }
    assert!(parse(&changed(V2, 1, json!({"originService":"factory-relay"}))).is_err());
    assert!(
        parse(&changed(
            V2,
            0,
            json!({"tunnelId":"3b297abd-cf0a-4321-8123-000000000005"})
        ))
        .is_err()
    );
    let mut inventory: Value = serde_json::from_str(V2).unwrap();
    inventory["slots"][3]
        .as_object_mut()
        .unwrap()
        .remove("tunnelId");
    assert!(parse(&inventory.to_string()).is_err());
    inventory["slots"][3]["ingress"] = json!("direct");
    assert!(parse(&inventory.to_string()).is_err());
}

#[test]
fn permits_reusing_an_origin_with_a_different_port_and_preserves_the_direct_empty_tunnel_field() {
    assert!(parse(&changed(V2, 3, json!({"originService":"slot-03-relay"}))).is_ok());
    let mut inventory: Value = serde_json::from_str(V2).unwrap();
    let slot = &mut inventory["slots"][2];
    slot.as_object_mut().unwrap().remove("tunnelId");
    slot["ingress"] = json!("direct");
    slot["listenerPort"] = json!(18779);
    slot["originServicePort"] = json!(8777);
    slot["gameServicePort"] = json!(8778);
    for key in ["port", "gamePodPort", "advertisedPort"] {
        slot[key] = json!(8777);
    }
    let inventory = parse(&inventory.to_string()).unwrap();
    assert_eq!(
        inventory.assignments().count(),
        0,
        "v2 direct stays offline"
    );
    inventory
        .candidate(
            "contract-test",
            "84c0d959-a65d-40cd-bbc1-947991ebc532",
            "sha256:578aaf065894a4947422cf9c6f893385de51fb421932368eedbea8088cca3df6",
        )
        .unwrap();
}

#[test]
fn rejects_translated_playit_ports_for_owned_and_unassigned_slots() {
    for key in [
        "port",
        "listenerPort",
        "originServicePort",
        "gameServicePort",
        "gamePodPort",
        "advertisedPort",
    ] {
        for index in [2, 3] {
            assert!(
                parse(&changed(V2, index, json!({(key): 8777}))).is_err(),
                "{index} {key}"
            );
        }
    }
}

#[test]
fn binds_legacy_playit_only_to_the_same_static_game_service_port() {
    let json = changed(V2, 3, json!({"owner":{"kind":"legacy","serverId":"pilot"}}));
    let mut registry: Value = serde_json::from_str(REGISTRY).unwrap();
    registry["servers"].as_array_mut().unwrap().push(json!({
        "server_id":"pilot", "policy":"on_demand", "endpoint":"192.0.2.3:35770",
        "listener_port":35770, "game_service_port":35770
    }));
    let validate = |registry: &Value| {
        Inventory::parse(
            json.as_bytes(),
            &Registry::parse(&registry.to_string()).unwrap(),
        )
    };
    assert!(validate(&registry).is_ok());
    registry["servers"][2]["game_service_port"] = json!(8777);
    assert!(validate(&registry).is_err());
}
