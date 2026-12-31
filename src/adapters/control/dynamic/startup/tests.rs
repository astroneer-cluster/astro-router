use super::*;
use crate::domain::{
    delivery::Route,
    lifecycle::provisioning::Binding,
    registry::{Policy, Server},
};
use serde_json::Value;

fn fixture() -> (View, String) {
    let data: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/first-start.json"
    ))
    .unwrap();
    let registration = data["registration"].clone();
    let id = registration["spec"]["serverId"].as_str().unwrap();
    let binding = Binding {
        registration_uid: registration["metadata"]["uid"].as_str().unwrap().into(),
        route_revision: registration["status"]["routeRevision"]
            .as_str()
            .unwrap()
            .into(),
        api_operation_id: registration["spec"]["operationId"].as_str().unwrap().into(),
        statefulset_uid: "set".into(),
    };
    let view = View {
        entry: Entry {
            route: Route {
                server_id: id.into(),
                registration_uid: binding.registration_uid.clone(),
                route_revision: binding.route_revision.clone(),
                listener_port: 35769,
                game_service_port: 35769,
                direct_ipv4: None,
            },
            targets: Default::default(),
            resources: Default::default(),
        },
        server: Server {
            server_id: id.into(),
            policy: Policy::OnDemand,
            endpoint: "192.0.2.3:35769".parse().unwrap(),
            listener_port: 35769,
            game_service_port: 35769,
            ip_acl_path: None,
            ip_acl_binding_id: None,
            recovery: None,
        },
        slot: data["slotId"].as_str().unwrap().into(),
        binding,
        registration,
        workload: Value::Null,
    };
    (view, data["idempotencyKey"].as_str().unwrap().into())
}

#[test]
fn terminating_registration_cannot_authorize_a_stale_start() {
    let (mut view, key) = fixture();
    view.registration["metadata"]["deletionTimestamp"] = json!("2026-12-27T12:00:00Z");
    let body = json!({"route_revision":view.binding.route_revision}).to_string();
    assert_eq!(
        authorize(&view, PROVISIONER, &key, Action::Start, body.as_bytes()),
        Err(Error::Missing)
    );
    view.registration["status"]["state"] = json!("succeeded");
    assert_eq!(
        authorize(&view, "operator", "request", Action::Start, b""),
        Err(Error::Missing)
    );
}

#[test]
fn require_matching_revision_role_operation_key_and_stage() {
    let (mut view, key) = fixture();
    let good = json!({"route_revision":view.binding.route_revision}).to_string();
    let request = |view: &View, actor: &str, key: &str, body: &str| {
        authorize(view, actor, key, Action::Start, body.as_bytes())
    };
    assert_eq!(request(&view, PROVISIONER, &key, &good), Ok(()));
    for invalid in [
        "",
        "{}",
        r#"{"route_revision":"old","extra":true}"#,
        r#"["wrong"]"#,
    ] {
        assert_eq!(
            request(&view, PROVISIONER, &key, invalid),
            Err(Error::Invalid)
        );
    }
    assert_eq!(
        request(&view, PROVISIONER, &key, r#"{"route_revision":"old"}"#),
        Err(Error::Rejected)
    );
    assert_eq!(
        request(&view, PROVISIONER, "wrong", &good),
        Err(Error::Forbidden)
    );
    assert_eq!(
        request(&view, "operator", &key, &good),
        Err(Error::Forbidden)
    );
    assert_eq!(
        request(&view, "operator", "request", ""),
        Err(Error::Conflict)
    );
    view.registration["status"]["stage"] = json!("install_route");
    assert_eq!(
        request(&view, PROVISIONER, &key, &good),
        Err(Error::Rejected)
    );
    view.registration["status"]["stage"] = json!("start_server");
    view.registration["status"]["state"] = json!("succeeded");
    assert!(request(&view, "operator", "request", "").is_ok());
    assert!(authorize(&view, "operator", "request", Action::Stop, b"").is_ok());
}

#[tokio::test]
async fn lost_start_response_replays_one_bound_operation_with_lookup_identity() {
    let (view, _) = fixture();
    let mut slot = Slot::initial(
        &view.server.server_id,
        view.binding.clone(),
        None,
        10,
        deadline(&view).unwrap(),
    )
    .unwrap();
    let first = slot.initial_operation().unwrap().operation_id.clone();
    for (submission, code) in [(true, 202), (false, 200), (true, 200)] {
        let persisted = serde_json::to_vec(&slot).unwrap();
        slot = serde_json::from_slice(&persisted).unwrap();
        let op = slot.lifecycle.lookup(PROVISIONER, &first).unwrap();
        let response = render(op, &slot, submission);
        assert_eq!(response.status(), code);
        let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["server_id"], view.server.server_id);
        assert_eq!(body["operation_id"], first);
        assert_eq!(body["registration_uid"], view.binding.registration_uid);
        assert_eq!(body["route_revision"], view.binding.route_revision);
        assert_eq!(body["action"], "start");
        assert!(slot.lifecycle.lookup("other", &first).is_none());
        slot.lifecycle.advance(Action::Start, Actual::Ready, 12);
    }
}
