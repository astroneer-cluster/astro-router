use super::*;
use crate::{
    application::Unavailable,
    domain::{
        acl::{State, delivery::Instance},
        registry::Server,
    },
};
use serde_json::Value;
use tokio::sync::Mutex;

const BINDING: &str = "11111111-1111-4111-8111-111111111111";
struct TestStore(Mutex<String>);
impl Store for TestStore {
    type Version = ();
    async fn read(&self, s: &Server) -> Result<(State, ()), Unavailable> {
        let raw = self.0.lock().await;
        Ok((State::load(&raw, s).map_err(|_| Unavailable)?, ()))
    }
    async fn write(&self, _: &Server, state: &State, _: ()) -> Result<(), Unavailable> {
        *self.0.lock().await = serde_json::to_string(state).unwrap();
        Ok(())
    }
    async fn instance(
        &self,
        pod: &Relay,
        _: &Registry,
        _: &str,
    ) -> Result<Option<(Instance, bool)>, Unavailable> {
        Ok((pod.uid == "accepted").then(|| {
            (
                Instance {
                    pod: pod.clone(),
                    container: "one".into(),
                },
                true,
            )
        }))
    }
}

fn setup() -> (Registry, Control<TestStore>) {
    let registry = Registry::parse(include_str!(
        "../../../../tests/fixtures/static-acl-registry.json"
    ))
    .unwrap();
    let store = TestStore(Mutex::new(
        include_str!("../../../../tests/fixtures/static-acl.json").into(),
    ));
    let app = Control::new(store, registry.clone(), "node".into());
    (registry, app)
}

fn request(
    method: &str,
    suffix: &str,
    key: &str,
    revision: u64,
    body: impl Into<Body>,
) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(format!("/servers/factory/ip-acl{suffix}"))
        .header("x-astro-actor", "alice")
        .header("x-astro-permission", "operate")
        .header("x-astro-server-id", "factory")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .header("if-match", format!("\"{BINDING}:{revision}\""))
        .body(body.into())
        .unwrap()
}

async fn check(response: Response, code: u16) -> Value {
    assert_eq!(response.status(), code);
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert!(!response.headers().contains_key("etag"));
    serde_json::from_slice(&to_bytes(response.into_body(), 65536).await.unwrap()).unwrap()
}

#[tokio::test]
async fn delegated_edits_and_replays_never_require_a_running_game() {
    let (registry, app) = setup();
    let call = |req| manage(Some(&app), &registry, req);
    let add = || {
        request(
            "POST",
            "/entries",
            "add",
            1,
            json!({"cidr":"198.51.100.11/29"}).to_string(),
        )
    };
    let initial = check(call(add()).await, 202).await;
    assert_eq!(initial["entries"][0]["cidr"], "198.51.100.8/29");
    assert_eq!(initial["status"], "pending");
    assert!(initial["applied_revision"].is_null());
    assert_eq!(initial["desired_revision"], 2);
    assert_eq!(initial, check(call(add()).await, 202).await);
    let retry = request(
        "POST",
        "/entries",
        "add",
        1,
        json!({"cidr":"198.51.100.8/29","expires_at":null}).to_string(),
    );
    assert_eq!(initial, check(call(retry).await, 202).await);
    let mode = || {
        request(
            "PUT",
            "/mode",
            "open",
            2,
            json!({"mode":"open"}).to_string(),
        )
    };
    let open = check(call(mode()).await, 202).await;
    assert_eq!(open["mode"], "open");
    assert_eq!(
        check(call(add()).await, 412).await["code"],
        "stale_revision"
    );
    let id = initial["entries"][0]["entry_id"].as_str().unwrap();
    let remove = request("DELETE", &format!("/entries/{id}"), "delete", 3, "");
    let empty = check(call(remove).await, 202).await;
    assert_eq!(empty["entries"], json!([]));
    assert_eq!(empty["desired_revision"], 4);
    assert_eq!(
        empty,
        check(call(request("GET", "", "read", 0, "")).await, 200).await
    );
}

#[tokio::test]
async fn malformed_inputs_cannot_disclose_entries_or_mutate_state() {
    let (registry, app) = setup();
    let invalid = |body| request("POST", "/entries", "add", 1, body);
    let mut missing = invalid(r#"{"cidr":"192.0.2.8"}"#);
    missing.headers_mut().remove("if-match");
    let mut duplicate = invalid(r#"{"cidr":"192.0.2.8"}"#);
    duplicate
        .headers_mut()
        .append("x-astro-actor", "bob".parse().unwrap());
    let mut weak = invalid(r#"{"cidr":"192.0.2.8"}"#);
    weak.headers_mut().append("if-match", "*".parse().unwrap());
    let mut no_key = invalid(r#"{"cidr":"192.0.2.8"}"#);
    no_key.headers_mut().remove("idempotency-key");
    for (req, status) in [
        (missing, 428),
        (duplicate, 403),
        (weak, 400),
        (no_key, 400),
        (invalid(r#"{"cidr":"192.0.2.8","extra":true}"#), 400),
        (invalid(r#"["192.0.2.8",null]"#), 400),
        (request("PUT", "/mode", "mode", 1, r#"["open"]"#), 400),
        (invalid(r#"{"cidr":"192.0.2.8","cidr":"192.0.2.9"}"#), 400),
        (request("POST", "/entries", "add", 1, "x".repeat(4097)), 413),
        (request("DELETE", "/entries/bad", "remove", 1, ""), 400),
        (request("GET", "", "read", 1, "body"), 400),
        (request("GET", "?other", "read", 1, ""), 400),
        (request("PUT", "", "open", 1, ""), 405),
    ] {
        let body = check(manage(Some(&app), &registry, req).await, status).await;
        assert_eq!(body.as_object().unwrap().len(), 1);
        assert!(body["code"].is_string());
    }
    let unchanged = check(
        manage(Some(&app), &registry, request("GET", "", "read", 0, "")).await,
        200,
    )
    .await;
    assert_eq!(unchanged["desired_revision"], 1);
}

#[tokio::test]
async fn delivery_requires_verified_instance_and_one_use_receipt() {
    let (_, app) = setup();
    let mut pod = Relay {
        name: "relay".into(),
        uid: "foreign".into(),
        ip: [10, 0, 0, 1].into(),
    };
    let get = || {
        Request::builder()
            .uri(DELIVERY)
            .body(Body::empty())
            .unwrap()
    };
    assert_eq!(delivery(&app, get(), pod.clone()).await.unwrap_err(), 403);
    pod.uid = "accepted".into();
    let snapshot = delivery(&app, get(), pod.clone()).await.unwrap();
    let bytes = to_bytes(snapshot.into_body(), 65536).await.unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["ttl_ms"], 15000);
    assert_eq!(value["policies"][0]["binding_id"], BINDING);
    assert!(value["policies"][0].get("replays").is_none());
    let id = value["snapshot_id"].as_str().unwrap();
    let ack = || {
        Request::builder()
            .method("POST")
            .uri(format!("{DELIVERY}/{id}/ack"))
            .body(Body::from(json!({"receipt":value["receipt"]}).to_string()))
            .unwrap()
    };
    assert_eq!(
        delivery(&app, ack(), pod.clone()).await.unwrap().status(),
        204
    );
    assert_eq!(delivery(&app, ack(), pod).await.unwrap_err(), 409);
}
