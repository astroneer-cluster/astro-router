use super::*;
use crate::application::{Unavailable, Workload, Workloads};
use crate::domain::lifecycle::{Action, State};
use crate::domain::{CheckerStatus, GameInstance, registry::Server};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use reqwest::{Certificate, Client, Identity};

#[tokio::test]
async fn a_lost_term_releases_the_listener_before_longhorn_re_election() {
    use crate::adapters::RecoveryProfile;
    for profile in [
        None,
        Some(RecoveryProfile::Lab),
        Some(RecoveryProfile::LonghornQemu),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let serving = async move { listener.accept().await.map(|_| ()) };
        let lost = async {
            tokio::task::yield_now().await;
            Err("lost".to_string())
        };
        let result = supervise(lost, serving, profile).await;
        if profile == Some(RecoveryProfile::LonghornQemu) {
            assert!(matches!(result, Ok(Term::Lost)));
        } else {
            assert!(result.is_err());
        }
        TcpListener::bind(addr).await.unwrap();
    }
    let failed = async { Err(std::io::Error::other("broken service")) };
    assert!(
        supervise(
            std::future::pending(),
            failed,
            Some(RecoveryProfile::LonghornQemu)
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn acl_delegation_is_checked_even_for_legacy_listeners_with_lifecycle_disabled() {
    use axum::body::{Body, to_bytes};
    let app = Control::new(
        Registry::parse(include_str!("../../../tests/fixtures/registry.json")).unwrap(),
        TestCluster::default(),
        TestCluster::default(),
        false,
    );
    let request = |target: &str, grant: &str| {
        Request::builder()
            .uri("/servers/factory/ip-acl")
            .header("x-astro-actor", "operator")
            .header("x-astro-permission", grant)
            .header("x-astro-server-id", target)
            .body(Body::empty())
            .unwrap()
    };
    for req in [request("factory", "view"), request("second", "operate")] {
        let denied = app.handle(req).await;
        assert_eq!(denied.status(), 403);
        assert_eq!(denied.headers()["cache-control"], "no-store");
    }
    let response = app.handle(request("factory", "operate")).await;
    assert_eq!(response.status(), 200);
    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        body,
        serde_json::json!({"server_id":"factory","binding_id":null,
        "listener_port":18777,"mode":null,"entries":[],"desired_revision":null,
        "applied_revision":null,"status":"unsupported"})
    );
}

#[tokio::test]
async fn relay_read_requires_delegation_and_fresh_evidence_for_one_server() {
    use crate::domain::{delivery::Relay, traffic::Listener};
    use axum::body::{Body, to_bytes};
    let registry = Registry::parse(include_str!("../../../tests/fixtures/registry.json")).unwrap();
    let mut app = Control::new(
        registry,
        TestCluster::default(),
        TestCluster::default(),
        false,
    );
    let request = |target: &str| {
        Request::builder()
            .uri("/servers/factory/relay")
            .header("x-astro-actor", "observer")
            .header("x-astro-permission", "view")
            .header("x-astro-server-id", target)
            .body(Body::empty())
            .unwrap()
    };
    assert_eq!(app.handle(request("factory")).await.status(), 404);
    let reports = SharedReports::default();
    app.reports = Some(reports.clone());
    assert_eq!(app.handle(request("factory")).await.status(), 503);
    let mut invalid = request("factory");
    invalid
        .headers_mut()
        .append("x-astro-permission", "operate".parse().unwrap());
    assert_eq!(app.handle(invalid).await.status(), 403);
    assert_eq!(app.handle(request("second")).await.status(), 404);
    let relay = Relay {
        name: "relay".into(),
        uid: "pod-1".into(),
        ip: [10, 0, 0, 1].into(),
    };
    let listeners = app
        .registry
        .servers()
        .map(|s| Listener {
            server_id: s.server_id.clone(),
            listener_port: s.listener_port,
            route_revision: None,
            limit_drops: Default::default(),
            flows: vec![],
        })
        .collect();
    assert!(
        reports
            .lock()
            .await
            .store(relay, listeners, std::time::Instant::now())
    );
    let response = app.handle(request("factory")).await;
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["relays"][0]["listener"]["server_id"], "factory");
    assert_eq!(body["relays"][0]["relay_pod_uid"], "pod-1");
    assert!(!body.to_string().contains("second"));
}

#[test]
fn candidate_requires_a_pod_uid_and_distinguishes_restarts_in_one_pod() {
    let pod = "22e6ab68-04bb-4db4-b689-af6a0d44b966";
    assert!(candidate("", Some("single")).is_err());
    assert!(candidate(pod, Some("")).is_err());
    assert!(candidate(pod, Some("../single")).is_err());
    let first = candidate(pod, Some("single")).unwrap();
    assert!(first.starts_with(pod));
    assert_ne!(first, candidate(pod, Some("single")).unwrap());
}

#[derive(Default)]
struct TestCluster(std::sync::Mutex<Option<State>>);

#[tokio::test]
async fn protected_status_fails_closed_with_missing_evidence_including_read_only_control() {
    for enabled in [false, true] {
        let registry = Registry::parse(
            r#"{"servers":[
            {"server_id":"factory","policy":"always_on","endpoint":"192.0.2.1:8777",
            "listener_port":18777,"recovery":{"authority":"storage-a","max_age_seconds":15}}
        ]}"#,
        )
        .unwrap();
        let state =
            serde_json::from_str(r#"{"server_id":"factory","intent":"automatic","operations":[]}"#)
                .unwrap();
        let app = Control::new(
            registry,
            TestCluster(std::sync::Mutex::new(Some(state))),
            TestCluster::default(),
            enabled,
        );
        let req = Request::builder()
            .uri("/servers/factory")
            .body(axum::body::Body::empty())
            .unwrap();
        assert_eq!(app.handle(req).await.status(), 503);
    }
}

impl Platform for TestCluster {
    type Version = ();
    async fn load(&self, _: &Server) -> Result<(State, ()), Unavailable> {
        Ok((self.0.lock().unwrap().clone().ok_or(Unavailable)?, ()))
    }
    async fn save(&self, _: &Server, state: &State, _: ()) -> Result<(), Unavailable> {
        *self.0.lock().unwrap() = Some(state.clone());
        Ok(())
    }
    async fn scale(&self, _: &Server, _: Action) -> Result<(), Unavailable> {
        panic!("HTTP submission must be asynchronous");
    }
}

impl Workloads for TestCluster {
    async fn read(&self, server: &Server) -> Result<Workload, Unavailable> {
        match server.server_id.as_str() {
            "factory" => Ok(Workload::Stopped),
            "second" => Err(Unavailable),
            _ => panic!("unregistered lookup"),
        }
    }
}

impl Health for TestCluster {
    async fn status(&self, _: &GameInstance) -> Result<CheckerStatus, &'static str> {
        panic!("stopped or unavailable servers have no running game");
    }
}

fn client_credentials() -> (String, Identity) {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let key = KeyPair::generate().unwrap();
    let ca = params.self_signed(&key).unwrap().pem();
    let issuer = Issuer::new(params, key);
    let key = KeyPair::generate().unwrap();
    let cert = CertificateParams::default()
        .signed_by(&key, &issuer)
        .unwrap();
    let pem = cert.pem() + &key.serialize_pem();
    (ca, Identity::from_pem(pem.as_bytes()).unwrap())
}

#[tokio::test]
async fn control_requires_api_identity_and_exposes_only_registered_reads() {
    let (ca, valid) = client_credentials();
    let (_, other) = client_credentials();
    let server = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let cert = server.cert.pem();
    let tls = acceptor(
        cert.as_bytes(),
        server.signing_key.serialize_pem().as_bytes(),
        ca.as_bytes(),
    )
    .unwrap();
    let registry = Registry::parse(r#"{"servers":[
        {"server_id":"factory","policy":"on_demand","endpoint":"192.0.2.1:8777","listener_port":18777},
        {"server_id":"second","policy":"always_on","endpoint":"192.0.2.2:8777","listener_port":18778}
    ]}"#).unwrap();
    let app = Control::new(
        registry,
        TestCluster::default(),
        TestCluster::default(),
        false,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}/servers", listener.local_addr().unwrap());
    let task = tokio::spawn(serve(listener, tls, app));
    let client = |identity| {
        let mut builder = Client::builder()
            .tls_certs_only([Certificate::from_pem(cert.as_bytes()).unwrap()])
            .no_proxy()
            .timeout(Duration::from_secs(3));
        if let Some(identity) = identity {
            builder = builder.identity(identity);
        }
        builder.build().unwrap()
    };
    let factory = format!("{url}/factory");
    for credentials in [None, Some(other)] {
        assert!(client(credentials).get(&factory).send().await.is_err());
    }
    let api = client(Some(valid));
    let response = api.get(&factory).send().await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert!(response.text().await.unwrap().contains("\"scaled_down\""));
    assert_eq!(api.post(&factory).send().await.unwrap().status(), 405);
    for path in ["", "/unknown", "/factory/start"] {
        assert_eq!(
            api.get(format!("{url}{path}"))
                .send()
                .await
                .unwrap()
                .status(),
            404
        );
    }
    assert_eq!(
        api.get(format!("{url}/second"))
            .send()
            .await
            .unwrap()
            .status(),
        503
    );
    task.abort();
}

#[tokio::test]
async fn lifecycle_requires_scoped_delegation_and_tracks_joining_actors() {
    use axum::body::{Body, to_bytes};
    let registry=Registry::parse(r#"{"servers":[{"server_id":"factory","policy":"on_demand","endpoint":"192.0.2.1:8777","listener_port":18777}]}"#).unwrap();
    let platform = TestCluster::default();
    *platform.0.lock().unwrap() = Some(
        serde_json::from_str(r#"{"server_id":"factory","intent":"automatic","operations":[]}"#)
            .unwrap(),
    );
    let app = Control::new(registry, platform, TestCluster::default(), true);
    let request = |method, path: &str, actor: &str, permission: &str| {
        Request::builder()
            .method(method)
            .uri(path)
            .header("X-Astro-Actor", actor)
            .header("X-Astro-Permission", permission)
            .header("X-Astro-Server-Id", "factory")
    };
    let call =
        |actor: &str, grant: &str| request(Method::POST, "/servers/factory/start", actor, grant);
    let post = |actor: &str| call(actor, "operate").header("Idempotency-Key", "a");
    let empty = |builder: axum::http::request::Builder| builder.body(Body::empty()).unwrap();
    assert_eq!(app.handle(empty(call("actor", "view"))).await.status(), 403);
    assert_eq!(
        app.handle(empty(post("actor").header("X-Astro-Actor", "actor2")))
            .await
            .status(),
        403
    );
    assert_eq!(
        app.handle(empty(call("actor", "operate"))).await.status(),
        400
    );
    assert_eq!(
        app.handle(empty(post("actor").header("Idempotency-Key", "b")))
            .await
            .status(),
        400
    );
    assert_eq!(
        app.handle(post("actor").body(Body::from("{}")).unwrap())
            .await
            .status(),
        400
    );
    let mut operation = None;
    for actor in ["actor", "actor2"] {
        let response = app.handle(empty(post(actor))).await;
        assert_eq!(response.status(), 202);
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["action"], "start");
        assert_eq!(value["state"], "queued");
        if let Some(previous) = operation.replace(value.clone()) {
            assert_eq!(previous, value);
        }
    }
    let stop = request(Method::POST, "/servers/factory/stop", "actor", "operate")
        .header("Idempotency-Key", "c");
    assert_eq!(app.handle(empty(stop)).await.status(), 409);
    let path = format!(
        "/operations/{}",
        operation.unwrap()["operation_id"].as_str().unwrap()
    );
    for (actor, code) in [("actor", 200), ("actor2", 200), ("stranger", 404)] {
        let poll = request(Method::GET, &path, actor, "view");
        assert_eq!(app.handle(empty(poll)).await.status(), code);
    }
}
