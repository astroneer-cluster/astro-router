use super::*;
use crate::application::{Unavailable, Workload};
use crate::domain::{CheckerStatus, GameInstance, registry::Server};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use reqwest::{Certificate, Client, Identity};

struct TestCluster;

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
    let app = Control {
        registry,
        workloads: TestCluster,
        checker: TestCluster,
    };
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
