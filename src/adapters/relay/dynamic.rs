use super::{FlowLimits, Registry, Target, credential, env, forward};
use crate::domain::delivery::{REQUEST_TIMEOUT, Route, Snapshot, TTL, valid_routes};
use reqwest::{
    Certificate, Client, Identity, StatusCode,
    header::{HeaderMap, HeaderValue},
    redirect::Policy,
};
use std::{collections::BTreeMap, io, net::Ipv4Addr, time::Duration};
use tokio::{
    net::{TcpListener, UdpSocket},
    task::JoinSet,
    time::{Instant, sleep, timeout_at},
};
use uuid::Uuid;

const URL: &str = "https://astro-router-control.astro-router.svc:8445/internal/relay/routes";
const INTERVAL: Duration = Duration::from_secs(2);

pub(super) fn client() -> Result<Client, String> {
    let ca = credential("ROUTER_RELAY_SERVER_CA_FILE")?;
    let mut pem = credential("ROUTER_RELAY_CLIENT_CERT_FILE")?;
    pem.push(b'\n');
    pem.extend(credential("ROUTER_RELAY_CLIENT_KEY_FILE")?);
    let mut headers = HeaderMap::new();
    for (key, variable) in [
        ("x-astro-relay-pod-name", "ROUTER_POD_NAME"),
        ("x-astro-relay-pod-uid", "ROUTER_POD_UID"),
    ] {
        let value = env::var(variable).map_err(|_| format!("missing {variable}"))?;
        headers.insert(
            key,
            HeaderValue::from_str(&value).map_err(|_| format!("invalid {variable}"))?,
        );
    }
    Client::builder()
        .tls_certs_only(Certificate::from_pem_bundle(&ca).map_err(|_| "invalid relay server CA")?)
        .identity(Identity::from_pem(&pem).map_err(|_| "invalid relay client identity")?)
        .default_headers(headers)
        .https_only(true)
        .no_proxy()
        .redirect(Policy::none())
        .timeout(REQUEST_TIMEOUT)
        .retry(reqwest::retry::never())
        .build()
        .map_err(|_| "invalid relay TLS configuration".into())
}

struct Bound {
    route: Route,
    worker: JoinSet<io::Result<()>>,
}

#[derive(Default)]
struct Active {
    stats: Option<super::stats::Listeners>,
    listeners: BTreeMap<u16, Bound>,
    ready: JoinSet<io::Result<()>>,
}

impl Active {
    fn withdraw(&mut self, registry: &Registry) {
        self.listeners.clear();
        // A shared Pod remains eligible for the independently bound static
        // listeners. Installation always requires fresh per-slot ACKs.
        if registry.servers().len() == 0 {
            self.ready.abort_all();
            self.ready = JoinSet::new();
        }
    }
    async fn apply(
        &mut self,
        registry: &Registry,
        routes: Vec<Route>,
        limits: &FlowLimits,
    ) -> Result<(), ()> {
        if !valid_routes(&routes, registry) {
            return Err(());
        }
        self.listeners.retain(|_, bound| {
            routes.contains(&bound.route) && bound.worker.try_join_next().is_none()
        });
        let mut pending = Vec::new();
        for route in routes {
            if self.listeners.contains_key(&route.listener_port) {
                continue;
            }
            let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, route.listener_port))
                .await
                .map_err(|_| ())?;
            pending.push((route, socket));
        }
        // No yield between activating the first and last new listener.
        for (route, socket) in pending {
            let target = Target {
                host: format!("{}-game.astro-servers.svc", route.server_id),
                port: route.game_service_port,
                stats: self.stats.as_ref().map(|listeners| {
                    listeners.listen(
                        &route.server_id,
                        route.listener_port,
                        Some(route.route_revision.clone()),
                    )
                }),
            };
            let mut worker = JoinSet::new();
            worker.spawn(forward(socket, target, limits.clone()));
            self.listeners
                .insert(route.listener_port, Bound { route, worker });
        }
        Ok(())
    }

    async fn ready(&mut self) -> Result<(), ()> {
        if self.ready.try_join_next().is_some() {
            return Err(());
        }
        if self.ready.is_empty() {
            let listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, 8446))
                .await
                .map_err(|_| ())?;
            self.ready.spawn(async move {
                loop {
                    listener.accept().await?;
                }
            });
        }
        Ok(())
    }
}

async fn fetch(client: &Client, url: &str) -> Result<(Instant, Snapshot), ()> {
    let requested = Instant::now();
    let mut response = client.get(url).send().await.map_err(|_| ())?;
    if response.status() != StatusCode::OK {
        return Err(());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| ())? {
        if bytes.len() + chunk.len() > 128 * 1024 {
            return Err(());
        }
        bytes.extend_from_slice(&chunk);
    }
    let snapshot: Snapshot = serde_json::from_slice(&bytes).map_err(|_| ())?;
    if snapshot.ttl_ms != TTL.as_millis() as u64
        || Uuid::parse_str(&snapshot.snapshot_id).is_err()
        || Uuid::parse_str(&snapshot.receipt).is_err()
    {
        return Err(());
    }
    Ok((requested + TTL, snapshot))
}

async fn refresh(
    client: &Client,
    registry: &Registry,
    limits: &FlowLimits,
    active: &mut Active,
) -> Result<Instant, ()> {
    for retry in [false, true] {
        let (expires, snapshot) = fetch(client, URL).await?;
        active.apply(registry, snapshot.routes, limits).await?;
        let body = serde_json::json!({"receipt":snapshot.receipt});
        let ack = client
            .post(format!("{URL}/{}/ack", snapshot.snapshot_id))
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .map_err(|_| ())?;
        if ack.status() == StatusCode::CONFLICT && !retry {
            continue;
        }
        if ack.status() != StatusCode::NO_CONTENT {
            return Err(());
        }
        active.ready().await?;
        return Ok(expires);
    }
    Err(())
}

pub(super) async fn run(
    registry: &Registry,
    limits: FlowLimits,
    stats: Option<super::stats::Listeners>,
) -> Result<(), String> {
    let client = client()?;
    let mut active = Active {
        stats,
        ..Active::default()
    };
    let mut expiry = Instant::now() + TTL;
    loop {
        match timeout_at(expiry, refresh(&client, registry, &limits, &mut active)).await {
            Ok(Ok(next)) => expiry = next,
            _ => {
                active.withdraw(registry);
                expiry = Instant::now() + TTL;
            }
        }
        if timeout_at(expiry, sleep(INTERVAL)).await.is_err() {
            active.withdraw(registry);
            expiry = Instant::now() + TTL;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{bind, round_trip, target};
    use super::*;

    #[tokio::test]
    async fn delayed_snapshot_does_not_extend_the_local_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let responder = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let (mut socket, _) = listener.accept().await.unwrap();
            let start = Instant::now();
            assert!(socket.read(&mut [0; 4096]).await.unwrap() > 0);
            sleep(Duration::from_millis(30)).await;
            let body=serde_json::json!({"snapshot_id":Uuid::new_v4().to_string(),"receipt":Uuid::new_v4().to_string(),"ttl_ms":15000,"routes":[]}).to_string();
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
            start
        });
        let client = Client::builder().no_proxy().build().unwrap();
        let (expires, _) = fetch(&client, &url).await.unwrap();
        let received = responder.await.unwrap();
        assert!(expires <= received + TTL);
    }

    #[tokio::test]
    async fn withdrawing_dynamic_configuration_preserves_legacy_listener_and_readiness() {
        let registry =
            Registry::parse(include_str!("../../../tests/fixtures/registry.json")).unwrap();
        let legacy = bind(Ipv4Addr::LOCALHOST, 0).await;
        let backend = bind(Ipv4Addr::LOCALHOST, 0).await;
        let client = bind(Ipv4Addr::LOCALHOST, 0).await;
        let address = legacy.local_addr().unwrap();
        let serving = tokio::spawn(forward(legacy, target(&backend), FlowLimits::default()));
        let mut active = Active::default();
        active.ready.spawn(std::future::pending());
        round_trip(&client, address, &backend, b"before", b"static").await;
        active.withdraw(&registry);
        assert_eq!(active.ready.len(), 1);
        round_trip(&client, address, &backend, b"after", b"static").await;
        active.withdraw(&Registry::parse(r#"{"servers":[]}"#).unwrap());
        assert!(active.ready.is_empty());
        serving.abort();
    }
    #[tokio::test]
    async fn failed_second_bind_never_activates_partial_table() {
        let registry = Registry::parse(r#"{"servers":[]}"#).unwrap();
        let first = UdpSocket::bind("0.0.0.0:0").await.unwrap();
        let busy = UdpSocket::bind("0.0.0.0:0").await.unwrap();
        let port = first.local_addr().unwrap().port();
        let make = |id: &str, port| Route {
            server_id: id.into(),
            registration_uid: id.into(),
            route_revision: format!("sha256:{}", "a".repeat(64)),
            listener_port: port,
            game_service_port: port,
            direct_ipv4: None,
        };
        let routes = vec![
            make("first", port),
            make("busy", busy.local_addr().unwrap().port()),
        ];
        drop(first);
        let mut active = Active::default();
        let limits = FlowLimits::default();
        assert!(
            active
                .apply(&registry, routes.clone(), &limits)
                .await
                .is_err()
        );
        assert!(active.listeners.is_empty());
        drop(busy);
        active
            .apply(&registry, routes.clone(), &limits)
            .await
            .unwrap();
        assert_eq!(active.listeners.len(), 2);
        assert!(
            UdpSocket::bind((Ipv4Addr::UNSPECIFIED, port))
                .await
                .is_err()
        );
        active.apply(&registry, routes, &limits).await.unwrap();
        active.apply(&registry, vec![], &limits).await.unwrap();
        assert!(active.listeners.is_empty());
    }
}
