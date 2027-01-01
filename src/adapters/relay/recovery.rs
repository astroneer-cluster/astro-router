use super::{FlowLimits, Registry, Server, Target, acl, dynamic, forward_controlled};
use crate::domain::{acl::enforcement::Lease, lifecycle::recovery::Route};
use reqwest::{Client, StatusCode};
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    time::{Duration, Instant},
};
use tokio::{net::UdpSocket, sync::oneshot, task::JoinSet, time::sleep};

const URL: &str = "https://astro-router-control.astro-router.svc:8445/internal/relay/recovery";

async fn fetch(client: &Client, server: &Server, url: &str) -> Option<(Route, Instant)> {
    let started = Instant::now();
    let mut response = client.get(url).send().await.ok()?;
    if response.status() != StatusCode::OK {
        return None;
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if chunk.len() > 4096 - bytes.len() {
            return None;
        }
        bytes.extend_from_slice(&chunk);
    }
    let route: Route = serde_json::from_slice(&bytes).ok()?;
    if !route.matches(server) {
        return None;
    }
    let deadline = started + Duration::from_millis(route.ttl_ms);
    (deadline > Instant::now()).then_some((route, deadline))
}

struct Active {
    sender: acl::Sender,
    worker: JoinSet<std::io::Result<()>>,
}

impl Active {
    async fn replace(&self, lease: Option<Lease>) -> Result<(), String> {
        let (applied, receipt) = oneshot::channel();
        self.sender
            .send(acl::Update { lease, applied })
            .await
            .map_err(|_| "recovery listener stopped")?;
        receipt
            .await
            .map_err(|_| "recovery listener update interrupted".into())
    }

    async fn close(mut self) -> Result<(), String> {
        // Drain replies and pending sends before allowing a new target,
        // including a new Pod that reused the same private address.
        self.replace(None).await?;
        self.worker.shutdown().await;
        Ok(())
    }
}

async fn listen(
    client: Client,
    server: Server,
    address: SocketAddrV4,
    limits: FlowLimits,
) -> Result<(), String> {
    let mut previous: Option<Route> = None;
    let mut active: Option<Active> = None;
    let url = format!("{URL}/{}", server.server_id);
    loop {
        let next = fetch(&client, &server, &url)
            .await
            .filter(|(route, _)| previous.as_ref().is_none_or(|old| route.follows(old)));
        let renewal = next
            .as_ref()
            .zip(previous.as_ref())
            .is_some_and(|((route, _), old)| old.generation == route.generation);
        if !renewal && let Some(old) = active.take() {
            old.close().await?;
        }
        if let Some((route, deadline)) = next {
            if active.is_none() {
                let socket = UdpSocket::bind(address)
                    .await
                    .map_err(|e| format!("cannot bind recovery listener {address} ({e})"))?;
                let (sender, controller) = acl::channel(&server.server_id);
                let target = Target {
                    host: route.ip.to_string(),
                    port: route.game_service_port,
                    stats: None,
                };
                let mut worker = JoinSet::new();
                worker.spawn(forward_controlled(
                    socket,
                    target,
                    limits.clone(),
                    Some(controller),
                ));
                active = Some(Active { sender, worker });
            }
            if let Some(listener) = &active {
                listener
                    .replace(Some(Lease::mounted(route.generation, deadline)))
                    .await?;
            }
            previous = Some(route);
        }
        sleep(Duration::from_millis(500)).await;
    }
}

pub(super) async fn run(registry: &Registry, bind_endpoint: bool) -> Result<(), String> {
    let client = dynamic::client()?;
    let limits = FlowLimits::default();
    let mut tasks = JoinSet::new();
    for server in registry.servers() {
        let address = if bind_endpoint {
            server.endpoint
        } else {
            SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, server.listener_port)
        };
        tasks.spawn(listen(
            client.clone(),
            server.clone(),
            address,
            limits.clone(),
        ));
    }
    match tasks.join_next().await {
        Some(Ok(result)) => result,
        _ => Err("protected relay worker exited".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn an_unavailable_refresh_withdraws_until_a_fresh_controller_responds() {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };

        let registry = Registry::parse(
            r#"{"servers":[{"server_id":"factory","policy":"always_on",
            "endpoint":"192.0.2.1:18777","listener_port":18777,"game_service_port":18777,
            "recovery":{"authority":"storage","max_age_seconds":15}}]}"#,
        )
        .unwrap();
        let server = registry.get("factory").unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/internal/relay/recovery/factory",
            listener.local_addr().unwrap()
        );
        let responder = tokio::spawn(async move {
            let fresh =
                json!({"server_id":"factory","authority":"storage","endpoint":"192.0.2.1:18777",
                "listener_port":18777,"game_service_port":18777,"pod_uid":"pod-b",
                "ip":"10.42.0.22","generation":2,"ttl_ms":1500})
                .to_string();
            for (status, body) in [("503 Service Unavailable", ""), ("200 OK", fresh.as_str())] {
                let (mut socket, _) = listener.accept().await.unwrap();
                assert!(socket.read(&mut [0; 4096]).await.unwrap() > 0);
                let reply = format!(
                    "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        assert!(fetch(&client, server, &url).await.is_none());
        let (grant, _) = fetch(&client, server, &url).await.unwrap();
        assert_eq!(grant.pod_uid, "pod-b");
        responder.await.unwrap();
    }

    #[test]
    fn protected_routes_bind_the_registration_generation_and_pod_ip() {
        let registry = Registry::parse(
            r#"{"servers":[{"server_id":"factory","policy":"always_on",
            "endpoint":"192.0.2.1:8777","listener_port":18777,
            "recovery":{"authority":"storage","max_age_seconds":15}}]}"#,
        )
        .unwrap();
        assert!(registry.check_recovery(true).is_err());
        assert!(registry.check_recovery(false).is_ok());
        let server = registry.get("factory").unwrap();
        let route = json!({"server_id":"factory","authority":"storage","endpoint":"192.0.2.1:8777",
            "listener_port":18777,"game_service_port":8777,
            "pod_uid":"pod-a","ip":"10.42.0.21","generation":2,"ttl_ms":1500});
        let prior: Route = serde_json::from_value(route.clone()).unwrap();
        assert!(prior.matches(server) && prior.follows(&prior));
        for (field, value) in [
            ("authority", json!("other")),
            ("server_id", json!("second")),
            ("ip", json!("10.42.0.22")),
            ("ip", json!("192.0.2.1")),
            ("pod_uid", json!("other")),
            ("listener_port", json!(18778)),
            ("game_service_port", json!(8778)),
            ("ttl_ms", json!(2001)),
            ("generation", json!(1)),
            ("generation", json!(3)),
        ] {
            let mut invalid = route.clone();
            invalid[field] = value;
            let candidate: Route = serde_json::from_value(invalid).unwrap();
            assert!(
                !(candidate.matches(server) && candidate.follows(&prior)),
                "{field}"
            );
        }
        let mut next = prior;
        next.generation += 1;
        next.pod_uid = "pod-b".into();
        assert!(next.follows(&serde_json::from_value(route).unwrap()));
    }
}
