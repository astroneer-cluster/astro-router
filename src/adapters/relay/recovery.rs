use super::{FlowLimits, Registry, Server, Target, acl, dynamic, forward_controlled};
use crate::domain::{
    acl::enforcement::Lease,
    lifecycle::recovery::{ROUTE_TTL_MS, Route},
};
use reqwest::{Client, StatusCode};
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    time::{Duration, Instant},
};
use tokio::{
    net::UdpSocket,
    sync::oneshot,
    task::JoinSet,
    time::{sleep_until, timeout_at},
};

const URL: &str = "https://astro-router-control.astro-router.svc:8445/internal/relay/recovery";

async fn fetch(client: &Client, server: &Server, url: &str) -> Option<(Route, Instant)> {
    let started = Instant::now();
    let latest = started + Duration::from_millis(ROUTE_TTL_MS);
    let route = timeout_at(latest.into(), read_route(client, server, url))
        .await
        .ok()??;
    let deadline = started + Duration::from_millis(route.ttl_ms);
    (deadline > Instant::now()).then_some((route, deadline))
}

async fn read_route(client: &Client, server: &Server, url: &str) -> Option<Route> {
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
    route.matches(server).then_some(route)
}

struct Schedule {
    epoch: Instant,
    slot: u32,
    count: u32,
}

impl Schedule {
    fn interval(ttl_ms: u64) -> Duration {
        Duration::from_millis(ttl_ms) * 3 / 10
    }

    fn first(&self, interval: Duration) -> Instant {
        self.epoch + interval * self.slot / self.count
    }

    fn refresh_at(&self, route: &Route, deadline: Instant) -> Instant {
        // A full lease gives 600 ms between requests and 1400 ms to renew.
        // Use the same phase after a slow reply without replaying missed ticks.
        let ttl = Duration::from_millis(route.ttl_ms);
        let started = deadline - ttl;
        let interval = Self::interval(route.ttl_ms);
        let first = self.first(interval);
        let offset = started.duration_since(first).as_nanos() % interval.as_nanos();
        started + interval - Duration::from_nanos(offset as u64)
    }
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
    schedule: Schedule,
) -> Result<(), String> {
    let mut previous: Option<(Route, Instant)> = None;
    let mut active: Option<Active> = None;
    let url = format!("{URL}/{}", server.server_id);
    sleep_until(schedule.first(Schedule::interval(ROUTE_TTL_MS)).into()).await;
    loop {
        let started = Instant::now();
        let next = fetch(&client, &server, &url)
            .await
            .filter(|(route, _)| previous.as_ref().is_none_or(|(old, _)| route.follows(old)));
        let previous_deadline = next
            .as_ref()
            .zip(previous.as_ref())
            .filter(|((route, _), (old, _))| active.is_some() && old.generation == route.generation)
            .map(|(_, (_, deadline))| *deadline);
        if previous_deadline.is_none()
            && let Some(old) = active.take()
        {
            old.close().await?;
            eprintln!(
                "astro-router: recovery route withdrawn server={} refresh_ms={}",
                server.server_id,
                started.elapsed().as_millis()
            );
        }
        let mut wake = started + Duration::from_millis(500);
        if let Some((route, deadline)) = next {
            wake = schedule.refresh_at(&route, deadline);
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
                if let Some(old) = previous_deadline {
                    let ack = Instant::now();
                    if let Some(late) = ack.checked_duration_since(old) {
                        eprintln!(
                            "astro-router: recovery renewal acknowledged late server={} refresh_ms={} late_ms={}",
                            server.server_id,
                            ack.duration_since(started).as_millis(),
                            late.as_millis()
                        );
                    }
                } else {
                    eprintln!(
                        "astro-router: recovery route installed server={} refresh_ms={}",
                        server.server_id,
                        started.elapsed().as_millis()
                    );
                }
            }
            previous = Some((route, deadline));
        }
        sleep_until(wake.into()).await;
    }
}

pub(super) async fn run(registry: &Registry, bind_endpoint: bool) -> Result<(), String> {
    let client = dynamic::client()?;
    let limits = FlowLimits::default();
    let mut tasks = JoinSet::new();
    let mut worlds: Vec<_> = registry.servers().collect();
    worlds.sort_unstable_by(|a, b| a.server_id.cmp(&b.server_id));
    let count = worlds.len() as u32;
    let epoch = Instant::now();
    for (slot, server) in worlds.into_iter().enumerate() {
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
            Schedule {
                epoch,
                slot: slot as u32,
                count,
            },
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

    #[test]
    fn a_full_grant_leaves_1400ms_for_renewal() {
        let started = Instant::now();
        let mut route: Route = serde_json::from_value(json!({
            "server_id":"factory","authority":"storage","endpoint":"192.0.2.1:8777",
            "listener_port":18777,"game_service_port":8777,"pod_uid":"pod-a",
            "ip":"10.42.0.21","generation":1,"ttl_ms":2000
        }))
        .unwrap();
        let first = Schedule {
            epoch: started,
            slot: 0,
            count: 2,
        };
        let second = Schedule {
            epoch: started,
            slot: 1,
            count: 2,
        };
        let ms = Duration::from_millis;
        let deadline = started + Duration::from_millis(route.ttl_ms);
        assert_eq!(deadline - first.refresh_at(&route, deadline), ms(1400));
        assert_eq!(
            second.first(Schedule::interval(route.ttl_ms)),
            started + ms(300)
        );
        assert_eq!(
            second.refresh_at(&route, deadline + ms(300)),
            started + ms(900)
        );
        // Even after missing two slots the next refresh returns to its own phase.
        assert_eq!(
            first.refresh_at(&route, deadline + ms(1380)),
            started + ms(1800)
        );
        assert_eq!(
            second.refresh_at(&route, deadline + ms(1380)),
            started + ms(1500)
        );
        route.ttl_ms = 1000;
        assert_eq!(
            first.refresh_at(&route, started + ms(1600)),
            started + ms(900)
        );
        assert_eq!(
            second.refresh_at(&route, started + ms(1600)),
            started + ms(750)
        );
    }

    #[tokio::test]
    async fn renewal_keeps_the_flow_and_expiry_or_denial_drains_it() {
        use crate::adapters::relay::tests::{bind, target};
        use tokio::time::timeout;

        let listener = bind(Ipv4Addr::LOCALHOST, 0).await;
        let address = listener.local_addr().unwrap();
        let game = bind(Ipv4Addr::LOCALHOST, 0).await;
        let player = bind(Ipv4Addr::LOCALHOST, 0).await;
        let (sender, controller) = acl::channel("factory");
        let mut worker = JoinSet::new();
        worker.spawn(forward_controlled(
            listener,
            target(&game),
            FlowLimits::default(),
            Some(controller),
        ));
        let active = Active { sender, worker };
        let exchange = async || {
            player.send_to(b"probe", address).await.unwrap();
            timeout(Duration::from_secs(2), game.recv_from(&mut [0; 64]))
                .await
                .unwrap()
                .unwrap()
                .1
        };
        let no_traffic = async |flow| {
            player.send_to(b"held", address).await.unwrap();
            game.send_to(b"late-reply", flow).await.unwrap();
            for socket in [&game, &player] {
                assert!(
                    timeout(Duration::from_millis(75), socket.recv(&mut [0; 64]))
                        .await
                        .is_err()
                );
            }
        };
        let renew = async |ttl| {
            active
                .replace(Some(Lease::mounted(1, Instant::now() + ttl)))
                .await
                .unwrap()
        };
        renew(Duration::from_secs(2)).await;
        let previous = exchange().await;
        renew(Duration::from_millis(300)).await;
        assert_eq!(exchange().await, previous);
        tokio::time::sleep(Duration::from_millis(350)).await;
        no_traffic(previous).await;
        renew(Duration::from_secs(2)).await;
        let resumed = exchange().await;
        active.close().await.unwrap();
        no_traffic(resumed).await;
    }

    #[tokio::test]
    async fn a_stalled_controller_cannot_block_the_next_refresh_for_the_http_client_timeout() {
        let registry = Registry::parse(
            r#"{"servers":[{"server_id":"factory","policy":"always_on",
            "endpoint":"192.0.2.1:18777","listener_port":18777,"game_service_port":18777,
            "recovery":{"authority":"storage","max_age_seconds":15}}]}"#,
        )
        .unwrap();
        let server = registry.get("factory").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/recovery", listener.local_addr().unwrap());
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let reply =
            tokio::time::timeout(Duration::from_secs(3), fetch(&client, server, &url)).await;
        assert!(matches!(reply, Ok(None)));
    }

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
