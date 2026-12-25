use std::{
    collections::HashMap,
    env, io,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::{Arc, atomic::Ordering::Relaxed},
    time::Duration,
};

use tokio::{
    net::{UdpSocket, lookup_host},
    sync::{Semaphore, mpsc},
    task::JoinSet,
    time::{Instant, sleep_until, timeout, timeout_at},
};

use super::credential;
use crate::domain::{
    delivery::MAX_LISTENERS,
    registry::{Registry, Server},
    traffic::{Closed, MAX_FLOWS, PER_LISTENER},
};

mod dynamic;
mod stats;
const MAX_DATAGRAM: usize = 65_507;
const QUEUE_SIZE: usize = 4;

#[derive(Clone)]
struct Target {
    host: String,
    port: u16,
    stats: Option<Arc<stats::Counters>>,
}

impl Target {
    fn registered(server: &Server) -> Self {
        Self {
            host: format!("{}-game.astro-servers.svc", server.server_id),
            port: server.game_service_port,
            stats: None,
        }
    }
}

#[derive(Clone)]
struct FlowLimits {
    global: Arc<Semaphore>,
    per_listener: usize,
    per_source: usize,
    idle: Duration,
}

impl Default for FlowLimits {
    fn default() -> Self {
        Self {
            global: Arc::new(Semaphore::new(MAX_FLOWS)),
            per_listener: PER_LISTENER,
            per_source: 32,
            idle: Duration::from_secs(60),
        }
    }
}

pub async fn run() -> Result<(), String> {
    let bind_endpoint = match env::var("ROUTER_RELAY_BIND_MODE").as_deref() {
        Ok("endpoint") => true,
        Ok("listener") | Err(env::VarError::NotPresent) => false,
        _ => return Err("ROUTER_RELAY_BIND_MODE must be listener or endpoint".into()),
    };
    let bytes = credential("ROUTER_REGISTRY_FILE")?;
    let registry =
        Registry::parse(std::str::from_utf8(&bytes).map_err(|_| "invalid registry encoding")?)?;
    let count = registry.servers().len();
    let dynamic = super::control::enabled("ROUTER_DYNAMIC_ROUTES_ENABLED")?;
    if dynamic && bind_endpoint {
        return Err("dynamic relay requires listener mode".into());
    }
    if count > MAX_LISTENERS || (!dynamic && count == 0) {
        return Err(format!(
            "relay requires between 1 and {MAX_LISTENERS} static routes"
        ));
    }
    let mut sockets = Vec::with_capacity(count);
    let stats =
        super::control::enabled("ROUTER_RELAY_STATS_ENABLED")?.then(stats::Listeners::default);
    let mut reporter = JoinSet::new();
    if let Some(listeners) = stats.clone() {
        reporter.spawn(listeners.report(dynamic::client()?));
    }
    for server in registry.servers() {
        let address = if bind_endpoint {
            server.endpoint
        } else {
            SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, server.listener_port)
        };
        let listener = UdpSocket::bind(address)
            .await
            .map_err(|error| format!("cannot bind relay listener {address} ({error})"))?;
        let mut target = Target::registered(server);
        target.stats = stats
            .as_ref()
            .map(|b| b.listen(&server.server_id, server.listener_port, None));
        sockets.push((listener, target));
    }
    let limits = FlowLimits::default();
    let mut listeners = JoinSet::new();
    for (listener, target) in sockets {
        listeners.spawn(forward(listener, target, limits.clone()));
    }
    if dynamic {
        tokio::select! {
            result=dynamic::run(&registry,limits,stats)=>return result,
            _=listeners.join_next(), if !listeners.is_empty()=>return Err("static listener exited".into()),
        }
    }
    match listeners.join_next().await {
        Some(Ok(Err(error))) => Err(format!("relay listener failed ({error})")),
        Some(Err(error)) => Err(format!("relay task failed ({error})")),
        _ => Err("relay listener exited".into()),
    }
}

struct ClientQueue {
    sender: mpsc::Sender<Vec<u8>>,
    packets: Option<Arc<stats::Packets>>,
}

impl ClientQueue {
    fn handle_packet(&self, payload: &[u8]) -> bool {
        let slot = match self.sender.try_reserve() {
            Ok(slot) => Some(slot),
            Err(mpsc::error::TrySendError::Full(_)) => None,
            Err(mpsc::error::TrySendError::Closed(_)) => return false,
        };
        if let Some(p) = &self.packets {
            p.from_client.fetch_add(1, Relaxed);
            if slot.is_none() {
                p.queue_full.fetch_add(1, Relaxed);
            }
        }
        if let Some(slot) = slot {
            slot.send(payload.to_vec());
        }
        true
    }
}

async fn forward(listener: UdpSocket, target: Target, limits: FlowLimits) -> io::Result<()> {
    let listener = Arc::new(listener);
    let mut flows: HashMap<SocketAddr, ClientQueue> = HashMap::new();
    let mut sessions = JoinSet::new();
    let mut buffer = vec![0; MAX_DATAGRAM];
    loop {
        tokio::select! {
            result = listener.recv_from(&mut buffer) => {
                let (len, peer) = result?;
                if flows.get(&peer).is_some_and(|client| client.handle_packet(&buffer[..len])) {
                    continue;
                }
                flows.retain(|_, client| !client.sender.is_closed());
                if flows.len() >= limits.per_listener {
                    if let Some(c) = &target.stats { c.reject(|drops| &mut drops.listener); }
                    continue;
                }
                if flows.keys().filter(|addr| addr.ip() == peer.ip()).count() >= limits.per_source {
                    if let Some(c) = &target.stats { c.reject(|drops| &mut drops.source); }
                    continue;
                }
                let Ok(permit) = limits.global.clone().try_acquire_owned() else {
                    if let Some(c) = &target.stats { c.reject(|drops| &mut drops.global); }
                    continue;
                };
                let (sender, input) = mpsc::channel(QUEUE_SIZE);
                let packets = target.stats.as_ref().map(|c| c.open());
                flows.insert(peer, ClientQueue { sender, packets: packets.clone() });
                let listener = listener.clone();
                let target = target.clone();
                let first = buffer[..len].to_vec();
                let idle = limits.idle;
                sessions.spawn(async move {
                    let _permit = permit;
                    let reason = session(listener, peer, &target, input, first, idle, packets.as_deref()).await;
                    if let (Some(c), Some(p)) = (&target.stats, packets) {
                        c.close(&p, reason);
                    }
                });
            }
            Some(_) = sessions.join_next() => {}
        }
    }
}

async fn session(
    listener: Arc<UdpSocket>,
    peer: SocketAddr,
    target: &Target,
    mut input: mpsc::Receiver<Vec<u8>>,
    first: Vec<u8>,
    idle: Duration,
    packets: Option<&stats::Packets>,
) -> Closed {
    let Ok(Ok(mut addresses)) = timeout(
        Duration::from_secs(1),
        lookup_host((target.host.as_str(), target.port)),
    )
    .await
    else {
        return Closed::Resolve;
    };
    let Some(backend) = addresses.find(SocketAddr::is_ipv4) else {
        return Closed::Resolve;
    };
    let Ok(upstream) = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await else {
        return Closed::Connect;
    };
    if upstream.connect(backend).await.is_err() {
        return Closed::Connect;
    }
    let mut buffer = vec![0; MAX_DATAGRAM];
    let mut deadline = Instant::now() + idle;
    if !matches!(timeout_at(deadline, upstream.send(&first)).await, Ok(Ok(_))) {
        return Closed::SendGame;
    }
    if let Some(p) = packets {
        p.to_game.fetch_add(1, Relaxed);
    }
    loop {
        tokio::select! {
            _ = sleep_until(deadline) => return Closed::Idle,
            next = input.recv() => {
                let Some(payload) = next else { return Closed::Disconnected };
                deadline = Instant::now() + idle;
                if !matches!(timeout_at(deadline, upstream.send(&payload)).await, Ok(Ok(_))) {
                    return Closed::SendGame;
                }
                if let Some(p) = packets { p.to_game.fetch_add(1, Relaxed); }
            }
            result = upstream.recv(&mut buffer) => {
                let Ok(len) = result else { return Closed::ReceiveGame };
                if let Some(p) = packets { p.from_game.fetch_add(1, Relaxed); }
                if !matches!(timeout_at(deadline, listener.send_to(&buffer[..len], peer)).await, Ok(Ok(_))) {
                    return Closed::SendClient;
                }
                if let Some(p) = packets { p.to_client.fetch_add(1, Relaxed); }
            }
        }
    }
}

#[cfg(test)]
mod tests;
