use std::{
    collections::HashMap,
    env, io,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::Arc,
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
};

mod dynamic;
const MAX_DATAGRAM: usize = 65_507;
const QUEUE_SIZE: usize = 4;

#[derive(Clone)]
struct Target {
    host: String,
    port: u16,
}

impl Target {
    fn registered(server: &Server) -> Self {
        Self {
            host: format!("{}-game.astro-servers.svc", server.server_id),
            port: server.game_service_port,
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
            global: Arc::new(Semaphore::new(1024)),
            per_listener: 128,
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
    for server in registry.servers() {
        let address = if bind_endpoint {
            server.endpoint
        } else {
            SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, server.listener_port)
        };
        let listener = UdpSocket::bind(address)
            .await
            .map_err(|error| format!("cannot bind relay listener {address} ({error})"))?;
        sockets.push((listener, Target::registered(server)));
    }
    let limits = FlowLimits::default();
    let mut listeners = JoinSet::new();
    for (listener, target) in sockets {
        listeners.spawn(forward(listener, target, limits.clone()));
    }
    if dynamic {
        tokio::select! {
            result=dynamic::run(&registry,limits)=>return result,
            _=listeners.join_next(), if !listeners.is_empty()=>return Err("static listener exited".into()),
        }
    }
    match listeners.join_next().await {
        Some(Ok(Err(error))) => Err(format!("relay listener failed ({error})")),
        Some(Err(error)) => Err(format!("relay task failed ({error})")),
        _ => Err("relay listener exited".into()),
    }
}

async fn forward(listener: UdpSocket, target: Target, limits: FlowLimits) -> io::Result<()> {
    let listener = Arc::new(listener);
    let mut flows: HashMap<SocketAddr, mpsc::Sender<Vec<u8>>> = HashMap::new();
    let mut sessions = JoinSet::new();
    let mut buffer = vec![0; MAX_DATAGRAM];
    loop {
        tokio::select! {
            result = listener.recv_from(&mut buffer) => {
                let (len, peer) = result?;
                if let Some(sender) = flows.get(&peer) {
                    match sender.try_reserve() {
                        Ok(slot) => {
                            slot.send(buffer[..len].to_vec());
                            continue;
                        }
                        Err(mpsc::error::TrySendError::Full(_)) => continue,
                        Err(mpsc::error::TrySendError::Closed(_)) => {}
                    }
                }
                flows.retain(|_, sender| !sender.is_closed());
                if flows.len() >= limits.per_listener
                    || flows.keys().filter(|addr| addr.ip() == peer.ip()).count() >= limits.per_source
                {
                    continue;
                }
                let Ok(permit) = limits.global.clone().try_acquire_owned() else {
                    continue;
                };
                let (sender, input) = mpsc::channel(QUEUE_SIZE);
                flows.insert(peer, sender);
                let listener = listener.clone();
                let target = target.clone();
                let first = buffer[..len].to_vec();
                let idle = limits.idle;
                sessions.spawn(async move {
                    let _permit = permit;
                    let _ = session(listener, peer, target, input, first, idle).await;
                });
            }
            Some(_) = sessions.join_next() => {}
        }
    }
}

async fn session(
    listener: Arc<UdpSocket>,
    peer: SocketAddr,
    target: Target,
    mut input: mpsc::Receiver<Vec<u8>>,
    first: Vec<u8>,
    idle: Duration,
) -> io::Result<()> {
    let mut addresses = timeout(
        Duration::from_secs(1),
        lookup_host((target.host.as_str(), target.port)),
    )
    .await??;
    let backend = addresses
        .find(SocketAddr::is_ipv4)
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no IPv4 game backend"))?;
    let upstream = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await?;
    upstream.connect(backend).await?;
    let mut buffer = vec![0; MAX_DATAGRAM];
    let mut deadline = Instant::now() + idle;
    timeout_at(deadline, upstream.send(&first)).await??;
    loop {
        tokio::select! {
            _ = sleep_until(deadline) => return Ok(()),
            next = input.recv() => {
                let Some(payload) = next else { return Ok(()) };
                deadline = Instant::now() + idle;
                timeout_at(deadline, upstream.send(&payload)).await??;
            }
            result = upstream.recv(&mut buffer) => {
                timeout_at(deadline, listener.send_to(&buffer[..result?], peer)).await??;
            }
        }
    }
}

#[cfg(test)]
mod tests;
