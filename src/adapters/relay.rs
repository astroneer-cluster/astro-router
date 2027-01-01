use std::{
    collections::HashMap,
    env, io,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::{Arc, Mutex, atomic::Ordering::Relaxed},
    time::Duration,
};

use socket2::SockRef;
use tokio::{
    net::{UdpSocket, lookup_host},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch},
    task::{AbortHandle, JoinSet},
    time::{Instant, sleep, sleep_until, timeout, timeout_at},
};

use super::credential;
use crate::domain::{
    delivery::MAX_LISTENERS,
    registry::{Registry, Server},
    traffic::{Closed, MAX_FLOWS, PER_LISTENER},
};

mod acl;
mod dynamic;
mod recovery;
mod stats;
const MAX_DATAGRAM: usize = 65_507;
const RETRY_BYTES: usize = 128 * 1024;
const RETRY_DATAGRAMS: usize = 128;

#[derive(Clone)]
struct Target {
    host: String,
    port: u16,
    stats: Option<Arc<stats::Counters>>,
}

impl Target {
    fn registered(server: &Server) -> Option<Self> {
        // Without authenticated grant delivery, reserve the endpoint in the
        // registry but withhold its forwarding socket.
        server.recovery.is_none().then(|| Self {
            host: format!("{}-game.astro-servers.svc", server.server_id),
            port: server.game_service_port,
            stats: None,
        })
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
    let acl = super::control::enabled("ROUTER_STATIC_IP_ACL_ENABLED")?;
    registry.check_acl(acl)?;
    let dynamic = super::control::enabled("ROUTER_DYNAMIC_ROUTES_ENABLED")?;
    if super::control::enabled("ROUTER_RECOVERY_ENABLED")? {
        registry.check_recovery(dynamic)?;
        return recovery::run(&registry, bind_endpoint).await;
    }
    if acl && (dynamic || bind_endpoint) {
        return Err("static IP ACL requires static listener mode".into());
    }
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
    let mut managed = HashMap::new();
    for server in registry.servers() {
        let Some(mut target) = Target::registered(server) else {
            continue;
        };
        let address = if bind_endpoint {
            server.endpoint
        } else {
            SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, server.listener_port)
        };
        let listener = UdpSocket::bind(address)
            .await
            .map_err(|error| format!("cannot bind relay listener {address} ({error})"))?;
        target.stats = stats
            .as_ref()
            .map(|b| b.listen(&server.server_id, server.listener_port, None));
        let controller = server.ip_acl_binding_id.as_ref().map(|_| {
            let (sender, controller) = acl::channel(&server.server_id);
            managed.insert(server.server_id.clone(), sender);
            controller
        });
        sockets.push((listener, target, controller));
    }
    let limits = FlowLimits::default();
    if sockets.is_empty() && !dynamic {
        return Err("no static listener has a supported delivery path".into());
    }
    let mut listeners = JoinSet::new();
    for (listener, target, controller) in sockets {
        listeners.spawn(forward_controlled(
            listener,
            target,
            limits.clone(),
            controller,
        ));
    }
    if !managed.is_empty() {
        let client = dynamic::client()?;
        tokio::select! {
            result = acl::run(client, &registry, managed) => return result,
            _ = listeners.join_next() => return Err("static listener exited".into()),
        }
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

async fn resolve(target: &Target) -> Option<SocketAddr> {
    timeout(
        Duration::from_secs(1),
        lookup_host((target.host.as_str(), target.port)),
    )
    .await
    .ok()?
    .ok()?
    .find(SocketAddr::is_ipv4)
}

#[derive(Clone, Copy)]
struct Backend {
    address: Option<SocketAddr>,
    failures: u8,
}

impl Backend {
    fn new(address: Option<SocketAddr>) -> Self {
        Self {
            address,
            failures: 0,
        }
    }

    fn refresh(&mut self, next: Option<SocketAddr>) {
        if next.is_some() {
            *self = Self::new(next);
        } else {
            self.failures = self.failures.saturating_add(1);
            // Give established sessions two quick retries during a DNS outage.
            if self.failures >= 3 {
                self.address = None;
            }
        }
    }

    fn verified(&self) -> Option<SocketAddr> {
        self.address.filter(|_| self.failures == 0)
    }
}

async fn forward(listener: UdpSocket, target: Target, limits: FlowLimits) -> io::Result<()> {
    forward_controlled(listener, target, limits, None).await
}

async fn forward_controlled(
    listener: UdpSocket,
    target: Target,
    limits: FlowLimits,
    controller: Option<acl::Controller>,
) -> io::Result<()> {
    // One DNS lookup per listener, regardless of how many clients are joining.
    let (addresses, backend) = watch::channel(Backend::new(resolve(&target).await));
    let update_addresses = async {
        loop {
            let resolved = addresses.borrow().verified().is_some();
            sleep(Duration::from_secs(if resolved { 30 } else { 1 })).await;
            let next = resolve(&target).await;
            addresses.send_modify(|state| state.refresh(next));
        }
    };
    tokio::select! {
        result = serve(listener, target.stats.clone(), limits, backend, controller) => result,
        _ = update_addresses => unreachable!(),
    }
}

struct Pending {
    payload: Box<[u8]>,
    // Held until send completes, even after the worker has removed it from the channel.
    _budget: OwnedSemaphorePermit,
}

struct Flow {
    access: acl::Access,
    upstream: UdpSocket,
    packets: Option<Arc<stats::Packets>>,
    last_client: Mutex<Instant>,
    retry: mpsc::Sender<Pending>,
    budget: Arc<Semaphore>,
}

impl Flow {
    fn connect(
        backend: SocketAddr,
        packets: Option<Arc<stats::Packets>>,
    ) -> io::Result<(Self, mpsc::Receiver<Pending>)> {
        let socket = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))?;
        socket.set_nonblocking(true)?;
        socket.connect(backend)?;
        let (retry, receiver) = mpsc::channel(RETRY_DATAGRAMS);
        Ok((
            Self {
                upstream: UdpSocket::from_std(socket)?,
                access: acl::Access::default(),
                packets,
                last_client: Mutex::new(Instant::now()),
                retry,
                budget: Arc::new(Semaphore::new(RETRY_BYTES)),
            },
            receiver,
        ))
    }

    fn send(&self, payload: &[u8]) -> io::Result<()> {
        *self.last_client.lock().unwrap() = Instant::now();
        // Use the nonblocking socket directly, including before Tokio's first
        // writable notification. Never overtake a datagram awaiting a retry.
        if self.budget.available_permits() == RETRY_BYTES {
            match SockRef::from(&self.upstream).send(payload) {
                Ok(_) => {
                    self.sent();
                    return Ok(());
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e),
            }
        }
        self.defer(payload)
    }

    fn defer(&self, payload: &[u8]) -> io::Result<()> {
        // Charge at least one slot even for a zero-length packet.
        let cost = payload.len().max(RETRY_BYTES / RETRY_DATAGRAMS);
        if let Ok(permit) = self.budget.clone().try_acquire_many_owned(cost as u32) {
            let packet = Pending {
                payload: payload.into(),
                _budget: permit,
            };
            return self
                .retry
                .try_send(packet)
                .map_err(|_| io::ErrorKind::BrokenPipe.into());
        }
        if let Some(p) = &self.packets {
            p.queue_full.fetch_add(1, Relaxed);
        }
        Ok(())
    }

    fn sent(&self) {
        if let Some(p) = &self.packets {
            p.to_game.fetch_add(1, Relaxed);
        }
    }

    async fn serve(
        &self,
        listener: Arc<UdpSocket>,
        peer: SocketAddr,
        mut pending: mpsc::Receiver<Pending>,
        idle: Duration,
    ) -> Closed {
        let retries = async {
            while let Some(packet) = pending.recv().await {
                let send = self
                    .access
                    .send(&self.upstream, peer, &packet.payload, false);
                if !matches!(timeout(idle, send).await, Ok(Ok(_))) {
                    return Closed::SendGame;
                }
                self.sent();
            }
            Closed::Disconnected
        };
        self.relay(listener, peer, idle, retries).await
    }

    async fn relay(
        &self,
        listener: Arc<UdpSocket>,
        peer: SocketAddr,
        idle: Duration,
        retries: impl Future<Output = Closed>,
    ) -> Closed {
        tokio::select! {
            reason = retries => reason,
            reason = self.replies(listener, peer, idle) => reason,
        }
    }

    async fn replies(&self, listener: Arc<UdpSocket>, peer: SocketAddr, idle: Duration) -> Closed {
        let mut buffer = vec![0; MAX_DATAGRAM];
        let mut deadline = Instant::now() + idle;
        loop {
            tokio::select! {
                _ = sleep_until(deadline) => {
                    // Client sends bypass this worker. Read their timestamp only
                    // when the last known deadline is reached.
                    deadline = *self.last_client.lock().unwrap() + idle;
                    if deadline <= Instant::now() {
                        return Closed::Idle;
                    }
                }
                result = self.upstream.recv(&mut buffer) => {
                    let Ok(len) = result else { return Closed::ReceiveGame };
                    deadline = Instant::now() + idle;
                    if let Some(p) = &self.packets { p.from_game.fetch_add(1, Relaxed); }
                    let send = self.access.send(&listener, peer, &buffer[..len], true);
                    if !matches!(timeout_at(deadline, send).await, Ok(Ok(_))) {
                        return Closed::SendClient;
                    }
                    if let Some(p) = &self.packets { p.to_client.fetch_add(1, Relaxed); }
                }
            }
        }
    }
}

struct Session {
    flow: Arc<Flow>,
    worker: AbortHandle,
    stopped: Option<tokio::sync::oneshot::Receiver<()>>,
    _permit: OwnedSemaphorePermit,
}

fn admit(
    flows: &HashMap<SocketAddr, Session>,
    limits: &FlowLimits,
    peer: SocketAddr,
    stats: Option<&stats::Counters>,
) -> Option<OwnedSemaphorePermit> {
    if flows.len() >= limits.per_listener {
        if let Some(c) = stats {
            c.reject(|drops| &mut drops.listener);
        }
        return None;
    }
    if flows.keys().filter(|addr| addr.ip() == peer.ip()).count() >= limits.per_source {
        if let Some(c) = stats {
            c.reject(|drops| &mut drops.source);
        }
        return None;
    }
    let permit = limits.global.clone().try_acquire_owned().ok();
    if permit.is_none()
        && let Some(c) = stats
    {
        c.reject(|drops| &mut drops.global);
    }
    permit
}

async fn serve(
    listener: UdpSocket,
    stats: Option<Arc<stats::Counters>>,
    limits: FlowLimits,
    mut backend: watch::Receiver<Backend>,
    mut controller: Option<acl::Controller>,
) -> io::Result<()> {
    let listener = Arc::new(listener);
    let mut flows: HashMap<SocketAddr, Session> = HashMap::new();
    let mut sessions = JoinSet::new();
    let mut buffer = vec![0; MAX_DATAGRAM];
    let mut target = *backend.borrow_and_update();
    let close = |packets: &Option<Arc<stats::Packets>>, reason| {
        if let (Some(c), Some(p)) = (&stats, packets) {
            c.close(p, reason);
        }
    };
    loop {
        tokio::select! {
            biased;
            event = acl::event(&mut controller) => {
                let update = event?;
                if let Some(c) = &mut controller {
                    c.apply(update, &mut flows, stats.as_deref()).await;
                }
            }
            changed = backend.changed() => {
                if changed.is_err() { return Ok(()); }
                let previous = target.address;
                target = *backend.borrow_and_update();
                if target.address == previous { continue; }
                sessions.shutdown().await;
                for (_, session) in flows.drain() {
                    close(&session.flow.packets, Closed::Resolve);
                }
            }
            Some(result) = sessions.join_next_with_id() => {
                match result {
                    Ok((id, (peer, reason))) => {
                        if flows.get(&peer).is_some_and(|s| s.worker.id() == id) {
                            let session = flows.remove(&peer).unwrap();
                            close(&session.flow.packets, reason);
                        }
                    }
                    Err(error) if error.is_cancelled() => {}
                    Err(error) => return Err(error.into()),
                }
            }
            result = listener.recv_from(&mut buffer) => {
                let (len, peer) = result?;
                if controller.as_mut().is_some_and(|c| !c.admit(peer)) {
                    continue;
                }
                if let Some(session) = flows.get(&peer) {
                    if let Some(p) = &session.flow.packets {
                        p.from_client.fetch_add(1, Relaxed);
                    }
                } else {
                    let Some(permit) = admit(&flows, &limits, peer, stats.as_deref()) else {
                        continue;
                    };
                    let packets = stats.as_ref().map(|c| c.open());
                    let Some(backend) = target.verified() else {
                        close(&packets, Closed::Resolve);
                        continue;
                    };
                    let Ok((mut flow, retries)) = Flow::connect(backend, packets.clone()) else {
                        close(&packets, Closed::Connect);
                        continue;
                    };
                    let (done, stopped) = if let Some(c) = &controller {
                        flow.access = c.access();
                        let (tx, rx) = tokio::sync::oneshot::channel();
                        (Some(tx), Some(rx))
                    } else {
                        (None, None)
                    };
                    let flow = Arc::new(flow);
                    let worker = {
                        let listener = listener.clone();
                        let flow = flow.clone();
                        let idle = limits.idle;
                        sessions.spawn(async move {
                            // Dropping this sender also signals cancellation during an await.
                            let _completion = done;
                            (peer, flow.serve(listener, peer, retries, idle).await)
                        })
                    };
                    flows.insert(peer, Session { flow, worker, stopped, _permit: permit });
                }
                let flow = &flows[&peer].flow;
                if flow.access.guarded(peer, || flow.send(&buffer[..len])).is_err() {
                    let session = flows.remove(&peer).unwrap();
                    session.worker.abort();
                    if let Some(done) = session.stopped {
                        let _ = done.await;
                    }
                    close(&session.flow.packets, Closed::SendGame);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
