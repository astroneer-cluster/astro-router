//! Exercise the real relay workers. The test acts as ingress, choosing a
//! replica per flow, and as the two games, delaying replies at the boundary.
use super::*;

const CLIENTS: usize = 6;
const WORLDS: usize = 2;
const ROUNDS: usize = 40;
const HOLD: usize = 18;
const SWITCH: usize = HOLD + 1;
const STALE: usize = SWITCH + 1;

struct Replica {
    listeners: Vec<SocketAddr>,
    tasks: JoinSet<io::Result<()>>,
    limits: FlowLimits,
}

impl Replica {
    async fn start(games: &[Arc<UdpSocket>]) -> Self {
        let mut tasks = JoinSet::new();
        let mut listeners = Vec::new();
        let limits = FlowLimits::default();
        for game in games {
            let listener = bind(Ipv4Addr::LOCALHOST, 0).await;
            listeners.push(listener.local_addr().unwrap());
            tasks.spawn(forward(listener, target(game), limits.clone()));
        }
        Self {
            listeners,
            tasks,
            limits,
        }
    }

    fn flows(&self) -> usize {
        MAX_FLOWS - self.limits.global.available_permits()
    }

    async fn retire(&mut self) {
        self.tasks.abort_all();
        while let Some(task) = self.tasks.join_next().await {
            assert!(task.unwrap_err().is_cancelled());
        }
        assert_eq!(self.flows(), 0);
    }

    // Cancellation of a listener also aborts its child sessions. Each
    // session retains the listener while serving replies. Wait until the
    // addresses are free, then keep stale traffic away from parallel tests.
    async fn capture_stale_traffic(&self) -> Vec<UdpSocket> {
        let mut sinks = Vec::new();
        for address in &self.listeners {
            let sink = timeout(Duration::from_secs(3), async {
                loop {
                    match UdpSocket::bind(address).await {
                        Ok(socket) => return socket,
                        Err(e) if e.kind() == io::ErrorKind::AddrInUse => {
                            tokio::task::yield_now().await
                        }
                        Err(e) => panic!("cannot reserve retired listener: {e}"),
                    }
                }
            })
            .await
            .expect("retired listener still has an active reader");
            sinks.push(sink);
        }
        sinks
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct Packet {
    world: usize,
    client: usize,
    seq: usize,
}

impl Packet {
    fn encode(self) -> [u8; 3] {
        [self.world as u8, self.client as u8, self.seq as u8]
    }

    fn decode(bytes: [u8; 3]) -> Self {
        let [world, client, seq] = bytes.map(usize::from);
        Self { world, client, seq }
    }

    fn moving(self) -> bool {
        self.client < CLIENTS / 2
    }
}

#[derive(Debug)]
struct Exchange {
    owner: usize,
    listener: SocketAddr,
    sent: Duration,
    game: Option<(Duration, SocketAddr)>,
    replied: Option<Duration>,
    received: Option<Duration>,
}

enum Receiver {
    Game(usize),
    Client(usize),
}

struct Arrival {
    packet: Packet,
    at: Duration,
    from: SocketAddr,
    receiver: Receiver,
}

struct Trial {
    start: Instant,
    arrivals: mpsc::Receiver<Arrival>,
    readers: JoinSet<()>,
    records: HashMap<Packet, Exchange>,
}

impl Trial {
    fn observe(games: &[Arc<UdpSocket>], clients: &[Arc<UdpSocket>]) -> Self {
        let start = Instant::now();
        let (send, arrivals) = mpsc::channel(128);
        let mut readers = JoinSet::new();
        for (is_game, sockets) in [(true, games), (false, clients)] {
            for (id, socket) in sockets.iter().enumerate() {
                let send = send.clone();
                let socket = socket.clone();
                readers.spawn(async move {
                    let mut bytes = [0; 4];
                    loop {
                        let (n, from) = match socket.recv_from(&mut bytes).await {
                            // Windows reports ICMP after replying to a retired game peer.
                            Err(e)
                                if cfg!(windows)
                                    && is_game
                                    && e.kind() == io::ErrorKind::ConnectionReset =>
                            {
                                continue;
                            }
                            result => result.unwrap(),
                        };
                        let receiver = if is_game {
                            Receiver::Game(id)
                        } else {
                            Receiver::Client(id)
                        };
                        send.send(Arrival {
                            packet: Packet::decode(bytes[..n].try_into().unwrap()),
                            at: start.elapsed(),
                            from,
                            receiver,
                        })
                        .await
                        .unwrap();
                    }
                });
            }
        }
        Self {
            start,
            arrivals,
            readers,
            records: HashMap::new(),
        }
    }

    async fn collect(&mut self, count: usize) {
        timeout(Duration::from_secs(3), async {
            for _ in 0..count {
                let Arrival {
                    packet,
                    at,
                    from,
                    receiver,
                } = self.arrivals.recv().await.unwrap();
                let record = self.records.get_mut(&packet).expect("unsent packet");
                match receiver {
                    Receiver::Game(world) => {
                        assert_eq!(world, packet.world, "wrong world for {packet:?}");
                        assert!(
                            record.game.replace((at, from)).is_none(),
                            "duplicate request {packet:?}"
                        );
                    }
                    Receiver::Client(client) => {
                        assert_eq!(client, packet.client, "wrong client for {packet:?}");
                        assert_eq!(from, record.listener, "wrong reply source for {packet:?}");
                        assert!(record.replied.is_some());
                        assert!(
                            record.received.replace(at).is_none(),
                            "duplicate reply {packet:?}"
                        );
                    }
                }
            }
        })
        .await
        .expect("missing packet at a delivery barrier");
    }

    async fn send(&mut self, packet: Packet, client: &UdpSocket, replica: &Replica, owner: usize) {
        let listener = replica.listeners[packet.world];
        let sent = self.start.elapsed();
        client.send_to(&packet.encode(), listener).await.unwrap();
        self.records.insert(
            packet,
            Exchange {
                owner,
                listener,
                sent,
                game: None,
                replied: None,
                received: None,
            },
        );
    }

    async fn reply(&mut self, games: &[Arc<UdpSocket>], seq: usize) {
        for (packet, record) in &mut self.records {
            if packet.seq == seq
                && let Some((_, peer)) = record.game
            {
                record.replied = Some(self.start.elapsed());
                games[packet.world]
                    .send_to(&packet.encode(), peer)
                    .await
                    .unwrap();
            }
        }
    }

    fn report(&self, replicas: &[Replica], drain: bool) {
        let trace = std::env::var_os("ROUTER_TEST_TRACE").is_some();
        for world in 0..WORLDS {
            let mut changed = 0;
            let mut request_loss = 0;
            let mut reply_loss = 0;
            let mut longest = Duration::ZERO;
            for client in 0..CLIENTS {
                let mut peers = std::collections::HashSet::new();
                let mut last = None;
                for seq in 0..ROUNDS {
                    let id = Packet { world, client, seq };
                    let entry = &self.records[&id];
                    if trace {
                        eprintln!("{id:?} {entry:?}");
                    }
                    assert_eq!(entry.listener, replicas[entry.owner].listeners[world]);
                    if let Some((seen, peer)) = entry.game {
                        assert!(seen >= entry.sent);
                        peers.insert(peer);
                        if let Some(at) = entry.received {
                            if let Some(prev) = last {
                                longest = longest.max(at - prev);
                            }
                            last = Some(at);
                        } else {
                            reply_loss += 1;
                        }
                    } else {
                        request_loss += 1;
                    }
                    assert_eq!(entry.game.is_none(), !drain && id.moving() && seq == STALE);
                    assert_eq!(
                        entry.received.is_none(),
                        !drain && id.moving() && matches!(seq, HOLD | STALE)
                    );
                }
                let moved = !drain && client < CLIENTS / 2;
                assert_eq!(
                    peers.len(),
                    if moved { 2 } else { 1 },
                    "world {world}, client {client}"
                );
                changed += usize::from(peers.len() > 1);
            }
            eprintln!(
                "retain_until_end={drain} world={world} peer_changes={changed}/{CLIENTS} lost_requests={request_loss} lost_replies={reply_loss} max_observed_reply_interval={longest:?} duplicates=0"
            );
        }
    }
}

async fn exercise(drain: bool) {
    let mut games = Vec::new();
    let mut clients = Vec::new();
    for _ in 0..WORLDS {
        games.push(Arc::new(bind(Ipv4Addr::LOCALHOST, 0).await));
    }
    for _ in 0..=CLIENTS {
        clients.push(Arc::new(bind(Ipv4Addr::LOCALHOST, 0).await));
    }
    let mut replicas = [Replica::start(&games).await, Replica::start(&games).await];
    let mut trial = Trial::observe(&games, &clients);
    let mut peak = 0;
    let mut retired = Vec::new();
    for seq in 0..ROUNDS {
        let mut expected = 0;
        for (client, socket) in clients.iter().take(CLIENTS).enumerate() {
            for world in 0..WORLDS {
                let packet = Packet { world, client, seq };
                let retain = drain || seq < SWITCH || seq == STALE;
                let owner = usize::from(!packet.moving() || !retain);
                trial.send(packet, socket, &replicas[owner], owner).await;
                if !replicas[owner].tasks.is_empty() {
                    expected += 1;
                }
            }
        }
        trial.collect(expected).await;
        peak = peak.max(replicas.iter().map(Replica::flows).sum::<usize>());
        if seq == HOLD {
            continue;
        }
        if seq == SWITCH {
            // Create the new sessions before retiring the originals, so
            // ephemeral port reuse cannot hide a game-facing peer change.
            if !drain {
                replicas[0].retire().await;
                retired = replicas[0].capture_stale_traffic().await;
            }
            trial.reply(&games, HOLD).await;
            trial
                .collect(if drain {
                    CLIENTS * WORLDS
                } else {
                    CLIENTS * WORLDS / 2
                })
                .await;
        }
        trial.reply(&games, seq).await;
        trial.collect(expected).await;
        if seq == STALE {
            for (world, sink) in retired.iter().enumerate() {
                let mut seen = std::collections::HashSet::new();
                for _ in 0..CLIENTS / 2 {
                    let mut bytes = [0; 3];
                    let (n, from) = timeout(Duration::from_secs(3), sink.recv_from(&mut bytes))
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(n, bytes.len());
                    let packet = Packet::decode(bytes);
                    assert_eq!((packet.world, packet.seq), (world, STALE));
                    assert!(packet.moving() && seen.insert(packet.client));
                    assert_eq!(from, clients[packet.client].local_addr().unwrap());
                }
            }
        }
        sleep(Duration::from_millis(2)).await;
    }
    if drain {
        replicas[0].retire().await;
    }
    for world in 0..WORLDS {
        let probe = Packet {
            world,
            client: CLIENTS,
            seq: ROUNDS,
        };
        trial.send(probe, &clients[CLIENTS], &replicas[1], 1).await;
    }
    trial.collect(WORLDS).await;
    trial.reply(&games, ROUNDS).await;
    trial.collect(WORLDS).await;
    // Catch late or duplicate deliveries, including the final replies.
    assert!(
        timeout(Duration::from_millis(50), trial.arrivals.recv())
            .await
            .is_err()
    );
    replicas[1].retire().await;
    trial.readers.abort_all();
    while let Some(reader) = trial.readers.join_next().await {
        assert!(reader.unwrap_err().is_cancelled());
    }
    assert_eq!(
        peak,
        if drain {
            CLIENTS * WORLDS
        } else {
            CLIENTS * WORLDS * 3 / 2
        }
    );
    eprintln!("fresh_probes={WORLDS} peak_established_flow_sockets={peak}");
    trial.report(&replicas, drain);
}

#[tokio::test]
async fn planned_replacement_with_inflight_replies_and_stale_ingress() {
    exercise(false).await;
    exercise(true).await;
}
