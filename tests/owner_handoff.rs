//! Isolated relay experiment. The controller and route inventory are fixtures.
//! No test endpoint is published. All game and client datagrams use real UDP.
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::{ClientConfig, RootCertStore, ServerConfig, server::WebPkiClientVerifier};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, UdpSocket},
};
use tokio_rustls::{TlsAcceptor, TlsConnector};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct FlowKey {
    world: usize,
    client: SocketAddr,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Grant {
    generation: u64,
    epoch: u64,
    frontend: usize,
    revision: u64,
    expires: Instant,
}

struct Owner {
    generation: u64,
    revision: u64,
    expires: Instant,
    routes: HashMap<FlowKey, Grant>,
}

impl Owner {
    fn new(now: Instant) -> Self {
        Self {
            generation: 1,
            revision: 1,
            expires: now + Duration::from_secs(10),
            routes: HashMap::new(),
        }
    }

    fn authorize(&mut self, key: FlowKey, grant: Grant, now: Instant) -> bool {
        if grant.generation != self.generation
            || grant.revision != self.revision
            || now >= self.expires
            || now >= grant.expires
            || grant.epoch == 0
        {
            return false;
        }
        if let Some(current) = self.routes.get(&key)
            && grant.epoch <= current.epoch
        {
            return *current == grant;
        }
        self.routes.insert(key, grant);
        true
    }

    fn can_reply(&self, key: FlowKey, now: Instant) -> Option<Grant> {
        self.routes.get(&key).copied().filter(|grant| {
            grant.generation == self.generation
                && grant.revision == self.revision
                && now < self.expires
                && now < grant.expires
        })
    }
}

#[test]
fn rejects_retired_frontends_expired_grants_and_wrong_routes() {
    let now = Instant::now();
    let mut owner = Owner::new(now);
    let key = FlowKey {
        world: 0,
        client: "127.0.0.1:43000".parse().unwrap(),
    };
    let old = Grant {
        generation: 1,
        epoch: 1,
        frontend: 0,
        revision: 1,
        expires: now + Duration::from_secs(5),
    };
    let current = Grant {
        frontend: 1,
        epoch: 2,
        ..old
    };
    assert!(owner.authorize(key, old, now));
    assert!(owner.authorize(key, current, now));
    assert!(!owner.authorize(key, old, now));
    assert!(!owner.authorize(
        key,
        Grant {
            frontend: 0,
            ..current
        },
        now
    ));
    assert!(!owner.authorize(
        key,
        Grant {
            generation: 0,
            epoch: 3,
            ..current
        },
        now
    ));
    assert!(!owner.authorize(
        key,
        Grant {
            revision: 0,
            epoch: 3,
            ..current
        },
        now
    ));
    assert!(!owner.authorize(
        key,
        Grant {
            epoch: 3,
            ..current
        },
        current.expires
    ));
    let longer = Grant {
        epoch: 3,
        expires: now + Duration::from_secs(20),
        ..current
    };
    assert!(!owner.authorize(key, longer, owner.expires));
    assert_eq!(owner.can_reply(key, now), Some(current));
    assert_eq!(owner.can_reply(key, current.expires), None);
    assert!(owner.authorize(key, longer, now));
    assert_eq!(owner.can_reply(key, owner.expires), None);
    owner.generation += 1;
    assert_eq!(owner.can_reply(key, now), None);
    owner.generation -= 1;
    owner.revision += 1;
    assert_eq!(owner.can_reply(key, now), None);
}

// The ephemeral client certificate is pinned to one frontend in the test
// inventory. Both directions use an authenticated TCP connection.
struct Link {
    frontend: tokio_rustls::client::TlsStream<TcpStream>,
    owner: tokio_rustls::server::TlsStream<TcpStream>,
    identity: usize,
}

async fn links() -> Vec<Link> {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let key = KeyPair::generate().unwrap();
    let mut roots = RootCertStore::empty();
    roots
        .add(params.self_signed(&key).unwrap().der().clone())
        .unwrap();
    let issuer = Issuer::new(params, key);
    let server_key = KeyPair::generate().unwrap();
    let server = CertificateParams::new(vec!["localhost".into()])
        .unwrap()
        .signed_by(&server_key, &issuer)
        .unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier =
        WebPkiClientVerifier::builder_with_provider(Arc::new(roots.clone()), provider.clone())
            .build()
            .unwrap();
    let server = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_single_cert(
            vec![server.der().clone()],
            server_key.serialize_der().try_into().unwrap(),
        )
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(server));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut links = Vec::new();
    let mut inventory = Vec::new();
    for identity in 0..4 {
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::default()
            .signed_by(&key, &issuer)
            .unwrap();
        inventory.push(cert.der().clone());
        let client = ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots.clone())
            .with_client_auth_cert(
                vec![cert.der().clone()],
                key.serialize_der().try_into().unwrap(),
            )
            .unwrap();
        let connector = TlsConnector::from(Arc::new(client));
        let tcp = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        tcp.set_nodelay(true).unwrap();
        peer.set_nodelay(true).unwrap();
        let (client, server) = tokio::join!(
            connector.connect("localhost".try_into().unwrap(), tcp),
            acceptor.accept(peer)
        );
        let owner = server.unwrap();
        let authenticated = &owner.get_ref().1.peer_certificates().unwrap()[0];
        let registered = inventory
            .iter()
            .position(|pin| pin == authenticated)
            .unwrap();
        assert_eq!(registered, identity);
        links.push(Link {
            frontend: client.unwrap(),
            owner,
            identity: registered,
        });
    }
    links
}

async fn udp() -> UdpSocket {
    UdpSocket::bind("127.0.0.1:0").await.unwrap()
}

#[tokio::test]
async fn forward_and_reverse_handoffs_preserve_both_udp_paths() {
    tokio::time::timeout(Duration::from_secs(8), exercise())
        .await
        .unwrap();
}

async fn exercise() {
    let mut links = links().await;
    let games = [udp().await, udp().await];
    let listeners = [udp().await, udp().await];
    let mut clients = Vec::new();
    for _ in 0..6 {
        clients.push(udp().await);
    }
    let mut sockets = HashMap::new();
    let mut peers = HashMap::new();
    let mut last = HashMap::new();
    let mut pending = Vec::new();
    let mut longest = Duration::ZERO;
    let mut delivered = 0;
    let mut rejected = 0;
    let start = Instant::now();
    let mut owner = Owner::new(start);
    for seq in 0..40 {
        for (client, socket) in clients.iter().enumerate() {
            for world in 0..2 {
                let epoch = if client >= 3 || seq < 19 {
                    1
                } else if seq < 30 {
                    2
                } else {
                    3
                };
                // Frontend 1 is the control. Frontends 0, 2 and 3 are
                // successive identities for the same ingress placement.
                let frontend = if client >= 3 {
                    1
                } else {
                    [0, 2, 3][epoch as usize - 1]
                };
                let link = &mut links[frontend];
                let payload = [world as u8, client as u8, seq];
                let listener = &listeners[world];
                socket
                    .send_to(&payload, listener.local_addr().unwrap())
                    .await
                    .unwrap();
                let mut packet = [0; 3];
                let (len, source) = listener.recv_from(&mut packet).await.unwrap();
                assert_eq!(len, 3);
                assert_eq!(source, socket.local_addr().unwrap());
                let key = FlowKey {
                    world,
                    client: source,
                };
                let grant = Grant {
                    generation: 1,
                    revision: 1,
                    epoch,
                    frontend: link.identity,
                    expires: owner.expires,
                };
                let previous = owner.can_reply(key, Instant::now());
                link.frontend.write_all(&packet).await.unwrap();
                link.owner.read_exact(&mut packet).await.unwrap();
                assert!(owner.authorize(key, grant, Instant::now()));
                if let Some(retired) = previous.filter(|old| old.epoch != epoch) {
                    let stale = &mut links[retired.frontend];
                    stale.frontend.write_all(&payload).await.unwrap();
                    let mut late = [0; 3];
                    stale.owner.read_exact(&mut late).await.unwrap();
                    assert_eq!(late, payload);
                    assert_eq!(stale.identity, retired.frontend);
                    assert!(!owner.authorize(key, retired, Instant::now()));
                    rejected += 1;
                    assert_eq!(owner.can_reply(key, Instant::now()), Some(grant));
                }
                if let std::collections::hash_map::Entry::Vacant(entry) = sockets.entry(key) {
                    let upstream = udp().await;
                    upstream
                        .connect(games[world].local_addr().unwrap())
                        .await
                        .unwrap();
                    entry.insert(upstream);
                }
                sockets[&key].send(&packet).await.unwrap();
                let (len, peer) = games[world].recv_from(&mut packet).await.unwrap();
                assert_eq!(len, 3);
                assert_eq!(packet, payload);
                assert_eq!(*peers.entry(key).or_insert(peer), peer);
                // Send the reply before the handoff. It stays queued on the
                // owner's UDP socket until the new return path is active.
                games[world].send_to(&payload, peer).await.unwrap();
                pending.push((key, payload));
            }
        }
        // Delay the final replies from the retiring frontend until the new
        // path is active, in both directions of the rollout.
        if matches!(seq, 18 | 29) {
            continue;
        }
        for (key, expected) in pending.drain(..) {
            let mut packet = [0; 3];
            assert_eq!(sockets[&key].recv(&mut packet).await.unwrap(), 3);
            let grant = owner.can_reply(key, Instant::now()).unwrap();
            let link = &mut links[grant.frontend];
            link.owner.write_all(&packet).await.unwrap();
            link.frontend.read_exact(&mut packet).await.unwrap();
            assert_eq!(packet, expected);
            let listener = &listeners[key.world];
            listener.send_to(&packet, key.client).await.unwrap();
            let (len, source) = clients[expected[1] as usize]
                .recv_from(&mut packet)
                .await
                .unwrap();
            assert_eq!(len, 3);
            assert_eq!(source, listener.local_addr().unwrap());
            assert_eq!(packet, expected);
            let now = Instant::now();
            if let Some(previous) = last.insert(key, now) {
                longest = longest.max(now - previous);
            }
            delivered += 1;
        }
    }
    assert_eq!(delivered, 480);
    assert_eq!(rejected, 12);
    assert_eq!(sockets.len(), 12);
    tokio::time::sleep(Duration::from_millis(50)).await;
    for socket in games
        .iter()
        .chain(&clients)
        .chain(&listeners)
        .chain(sockets.values())
    {
        assert_eq!(
            socket.try_recv(&mut [0; 4]).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
    eprintln!(
        "delivered={delivered} peers={} max_gap={longest:?} duplicates=0",
        peers.len()
    );
}
