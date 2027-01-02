use super::*;

mod replacement;

#[test]
fn a_held_registration_reserves_its_listener_without_affecting_another_world() {
    let registry = Registry::parse(
        r#"{"servers":[
        {"server_id":"factory","policy":"always_on","endpoint":"192.0.2.1:8777",
         "listener_port":18777,"recovery":{"authority":"storage-a","max_age_seconds":15}},
        {"server_id":"second","policy":"always_on","endpoint":"192.0.2.2:8777",
         "listener_port":18778}
    ]}"#,
    )
    .unwrap();
    assert_eq!(registry.servers().len(), 2);
    assert!(Target::registered(registry.get("factory").unwrap()).is_none());
    let peer = Target::registered(registry.get("second").unwrap()).unwrap();
    assert_eq!(peer.host, "second-game.astro-servers.svc");
}

#[tokio::test]
async fn managed_cold_start_drops_before_allocation() {
    let listener = bind(Ipv4Addr::LOCALHOST, 0).await;
    let destination = listener.local_addr().unwrap();
    let backend = bind(Ipv4Addr::LOCALHOST, 0).await;
    let client = bind(Ipv4Addr::LOCALHOST, 0).await;
    let limits = FlowLimits::default();
    let permits = limits.global.clone();
    let (_sender, controller) = acl::channel("factory");
    let relay = tokio::spawn(forward_controlled(
        listener,
        target(&backend),
        limits,
        Some(controller),
    ));
    client.send_to(b"cold", destination).await.unwrap();
    assert!(
        timeout(Duration::from_millis(100), backend.recv(&mut [0; 32]))
            .await
            .is_err()
    );
    assert_eq!(permits.available_permits(), MAX_FLOWS);
    relay.abort();
}

#[tokio::test]
async fn bursts_reach_the_game_and_client_in_order_on_new_and_established_flows() {
    let listener = bind(Ipv4Addr::LOCALHOST, 0).await;
    let address = listener.local_addr().unwrap();
    let game = bind(Ipv4Addr::LOCALHOST, 0).await;
    let client = bind(Ipv4Addr::LOCALHOST, 0).await;
    let reports = stats::Listeners::default();
    let mut route = target(&game);
    route.stats = Some(reports.listen("factory", address.port(), None));
    let relay = tokio::spawn(forward(listener, route, FlowLimits::default()));
    let mut session = None;
    let mut buffer = [0; 64];
    for batch in 0..2 {
        for seq in 0..32 {
            client.send_to(&[batch, seq], address).await.unwrap();
        }
        for seq in 0..32 {
            let (len, from) = timeout(Duration::from_secs(1), game.recv_from(&mut buffer))
                .await
                .expect("missing game packet")
                .unwrap();
            assert_eq!(&buffer[..len], &[batch, seq]);
            assert_eq!(*session.get_or_insert(from), from);
        }
        for seq in 0..32 {
            game.send_to(&[batch, seq], session.unwrap()).await.unwrap();
        }
        for seq in 0..32 {
            let (len, from) = timeout(Duration::from_secs(1), client.recv_from(&mut buffer))
                .await
                .expect("missing client packet")
                .unwrap();
            assert_eq!(&buffer[..len], &[batch, seq]);
            assert_eq!(from, address);
        }
    }
    let flow = &reports.snapshot()[0].flows[0];
    assert_eq!(
        (flow.from_client, flow.to_game, flow.queue_full),
        (64, 64, 0)
    );
    assert_eq!((flow.from_game, flow.to_client), (64, 64));
    relay.abort();
}

#[tokio::test]
async fn game_replies_keep_an_otherwise_idle_client_flow_alive() {
    let listener = bind(Ipv4Addr::LOCALHOST, 0).await;
    let address = listener.local_addr().unwrap();
    let game = bind(Ipv4Addr::LOCALHOST, 0).await;
    let client = bind(Ipv4Addr::LOCALHOST, 0).await;
    let limits = FlowLimits {
        idle: Duration::from_millis(300),
        ..FlowLimits::default()
    };
    let permits = limits.global.clone();
    let relay = tokio::spawn(forward(listener, target(&game), limits));
    client.send_to(b"start", address).await.unwrap();
    let mut buffer = [0; 64];
    let (_, session) = timeout(Duration::from_secs(1), game.recv_from(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    for seq in 0..4 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        game.send_to(&[seq], session).await.unwrap();
        let (len, from) = timeout(Duration::from_secs(1), client.recv_from(&mut buffer))
            .await
            .expect("active game replies must keep the session alive")
            .unwrap();
        assert_eq!(from, address);
        assert_eq!(&buffer[..len], &[seq]);
    }
    assert_eq!(permits.available_permits(), MAX_FLOWS - 1);
    timeout(Duration::from_secs(2), async {
        while permits.available_permits() != MAX_FLOWS {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    relay.abort();
}

#[tokio::test]
async fn blocked_flow_retries_in_order_while_another_peer_sends_immediately() {
    let game = bind(Ipv4Addr::LOCALHOST, 0).await;
    let address = game.local_addr().unwrap();
    let (stalled, retries) = Flow::connect(address, None).unwrap();
    let (other, _retries) = Flow::connect(address, None).unwrap();
    // Model a send that returned WouldBlock and hold the worker back.
    stalled.defer(b"first").unwrap();
    stalled.send(b"second").unwrap();
    other.send(b"ready").unwrap();
    let mut bytes = [0; 64];
    let (len, from) = timeout(Duration::from_secs(1), game.recv_from(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&bytes[..len], b"ready");
    assert_eq!(from, other.upstream.local_addr().unwrap());
    let listener = Arc::new(bind(Ipv4Addr::LOCALHOST, 0).await);
    let worker = tokio::spawn(async move {
        stalled
            .serve(listener, address, retries, Duration::from_secs(1))
            .await
    });
    for payload in [b"first".as_slice(), b"second"] {
        let len = timeout(Duration::from_secs(1), game.recv(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&bytes[..len], payload);
    }
    worker.abort();
}

#[tokio::test]
async fn blocked_retry_does_not_delay_replies_on_the_same_flow() {
    let game = bind(Ipv4Addr::LOCALHOST, 0).await;
    let listener = Arc::new(bind(Ipv4Addr::LOCALHOST, 0).await);
    let client = bind(Ipv4Addr::LOCALHOST, 0).await;
    let peer = client.local_addr().unwrap();
    let (flow, mut pending) = Flow::connect(game.local_addr().unwrap(), None).unwrap();
    flow.defer(b"blocked").unwrap();
    let session = flow.upstream.local_addr().unwrap();
    let (started, blocked) = tokio::sync::oneshot::channel();
    let worker = tokio::spawn(async move {
        let retries = async {
            let _packet = pending.recv().await.unwrap();
            started.send(()).unwrap();
            std::future::pending().await
        };
        flow.relay(listener, peer, Duration::from_secs(3), retries)
            .await
    });
    timeout(Duration::from_secs(1), blocked)
        .await
        .unwrap()
        .unwrap();
    game.send_to(b"reply", session).await.unwrap();
    let mut bytes = [0; 64];
    let len = timeout(Duration::from_secs(1), client.recv(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&bytes[..len], b"reply");
    worker.abort();
}

#[tokio::test]
async fn blocked_datagrams_are_bounded_in_count_and_bytes_including_empty_packets() {
    let backend = bind(Ipv4Addr::LOCALHOST, 0).await;
    for (size, count) in [(0, RETRY_DATAGRAMS), (MAX_DATAGRAM, 2)] {
        let packets = Arc::new(stats::Packets::default());
        let (flow, mut retries) =
            Flow::connect(backend.local_addr().unwrap(), Some(packets.clone())).unwrap();
        for _ in 0..count + 1 {
            flow.defer(&vec![0; size]).unwrap();
        }
        assert_eq!(packets.queue_full.load(Relaxed), 1);
        assert_eq!(retries.len(), count);
        let in_flight = retries.try_recv().unwrap();
        flow.send(&vec![0; size]).unwrap();
        assert_eq!(packets.queue_full.load(Relaxed), 2);
        drop(in_flight);
        flow.send(&vec![0; size]).unwrap();
        assert_eq!(retries.len(), count);
    }
}

#[tokio::test]
async fn address_refresh_fails_closed_and_recovers_without_restarting_the_listener() {
    let listener = bind(Ipv4Addr::LOCALHOST, 0).await;
    let address = listener.local_addr().unwrap();
    let first = bind(Ipv4Addr::LOCALHOST, 0).await;
    let second = bind(Ipv4Addr::LOCALHOST, 0).await;
    let client = bind(Ipv4Addr::LOCALHOST, 0).await;
    let other = bind(Ipv4Addr::LOCALHOST, 0).await;
    let reports = stats::Listeners::default();
    let stats = reports.listen("factory", address.port(), None);
    let (updates, current) = watch::channel(Backend::new(Some(first.local_addr().unwrap())));
    let relay = tokio::spawn(serve(
        listener,
        Some(stats),
        FlowLimits::default(),
        current,
        None,
    ));
    round_trip(&client, address, &first, b"first", b"ok").await;
    round_trip(&other, address, &first, b"other", b"ok").await;
    updates.send(Backend::new(None)).unwrap();
    client.send_to(b"no route", address).await.unwrap();
    timeout(Duration::from_secs(2), async {
        loop {
            let flows = &reports.snapshot()[0].flows;
            if flows.len() == 3
                && flows
                    .iter()
                    .all(|flow| flow.closed == Some(Closed::Resolve))
            {
                assert_eq!(flows.iter().map(|flow| flow.unsent).sum::<u64>(), 1);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    updates
        .send(Backend::new(Some(second.local_addr().unwrap())))
        .unwrap();
    round_trip(&client, address, &second, b"recovered", b"updated").await;
    assert!(
        timeout(Duration::from_millis(50), first.recv(&mut [0; 64]))
            .await
            .is_err()
    );
    relay.abort();
}

#[tokio::test]
async fn transient_lookup_failures_preserve_sessions_then_invalidate_the_address() {
    let listener = bind(Ipv4Addr::LOCALHOST, 0).await;
    let address = listener.local_addr().unwrap();
    let game = bind(Ipv4Addr::LOCALHOST, 0).await;
    let backend = game.local_addr().unwrap();
    let client = bind(Ipv4Addr::LOCALHOST, 0).await;
    let other = bind(Ipv4Addr::LOCALHOST, 0).await;
    let (updates, current) = watch::channel(Backend::new(Some(backend)));
    let relay = tokio::spawn(serve(listener, None, FlowLimits::default(), current, None));
    let mut buf = [0; 64];
    let mut session = None;
    for answer in [Some(backend), None, Some(backend), None, None] {
        updates.send_modify(|state| state.refresh(answer));
        if answer.is_none() {
            other.send_to(b"new peer", address).await.unwrap();
        }
        client.send_to(b"same", address).await.unwrap();
        let (len, peer) = timeout(Duration::from_secs(1), game.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf[..len], b"same");
        assert_eq!(*session.get_or_insert(peer), peer);
    }
    updates.send_modify(|state| state.refresh(None));
    assert_eq!(updates.borrow().address, None);
    client.send_to(b"expired", address).await.unwrap();
    assert!(
        timeout(Duration::from_millis(50), game.recv(&mut buf))
            .await
            .is_err()
    );
    updates.send_modify(|state| state.refresh(Some(backend)));
    round_trip(&other, address, &game, b"new", b"ready").await;
    relay.abort();
}

#[tokio::test]
async fn reports_flow_directions_capacity_and_expiry_without_client_addresses() {
    let ip = Ipv4Addr::LOCALHOST;
    let listener = bind(ip, 0).await;
    let address = listener.local_addr().unwrap();
    let backend = bind(ip, 0).await;
    let first = bind(ip, 0).await;
    let second = bind(ip, 0).await;
    let listeners = stats::Listeners::default();
    let mut game = target(&backend);
    game.stats = Some(listeners.listen("factory", address.port(), None));
    let limits = FlowLimits {
        per_source: 1,
        idle: Duration::from_millis(300),
        ..FlowLimits::default()
    };
    let permits = limits.global.clone();
    let serving = tokio::spawn(forward(listener, game, limits));
    round_trip(&first, address, &backend, b"packet", b"reply").await;
    second.send_to(b"rejected", address).await.unwrap();
    timeout(Duration::from_secs(3), async {
        while permits.available_permits() != 1024 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let report = listeners.snapshot();
    assert_eq!(report.len(), 1);
    assert_eq!(report[0].limit_drops.source, 1);
    assert_eq!(report[0].flows.len(), 1);
    let flow = &report[0].flows[0];
    assert_eq!(
        (
            flow.from_client,
            flow.to_game,
            flow.from_game,
            flow.to_client
        ),
        (1, 1, 1, 1)
    );
    assert_eq!(flow.unsent, 0);
    assert_eq!(flow.closed, Some(Closed::Idle));
    let json = serde_json::to_string(&report).unwrap();
    assert!(!json.contains("127.0.0.1"));
    assert!(!json.contains("packet"));
    serving.abort();
    let _ = serving.await;
    assert!(listeners.snapshot().is_empty());
}

pub(super) async fn bind(ip: Ipv4Addr, port: u16) -> UdpSocket {
    UdpSocket::bind((ip, port)).await.unwrap()
}

pub(super) fn target(socket: &UdpSocket) -> Target {
    let address = socket.local_addr().unwrap();
    Target {
        host: address.ip().to_string(),
        port: address.port(),
        stats: None,
    }
}

pub(super) async fn round_trip(
    client: &UdpSocket,
    listener: SocketAddr,
    backend: &UdpSocket,
    request: &[u8],
    response: &[u8],
) {
    client.send_to(request, listener).await.unwrap();
    let mut bytes = [0; 64];
    let (len, session) = timeout(Duration::from_secs(3), backend.recv_from(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&bytes[..len], request);
    backend.send_to(response, session).await.unwrap();
    let (len, sender) = timeout(Duration::from_secs(3), client.recv_from(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&bytes[..len], response);
    assert_eq!(sender, listener);
}

#[tokio::test]
async fn forwards_to_the_registered_game_port_and_defaults_existing_routes_to_8777() {
    let backend_ip = Ipv4Addr::new(127, 0, 0, 2);
    let backend = bind(backend_ip, 0).await;
    let port = backend.local_addr().unwrap().port();
    let registry = Registry::parse(&serde_json::json!({"servers":[
        {"server_id":"factory","policy":"on_demand","endpoint":format!("192.0.2.1:{port}"),
         "listener_port":port, "game_service_port":port},
        {"server_id":"second","policy":"on_demand","endpoint":"192.0.2.2:8777","listener_port":18778}
    ]}).to_string()).unwrap();
    let legacy = Target::registered(registry.get("second").unwrap()).unwrap();
    assert_eq!(legacy.host, "second-game.astro-servers.svc");
    assert_eq!(legacy.port, 8777);
    let mut target = Target::registered(registry.get("factory").unwrap()).unwrap();
    assert_eq!(target.host, "factory-game.astro-servers.svc");
    assert_eq!(target.port, port);
    // Substitute only the Kubernetes DNS name with the loopback backend.
    target.host = backend_ip.to_string();
    let listener = bind(Ipv4Addr::LOCALHOST, port).await;
    let address = listener.local_addr().unwrap();
    let client = bind(Ipv4Addr::LOCALHOST, 0).await;
    let relay = tokio::spawn(forward(listener, target, FlowLimits::default()));
    round_trip(&client, address, &backend, b"hello", b"factory").await;
    relay.abort();
}

#[tokio::test]
async fn preserves_destination_and_payload_for_both_socket_layouts() {
    for distinct_ips in [true, false] {
        let first_ip = Ipv4Addr::LOCALHOST;
        let first_listener = bind(first_ip, 0).await;
        let first_addr = first_listener.local_addr().unwrap();
        let second_listener = if distinct_ips {
            bind(Ipv4Addr::new(127, 0, 0, 2), first_addr.port()).await
        } else {
            bind(first_ip, 0).await
        };
        let second_addr = second_listener.local_addr().unwrap();

        let factory = bind(first_ip, 0).await;
        let second = bind(first_ip, 0).await;
        let client = bind(first_ip, 0).await;
        let limits = FlowLimits::default();
        let factory_relay = tokio::spawn(forward(first_listener, target(&factory), limits.clone()));
        let second_relay = tokio::spawn(forward(second_listener, target(&second), limits));

        round_trip(&client, first_addr, &factory, b"probe\x00", b"factory").await;
        round_trip(&client, second_addr, &second, b"probe\x00", b"second").await;
        round_trip(&client, first_addr, &factory, b"one", b"factory-again").await;
        factory_relay.abort();
        second_relay.abort();
    }
}

#[tokio::test]
async fn limits_flows_and_reclaims_expired_slots() {
    let ip = Ipv4Addr::LOCALHOST;
    let listener = bind(ip, 0).await;
    let address = listener.local_addr().unwrap();
    let backend = bind(ip, 0).await;
    let first = bind(ip, 0).await;
    let second = bind(ip, 0).await;
    let limits = FlowLimits {
        global: Arc::new(Semaphore::new(2)),
        per_listener: 2,
        per_source: 1,
        idle: Duration::from_millis(250),
    };
    let permits = limits.global.clone();
    let relay = tokio::spawn(forward(listener, target(&backend), limits));
    round_trip(&first, address, &backend, b"one", b"first").await;
    assert_eq!(permits.available_permits(), 1);

    second.send_to(b"blocked", address).await.unwrap();
    assert!(
        timeout(Duration::from_millis(50), backend.recv_from(&mut [0; 64]))
            .await
            .is_err()
    );
    timeout(Duration::from_secs(3), async {
        while permits.available_permits() != 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    round_trip(&second, address, &backend, b"two", b"second").await;
    relay.abort();
}

#[tokio::test]
async fn absent_game_yields_no_response_and_its_later_reply_stays_on_its_listener() {
    let ip = Ipv4Addr::LOCALHOST;
    let listener = bind(ip, 0).await;
    let address = listener.local_addr().unwrap();
    let backend = bind(ip, 0).await;
    let client = bind(ip, 0).await;
    let relay = tokio::spawn(forward(listener, target(&backend), FlowLimits::default()));
    client.send_to(b"startup", address).await.unwrap();
    let mut bytes = [0; 64];
    let (len, session) = timeout(Duration::from_secs(3), backend.recv_from(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&bytes[..len], b"startup");
    assert!(
        timeout(Duration::from_millis(50), client.recv_from(&mut bytes))
            .await
            .is_err()
    );
    let stranger = bind(ip, 0).await;
    stranger.send_to(b"misrouted", session).await.unwrap();
    assert!(
        timeout(Duration::from_millis(50), client.recv_from(&mut bytes))
            .await
            .is_err()
    );
    backend.send_to(b"ready", session).await.unwrap();
    let (len, reply) = timeout(Duration::from_secs(3), client.recv_from(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&bytes[..len], b"ready");
    assert_eq!(reply, address);
    relay.abort();
}
