use super::*;

async fn bind(ip: Ipv4Addr, port: u16) -> UdpSocket {
    UdpSocket::bind((ip, port)).await.unwrap()
}

fn target(socket: &UdpSocket) -> Target {
    let address = socket.local_addr().unwrap();
    Target {
        host: address.ip().to_string(),
        port: address.port(),
    }
}

async fn round_trip(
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
