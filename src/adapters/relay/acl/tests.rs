use super::*;
use crate::{
    adapters::relay::{
        Flow, FlowLimits, MAX_FLOWS, RETRY_BYTES, forward_controlled,
        tests::{bind, round_trip, target},
    },
    domain::acl::{Entry, Mode, Policy},
};
use std::net::Ipv4Addr;
use tokio::time::{sleep, timeout};

const LOCAL: Ipv4Addr = Ipv4Addr::LOCALHOST;
const WAIT: Duration = Duration::from_secs(2);

fn lease(revision: u64, mode: Mode, sources: &[&str], lifetime: Duration) -> Lease {
    Lease::compile(
        &Policy {
            server_id: "factory".into(),
            binding_id: "binding".into(),
            listener_port: 8777,
            mode,
            entries: sources
                .iter()
                .enumerate()
                .map(|(i, network)| Entry {
                    entry_id: i.to_string(),
                    cidr: (*network).to_owned(),
                    expires_at: None,
                })
                .collect(),
            desired_revision: revision,
        },
        Instant::now() + lifetime,
    )
    .unwrap()
}

async fn apply(sender: &Sender, lease: Option<Lease>) {
    let (applied, done) = oneshot::channel();
    sender.send(Update { lease, applied }).await.unwrap();
    timeout(WAIT, done).await.unwrap().unwrap();
}

async fn silent(socket: &UdpSocket) {
    assert!(
        timeout(Duration::from_millis(60), socket.recv(&mut [0; 64]))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn two_worlds_keep_the_other_listener_and_still_authorized_flows_live() {
    let first = bind(LOCAL, 0).await;
    let second = bind(LOCAL, 0).await;
    let a = first.local_addr().unwrap();
    let b = second.local_addr().unwrap();
    let game_a = bind(LOCAL, 0).await;
    let game_b = bind(LOCAL, 0).await;
    let client = bind(LOCAL, 0).await;
    let other = bind(Ipv4Addr::new(127, 0, 0, 2), 0).await;
    let (tx_a, c_a) = channel("factory");
    let (tx_b, c_b) = channel("second");
    let limits = FlowLimits::default();
    let permits = limits.global.clone();
    let a_task = tokio::spawn(forward_controlled(
        first,
        target(&game_a),
        limits.clone(),
        Some(c_a),
    ));
    let b_task = tokio::spawn(forward_controlled(
        second,
        target(&game_b),
        limits,
        Some(c_b),
    ));
    let long = Duration::from_secs(10);
    apply(
        &tx_a,
        Some(lease(1, Mode::Allowlist, &["127.0.0.0/30"], long)),
    )
    .await;
    apply(
        &tx_b,
        Some(lease(1, Mode::Allowlist, &["127.0.0.1/32"], long)),
    )
    .await;
    let session = async |client: &UdpSocket| {
        client.send_to(b"query", a).await.unwrap();
        timeout(WAIT, game_a.recv_from(&mut [0; 32]))
            .await
            .unwrap()
            .unwrap()
            .1
    };
    let revoked = session(&client).await;
    let retained = session(&other).await;
    round_trip(&client, b, &game_b, b"world-b", b"other").await;
    assert_eq!(permits.available_permits(), MAX_FLOWS - 3);
    other.send_to(b"denied", b).await.unwrap();
    silent(&game_b).await;
    assert_eq!(permits.available_permits(), MAX_FLOWS - 3);
    apply(
        &tx_a,
        Some(lease(2, Mode::Allowlist, &["127.0.0.2/32"], long)),
    )
    .await;
    assert_eq!(permits.available_permits(), MAX_FLOWS - 2);
    client.send_to(b"denied", a).await.unwrap();
    game_a.send_to(b"late-reply", revoked).await.unwrap();
    silent(&game_a).await;
    silent(&client).await;
    assert_eq!(session(&other).await, retained);
    round_trip(&client, b, &game_b, b"still-live", b"other").await;
    apply(&tx_a, None).await;
    assert_eq!(permits.available_permits(), MAX_FLOWS - 1);
    other.send_to(b"denied", a).await.unwrap();
    silent(&game_a).await;
    apply(&tx_b, Some(lease(2, Mode::Allowlist, &[], long))).await;
    assert_eq!(permits.available_permits(), MAX_FLOWS);
    a_task.abort();
    b_task.abort();
}

#[tokio::test]
async fn loss_of_control_even_in_open_mode_releases_flows_without_another_packet() {
    let listener = bind(LOCAL, 0).await;
    let address = listener.local_addr().unwrap();
    let game = bind(LOCAL, 0).await;
    let client = bind(LOCAL, 0).await;
    let limits = FlowLimits::default();
    let permits = limits.global.clone();
    let (sender, controller) = channel("factory");
    let task = tokio::spawn(forward_controlled(
        listener,
        target(&game),
        limits,
        Some(controller),
    ));
    apply(
        &sender,
        Some(lease(1, Mode::Open, &[], Duration::from_millis(200))),
    )
    .await;
    round_trip(&client, address, &game, b"hello", b"reply").await;
    timeout(WAIT, async {
        while permits.available_permits() != MAX_FLOWS {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    client.send_to(b"unleased", address).await.unwrap();
    silent(&game).await;
    apply(
        &sender,
        Some(lease(2, Mode::Allowlist, &["127.0.0.1/32"], WAIT)),
    )
    .await;
    round_trip(&client, address, &game, b"renewed", b"reply").await;
    task.abort();
}

#[tokio::test]
async fn queued_retry_and_reply_are_rejected_at_the_socket_after_revocation() {
    let game = bind(LOCAL, 0).await;
    let listener = Arc::new(bind(LOCAL, 0).await);
    let client = bind(LOCAL, 0).await;
    let peer = client.local_addr().unwrap();
    let (_, mut controller) = channel("factory");
    let mut flows = HashMap::new();
    let update = |lease| {
        let (applied, _) = oneshot::channel();
        Update { lease, applied }
    };
    controller
        .apply(
            Some(update(Some(lease(1, Mode::Open, &[], WAIT)))),
            &mut flows,
            None,
        )
        .await;
    let (mut flow, pending) = Flow::connect(game.local_addr().unwrap(), None).unwrap();
    flow.access = controller.access();
    flow.defer(b"queued").unwrap();
    assert!(flow.budget.available_permits() < RETRY_BYTES);
    assert!(controller.admit(peer));
    controller.apply(Some(update(None)), &mut flows, None).await;
    assert!(!controller.admit(peer));
    let reason = timeout(WAIT, flow.serve(listener.clone(), peer, pending, WAIT))
        .await
        .unwrap();
    assert_eq!(reason, Closed::SendGame);
    assert_eq!(flow.budget.available_permits(), RETRY_BYTES);
    assert_eq!(
        flow.access
            .send(&listener, peer, b"queued reply", true)
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    silent(&game).await;
    silent(&client).await;
    assert_eq!((controller.admitted, controller.denied), (1, 1));
}
