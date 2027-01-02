use super::super::store::tests::initialized;
use super::*;
use crate::domain::lifecycle::{Actual, Operation, Phase};
use axum::body::{Body, to_bytes};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};

#[tokio::test]
async fn rejects_malformed_submissions_before_consulting_docker() {
    let (base, worker) = initialized();
    let workers = HashMap::from([("factory".to_string(), Arc::new(worker))]);
    let post = || Request::post("/servers/factory/start");
    let key = "Idempotency-Key";
    for request in [
        post().body(Body::empty()),
        post().header(key, "bad key").body(Body::empty()),
        post().header(key, "x".repeat(129)).body(Body::empty()),
        post().header(key, "a").header(key, "b").body(Body::empty()),
        post().header(key, "ok").body(Body::from("body")),
        Request::post("/servers/factory/stop?key=x")
            .header(key, "ok")
            .body(Body::empty()),
    ] {
        assert_eq!(
            dispatch(&workers, request.unwrap()).await.unwrap_err(),
            StatusCode::BAD_REQUEST
        );
    }
    fs::remove_dir_all(base).unwrap();
}

#[test]
fn removing_a_registration_is_distinct_from_rebinding_its_directory() {
    use super::super::{Project, Registry};
    let (base, worker) = initialized();
    let registry = |path: &str| Registry {
        projects: vec![Project {
            server_id: worker.project.server_id.clone(),
            directory: path.into(),
        }],
    };
    assert!(worker.registered(registry("/srv/factory")).unwrap());
    assert!(
        !worker
            .registered(Registry {
                projects: Vec::new()
            })
            .unwrap()
    );
    assert!(worker.registered(registry("/srv/other")).is_err());
    fs::remove_dir_all(base).unwrap();
}

#[tokio::test]
async fn socket_replies_once_without_caching_or_disclosing_unknown_projects() {
    let (mut client, server) = UnixStream::pair().unwrap();
    let task = tokio::spawn(serve_connection(server, Arc::new(HashMap::new())));
    client
        .write_all(b"GET /servers/other/status HTTP/1.1\r\nHost: router\r\n\r\n")
        .await
        .unwrap();
    let mut bytes = String::new();
    client.read_to_string(&mut bytes).await.unwrap();
    task.await.unwrap();
    assert!(bytes.starts_with("HTTP/1.1 404 "));
    assert!(bytes.contains("cache-control: no-store\r\n"));
    assert!(bytes.ends_with(r#"{"status":404}"#));
}

async fn operation(response: Response) -> Operation {
    let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn concurrent_joins_persist_before_acknowledgment_and_replay_after_completion() {
    let (base, worker) = initialized();
    let submit = |key: u8| RequestKind::Submit(Action::Start, key.to_string());
    let replies = std::thread::scope(|scope| {
        let calls: Vec<_> = (0..8)
            .map(|key| {
                let worker = &worker;
                scope.spawn(move || worker.operation(submit(key)).unwrap())
            })
            .collect();
        calls
            .into_iter()
            .map(|task| task.join().unwrap())
            .collect::<Vec<_>>()
    });
    let mut record = worker.store.load(&worker.project).unwrap();
    let id = record.lifecycle.active().unwrap().operation_id.clone();
    for reply in replies {
        assert_eq!(reply.status(), StatusCode::ACCEPTED);
        assert_eq!(operation(reply).await.operation_id, id);
    }
    assert_eq!(
        worker
            .operation(RequestKind::Submit(Action::Stop, "0".into()))
            .unwrap_err(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        record
            .lifecycle
            .advance(Action::Start, Actual::Ready, now()),
        None
    );
    worker.store.save(&worker.project, &record).unwrap();
    for key in 0..8 {
        let replay = worker.operation(submit(key)).unwrap();
        assert_eq!(replay.status(), StatusCode::OK);
        assert_eq!(operation(replay).await.operation_id, id);
    }
    let result = worker.operation(RequestKind::Lookup(id)).unwrap();
    assert_eq!(result.status(), StatusCode::OK);
    assert_eq!(operation(result).await.state, Phase::Succeeded);
    assert_eq!(
        worker
            .operation(RequestKind::Submit(Action::Stop, "0".into()))
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );
    fs::remove_dir_all(base).unwrap();
}

#[test]
fn replay_requires_a_successful_directory_sync_after_rename() {
    let (base, worker) = super::super::store::tests::failing_sync();
    let submit = || worker.operation(RequestKind::Submit(Action::Start, "key".into()));
    assert_eq!(submit().unwrap_err(), BUSY);
    let record = worker.store.load(&worker.project).unwrap();
    let id = record.lifecycle.active().unwrap().operation_id.clone();
    assert_eq!(submit().unwrap_err(), BUSY);
    assert_eq!(worker.operation(RequestKind::Lookup(id)).unwrap_err(), BUSY);
    assert!(worker.store.initialize(&worker.project).is_err());
    fs::remove_dir_all(base).unwrap();
}

#[test]
fn capacity_blocks_new_keys_and_damaged_or_missing_state_cannot_be_recreated_by_a_request() {
    let (base, worker) = initialized();
    let mut record = worker.store.load(&worker.project).unwrap();
    for i in 0..512 {
        record
            .lifecycle
            .submit(ROOT, &i.to_string(), Action::Start, now())
            .unwrap();
    }
    worker.store.save(&worker.project, &record).unwrap();
    let submit = |key: &str| worker.operation(RequestKind::Submit(Action::Start, key.into()));
    assert_eq!(submit("old").unwrap_err(), BUSY);
    assert_eq!(submit("0").unwrap().status(), StatusCode::ACCEPTED);
    let path = base.join("factory.json");
    fs::write(&path, b"{").unwrap();
    assert_eq!(submit("0").unwrap_err(), BUSY);
    fs::remove_file(&path).unwrap();
    assert_eq!(submit("0").unwrap_err(), BUSY);
    assert!(!path.exists());
    fs::remove_dir_all(base).unwrap();
}
