use std::{
    collections::HashMap,
    convert::Infallible,
    fs::{self, File},
    io,
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use axum::{
    Json,
    http::{Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use hyper::{
    Request,
    body::{Body, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::{net::UnixListener, task::JoinSet, time::timeout};
use uuid::Uuid;

use super::{Worker, now, store::private_directory};
use crate::{
    adapters::control::single,
    domain::{
        lifecycle::{Action, Reject, valid_operation_id},
        valid_key,
    },
};

const BASE: &str = "/run/astro-router";
const ROOT: &str = "root";
const BUSY: StatusCode = StatusCode::SERVICE_UNAVAILABLE;

#[cfg(test)]
mod tests;

pub(super) struct Endpoint {
    path: PathBuf,
    identity: (u64, u64),
    _lock: File,
    listener: UnixListener,
}

impl Endpoint {
    pub fn bind() -> Result<Self, &'static str> {
        let base = Path::new(BASE);
        let lock = private_directory(base, true)?;
        lock.try_lock()
            .map_err(|_| "Compose socket directory is busy")?;
        let path = base.join("compose.sock");
        match fs::symlink_metadata(&path) {
            Ok(meta)
                if meta.file_type().is_socket()
                    && meta.uid() == 0
                    && meta.mode() & 0o7777 == 0o600
                    && meta.nlink() == 1 => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            _ => return Err("untrusted Compose socket"),
        }
        // Publish only after setting permissions. A crash during setup
        // cannot leave a partially initialized socket at the public path.
        let temporary = base.join(format!(".{}.sock", Uuid::new_v4()));
        let listener = UnixListener::bind(&temporary).map_err(|_| "cannot bind Compose socket")?;
        let publish = || -> io::Result<_> {
            fs::set_permissions(&temporary, fs::Permissions::from_mode(0o600))?;
            let meta = fs::symlink_metadata(&temporary)?;
            fs::rename(&temporary, &path)?;
            Ok((meta.dev(), meta.ino()))
        };
        let identity = publish().map_err(|_| {
            let _ = fs::remove_file(&temporary);
            "cannot publish Compose socket"
        })?;
        Ok(Self {
            path,
            identity,
            _lock: lock,
            listener,
        })
    }

    pub async fn serve(&self, workers: HashMap<String, Arc<Worker>>) -> Result<(), &'static str> {
        let workers = Arc::new(workers);
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                accepted = self.listener.accept(), if connections.len() < 64 => {
                    let (stream, _) = match accepted {
                        Ok(pair) => pair,
                        Err(error) => {
                            eprintln!("astro-router: cannot accept Compose connection: {error}");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            continue;
                        }
                    };
                    if !stream.peer_cred().is_ok_and(|peer| peer.uid() == 0) {
                        continue;
                    }
                    connections.spawn(serve_connection(stream, workers.clone()));
                }
                Some(_) = connections.join_next() => {}
            }
        }
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        if fs::symlink_metadata(&self.path)
            .is_ok_and(|meta| (meta.dev(), meta.ino()) == self.identity)
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

async fn serve_connection(
    stream: tokio::net::UnixStream,
    workers: Arc<HashMap<String, Arc<Worker>>>,
) {
    let request = service_fn(move |request: Request<Incoming>| {
        let workers = workers.clone();
        async move {
            let result = dispatch(&workers, request).await;
            let mut response = result.unwrap_or_else(|code| {
                (code, Json(serde_json::json!({"status":code.as_u16()}))).into_response()
            });
            response.headers_mut().insert(
                header::CACHE_CONTROL,
                header::HeaderValue::from_static("no-store"),
            );
            Ok::<_, Infallible>(response)
        }
    });
    let _ = timeout(
        Duration::from_secs(60),
        http1::Builder::new()
            .keep_alive(false)
            .header_read_timeout(None)
            .serve_connection(TokioIo::new(stream), request),
    )
    .await;
}

enum RequestKind {
    Submit(Action, String),
    Lookup(String),
    Status,
}

async fn dispatch(
    workers: &HashMap<String, Arc<Worker>>,
    request: Request<impl Body>,
) -> Result<Response, StatusCode> {
    let (parts, body) = request.into_parts();
    if parts.uri.query().is_some() || !body.is_end_stream() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let (id, path) = parts
        .uri
        .path()
        .strip_prefix("/servers/")
        .and_then(|s| s.split_once('/'))
        .ok_or(StatusCode::NOT_FOUND)?;
    let worker = workers.get(id).ok_or(StatusCode::NOT_FOUND)?.clone();
    let kind = match (parts.method, path) {
        (Method::POST, "start" | "stop") => {
            let key = single(&parts.headers, "idempotency-key")
                .filter(|key| valid_key(key))
                .ok_or(StatusCode::BAD_REQUEST)?;
            let action = if path == "start" {
                Action::Start
            } else {
                Action::Stop
            };
            RequestKind::Submit(action, key.to_owned())
        }
        (Method::GET, "status") => RequestKind::Status,
        (Method::GET, _) => {
            let operation = path
                .strip_prefix("operations/")
                .filter(|id| valid_operation_id(id))
                .ok_or(StatusCode::NOT_FOUND)?;
            RequestKind::Lookup(operation.to_owned())
        }
        _ => return Err(StatusCode::NOT_FOUND),
    };
    tokio::task::spawn_blocking(move || worker.respond(kind))
        .await
        .map_err(|_| BUSY)?
}

impl Worker {
    fn respond(&self, kind: RequestKind) -> Result<Response, StatusCode> {
        if !self
            .registered(super::Registry::load().map_err(|_| BUSY)?)
            .map_err(|_| BUSY)?
        {
            return Err(StatusCode::NOT_FOUND);
        }
        if matches!(kind, RequestKind::Status) {
            let _observation = self.observation_lock.try_lock().map_err(|_| BUSY)?;
            self.store.load(&self.project).map_err(|_| BUSY)?;
            let _lock = self.project.lock().map_err(|_| BUSY)?;
            self.project.verify_services().map_err(|_| BUSY)?;
            let status = tokio::runtime::Handle::current().block_on(self.project.readiness());
            if status.reason == "runtime_unavailable" {
                return Err(BUSY);
            }
            return Ok(Json(status).into_response());
        }
        self.operation(kind)
    }

    fn operation(&self, kind: RequestKind) -> Result<Response, StatusCode> {
        let _guard = self.state_lock.lock().map_err(|_| BUSY)?;
        let mut record = self.store.load(&self.project).map_err(|_| BUSY)?;
        let state = &mut record.lifecycle;
        match kind {
            RequestKind::Submit(action, key) => {
                let previous = state.clone();
                let op = state
                    .submit(ROOT, &key, action, now())
                    .map_err(|e| match e {
                        Reject::Conflict => StatusCode::CONFLICT,
                        Reject::Capacity => BUSY,
                    })?;
                if *state != previous {
                    self.store.save(&self.project, &record).map_err(|_| BUSY)?;
                } else {
                    self.store.sync_directory().map_err(|_| BUSY)?;
                }
                let code = if op.state.active() {
                    StatusCode::ACCEPTED
                } else {
                    StatusCode::OK
                };
                Ok((code, Json(op)).into_response())
            }
            RequestKind::Lookup(id) => {
                state.expire(now());
                let op = state.lookup(ROOT, &id).ok_or(StatusCode::NOT_FOUND)?;
                self.store.sync_directory().map_err(|_| BUSY)?;
                Ok(Json(op).into_response())
            }
            RequestKind::Status => unreachable!(),
        }
    }
}
