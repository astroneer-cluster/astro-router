use super::{
    Health, IntoResponse, Json, Kubernetes, Method, Registry, Request, Response, SocketAddr,
    StatusCode, TcpListener, TlsAcceptor, acceptor, credential, env, operations::single,
    read_status, serve_tls,
};
use crate::{
    adapters::kubernetes::routes::{Approved, DiscoveryError, View},
    domain::delivery::{Delivery, Entry, Relay},
};
use axum::body::{Body, to_bytes};
use serde::Deserialize;
use serde_json::json;
use std::{sync::Arc, time::Instant};
use tokio::sync::Mutex;

const ROUTES: &str = "/internal/relay/routes";
mod startup;

pub(super) struct Dynamic {
    kube: Kubernetes,
    registry: Registry,
    approved: Approved,
    delivery: Mutex<Delivery>,
    refresh: Mutex<()>,
    commands: Mutex<()>,
}

pub(super) struct RelayApi {
    kube: Kubernetes,
    dynamic: Option<Arc<Dynamic>>,
    reports: Option<super::SharedReports>,
    policies: Option<super::acl::Policies>,
    recovery: Option<Registry>,
    address: SocketAddr,
    tls: TlsAcceptor,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    receipt: String,
}

impl Dynamic {
    pub(super) fn load(kube: Kubernetes, registry: Registry) -> Result<Self, String> {
        let approved = Approved::parse(&credential("ROUTER_DYNAMIC_ORIGINS_FILE")?)?;
        Ok(Self {
            kube,
            registry,
            approved,
            delivery: Mutex::default(),
            refresh: Mutex::default(),
            commands: Mutex::default(),
        })
    }
}

impl RelayApi {
    pub(super) fn load(
        kube: Kubernetes,
        dynamic: Option<Arc<Dynamic>>,
        reports: Option<super::SharedReports>,
        policies: Option<super::acl::Policies>,
        recovery: Option<Registry>,
    ) -> Result<Self, String> {
        let address = env::var("ROUTER_RELAY_CONTROL_LISTEN")
            .map_err(|_| "missing ROUTER_RELAY_CONTROL_LISTEN")?
            .parse()
            .map_err(|_| "invalid ROUTER_RELAY_CONTROL_LISTEN")?;
        let tls = acceptor(
            &credential("ROUTER_CONTROL_TLS_CERT_FILE")?,
            &credential("ROUTER_CONTROL_TLS_KEY_FILE")?,
            &credential("ROUTER_RELAY_CLIENT_CA_FILE")?,
        )?;
        Ok(Self {
            kube,
            dynamic,
            reports,
            policies,
            recovery,
            address,
            tls,
        })
    }

    pub(super) async fn serve(self: Arc<Self>) -> std::io::Result<()> {
        let listener = TcpListener::bind(self.address).await?;
        serve_tls(listener, self.tls.clone(), move |request, peer| {
            let controller = self.clone();
            async move {
                let mut response = controller
                    .handle(request.map(Body::new), peer)
                    .await
                    .unwrap_or_else(IntoResponse::into_response);
                response
                    .headers_mut()
                    .insert("cache-control", "no-store".parse().unwrap());
                response
            }
        })
        .await
    }

    async fn handle(
        &self,
        request: Request<Body>,
        peer: SocketAddr,
    ) -> Result<Response, StatusCode> {
        let SocketAddr::V4(peer) = peer else {
            return Err(StatusCode::FORBIDDEN);
        };
        let relay = Relay {
            name: single(request.headers(), "x-astro-relay-pod-name")
                .ok_or(StatusCode::FORBIDDEN)?
                .into(),
            uid: single(request.headers(), "x-astro-relay-pod-uid")
                .ok_or(StatusCode::FORBIDDEN)?
                .into(),
            ip: *peer.ip(),
        };
        if request.uri().query().is_some() {
            return Err(StatusCode::BAD_REQUEST);
        }
        if super::acl::is_delivery(request.uri().path()) {
            let app = self.policies.as_deref().ok_or(StatusCode::NOT_FOUND)?;
            return super::acl::delivery(app, request, relay).await;
        }
        if !self
            .kube
            .authentic_relay(&relay)
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        {
            return Err(StatusCode::FORBIDDEN);
        }
        if let Some(id) = request
            .uri()
            .path()
            .strip_prefix("/internal/relay/recovery/")
        {
            let server = self
                .recovery
                .as_ref()
                .and_then(|r| r.get(id))
                .ok_or(StatusCode::NOT_FOUND)?;
            if request.method() != Method::GET {
                return Err(StatusCode::METHOD_NOT_ALLOWED);
            }
            let route = self
                .kube
                .recovery_route(server)
                .await
                .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
            return Ok(Json(route).into_response());
        }
        if request.uri().path() == "/internal/relay/stats" {
            let reports = self.reports.as_ref().ok_or(StatusCode::NOT_FOUND)?;
            if request.method() != Method::POST {
                return Err(StatusCode::METHOD_NOT_ALLOWED);
            }
            let bytes = to_bytes(request.into_body(), 768 * 1024)
                .await
                .map_err(|_| StatusCode::BAD_REQUEST)?;
            let listeners = serde_json::from_slice(&bytes).map_err(|_| StatusCode::BAD_REQUEST)?;
            if !reports.lock().await.store(relay, listeners, Instant::now()) {
                return Err(StatusCode::BAD_REQUEST);
            }
            return Ok(StatusCode::NO_CONTENT.into_response());
        }
        self.dynamic
            .as_ref()
            .ok_or(StatusCode::NOT_FOUND)?
            .routes(request, relay)
            .await
    }
}

impl Dynamic {
    async fn routes(&self, request: Request<Body>, relay: Relay) -> Result<Response, StatusCode> {
        let path = request.uri().path();
        if request.method() == Method::GET && path == ROUTES {
            // Serialize refreshes, so a slow older read cannot replace a newer table.
            let _guard = self.refresh.lock().await;
            let entries = self
                .kube
                .route_entries(&self.registry, &self.approved)
                .await
                .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
            let snapshot = self
                .delivery
                .lock()
                .await
                .issue(entries, &relay, Instant::now());
            return Ok(Json(snapshot).into_response());
        }
        let id = path
            .strip_prefix(ROUTES)
            .and_then(|p| p.strip_prefix('/'))
            .and_then(|p| p.strip_suffix("/ack"))
            .ok_or(StatusCode::NOT_FOUND)?
            .to_owned();
        if request.method() != Method::POST {
            return Err(StatusCode::METHOD_NOT_ALLOWED);
        }
        let bytes = to_bytes(request.into_body(), 512)
            .await
            .map_err(|_| StatusCode::BAD_REQUEST)?;
        let receipt: Receipt =
            serde_json::from_slice(&bytes).map_err(|_| StatusCode::BAD_REQUEST)?;
        if !self
            .delivery
            .lock()
            .await
            .ack(&relay, &id, &receipt.receipt, Instant::now())
        {
            return Err(StatusCode::CONFLICT);
        }
        Ok(StatusCode::NO_CONTENT.into_response())
    }

    async fn inspect(&self, id: &str) -> Result<View, DiscoveryError> {
        let inventory = self.kube.inventory(&self.registry).await?;
        let slot = inventory
            .assignments()
            .find(|(server, _)| *server == id)
            .map(|(_, slot)| slot);
        self.kube
            .route_view(&self.registry, &self.approved, id, slot)
            .await
    }

    async fn installed(&self, entry: &Entry) -> bool {
        self.delivery.lock().await.installed(entry, Instant::now())
    }

    pub(super) async fn installed_entry(&self, id: &str) -> Result<Entry, StatusCode> {
        let view = self.inspect(id).await.map_err(|err| match err {
            DiscoveryError::Missing => StatusCode::NOT_FOUND,
            _ => StatusCode::SERVICE_UNAVAILABLE,
        })?;
        if !self.installed(&view.entry).await {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        Ok(view.entry)
    }

    pub(super) async fn status(
        &self,
        id: &str,
        checker: &impl Health,
    ) -> Result<Response, StatusCode> {
        let view = match self.inspect(id).await {
            Ok(view) => view,
            Err(DiscoveryError::Missing) => return Err(StatusCode::NOT_FOUND),
            Err(DiscoveryError::Unavailable) => return Err(StatusCode::SERVICE_UNAVAILABLE),
            Err(DiscoveryError::Rejected(uid)) => {
                let result = json!({
                    "server_id":id, "registration_uid":uid, "observed_state":"unknown",
                    "route":{"state":"rejected"}
                });
                return Ok(Json(result).into_response());
            }
        };
        let status = read_status(&view.server, &self.kube, checker)
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let mut body = json!(status);
        body["registration_uid"] = json!(view.entry.route.registration_uid);
        if let Some(game) = &status.ready_instance {
            let pvc_uid = self.ready_claim(&view, game).await?;
            body["pod_uid"] = json!(game.pod_uid);
            body["game_started_at"] = json!(game.game_started_at.to_rfc3339());
            body["pvc_uid"] = json!(pvc_uid);
        }
        let fresh = self
            .inspect(id)
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        if view.entry != fresh.entry {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        let delivery = self.delivery.lock().await;
        body["route"] =
            if let Some((snapshot_id, relays)) = delivery.evidence(&fresh.entry, Instant::now()) {
                json!({
                    "state":"installed","revision":fresh.entry.route.route_revision,
                    "snapshot_id":snapshot_id,"relay_pod_uids":relays,
                })
            } else {
                json!({"state":"pending"})
            };
        Ok(Json(body).into_response())
    }
}
