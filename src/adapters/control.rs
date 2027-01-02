use std::{
    collections::HashMap, convert::Infallible, env, net::SocketAddr, sync::Arc, time::Duration,
};

use axum::{
    Json,
    http::{Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use hyper::{Request, body::Body, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use rustls::{
    RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::{NoServerSessionStorage, WebPkiClientVerifier},
};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tokio_rustls::TlsAcceptor;

use super::{CheckerClient, credential, kubernetes::Kubernetes};
use crate::{
    application::{
        Health,
        lifecycle::{Lifecycle, Platform},
        read_status,
    },
    domain::registry::Registry,
    domain::traffic::Reports,
};

mod acl;
mod dynamic;
mod operations;
use dynamic::{Dynamic, RelayApi};
#[cfg(target_os = "linux")]
pub(super) use operations::single;

type SharedReports = Arc<tokio::sync::Mutex<Reports>>;

const MAX_CONNECTIONS: usize = 64;
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(15);

pub(super) fn enabled(name: &str) -> Result<bool, String> {
    match env::var(name).as_deref() {
        Ok("true") => Ok(true),
        Ok("false") | Err(env::VarError::NotPresent) => Ok(false),
        _ => Err(format!("{name} must be true or false")),
    }
}

fn candidate(pod: &str, node: Option<&str>) -> Result<String, &'static str> {
    if uuid::Uuid::parse_str(pod).is_err() {
        return Err("ROUTER_POD_UID must be the controller Pod UID");
    }
    if node.is_some_and(|node| {
        node.is_empty()
            || node.len() > 63
            || !node
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'.' | b'_'))
    }) {
        return Err("invalid ROUTER_SINGLE_NODE_HOSTNAME");
    }
    Ok(format!("{pod}-{}", uuid::Uuid::new_v4()))
}

pub async fn run() -> Result<(), String> {
    let profile = super::RecoveryProfile::configured()?;
    while let Term::Lost = run_term(profile).await? {
        // The old permit, listeners, connections and reconcilers are
        // dropped before a new candidate can observe the Lease.
        eprintln!("astro-router: controller leadership lost, returning to standby");
        tokio::task::yield_now().await;
    }
    Ok(())
}

enum Term {
    Stopped,
    Lost,
}

async fn run_term(recovery: Option<super::RecoveryProfile>) -> Result<Term, String> {
    let address: SocketAddr = env::var("ROUTER_CONTROL_LISTEN")
        .map_err(|_| "ROUTER_CONTROL_LISTEN is required")?
        .parse()
        .map_err(|_| "invalid ROUTER_CONTROL_LISTEN")?;
    let bytes = credential("ROUTER_REGISTRY_FILE")?;
    let registry =
        Registry::parse(std::str::from_utf8(&bytes).map_err(|_| "invalid registry encoding")?)?;
    let tls = acceptor(
        &credential("ROUTER_CONTROL_TLS_CERT_FILE")?,
        &credential("ROUTER_CONTROL_TLS_KEY_FILE")?,
        &credential("ROUTER_CONTROL_CLIENT_CA_FILE")?,
    )?;
    let lifecycle = enabled("ROUTER_LIFECYCLE_ENABLED")?;
    let acl_enabled = enabled("ROUTER_STATIC_IP_ACL_ENABLED")?;
    registry.check_acl(acl_enabled)?;
    if acl_enabled
        && (enabled("ROUTER_DYNAMIC_ROUTES_ENABLED")?
            || enabled("ROUTER_LEADER_ELECTION")?
            || registry.servers().len() > crate::domain::delivery::MAX_LISTENERS)
    {
        return Err(
            "static IP ACL requires a single controller and at most 128 static listeners".into(),
        );
    }
    let checker = CheckerClient::from_env()?;
    let mut kube = Kubernetes::in_cluster()?;
    let election = enabled("ROUTER_LEADER_ELECTION")?;
    if let Some(profile) = recovery {
        registry.check_recovery(enabled("ROUTER_DYNAMIC_ROUTES_ENABLED")?)?;
        if !election {
            return Err("protected recovery requires leader election".into());
        }
        kube.configure_provider(&registry, profile)?;
    }
    let leadership = if election {
        if !lifecycle {
            return Err("leader election requires lifecycle control".into());
        }
        let pod = env::var("ROUTER_POD_UID").map_err(|_| "ROUTER_POD_UID is required")?;
        let node = if recovery.is_some() {
            None
        } else {
            Some(
                env::var("ROUTER_SINGLE_NODE_HOSTNAME")
                    .map_err(|_| "ROUTER_SINGLE_NODE_HOSTNAME is required")?,
            )
        };
        let identity = candidate(&pod, node.as_deref())?;
        Some(
            kube.campaign(&identity, node)
                .await
                .map_err(|_| "cannot acquire controller Lease")?,
        )
    } else {
        None
    };
    let dynamic = enabled("ROUTER_DYNAMIC_ROUTES_ENABLED")?
        .then(|| Dynamic::load(kube.clone(), registry.clone()))
        .transpose()?
        .map(Arc::new);
    let reports = enabled("ROUTER_RELAY_STATS_ENABLED")?.then(SharedReports::default);
    let policies = if acl_enabled {
        let node = env::var("ROUTER_SINGLE_NODE_HOSTNAME")
            .ok()
            .filter(|value| !value.is_empty())
            .ok_or("ROUTER_SINGLE_NODE_HOSTNAME is required for static IP ACL")?;
        Some(Arc::new(crate::application::acl::Control::new(
            kube.clone(),
            registry.clone(),
            node,
        )))
    } else {
        None
    };
    let relay_api =
        (recovery.is_some() || dynamic.is_some() || reports.is_some() || policies.is_some())
            .then(|| {
                RelayApi::load(
                    kube.clone(),
                    dynamic.clone(),
                    reports.clone(),
                    policies.clone(),
                    recovery.map(|_| registry.clone()),
                )
            })
            .transpose()?;
    let mut control = Control::new(registry, kube, checker, lifecycle);
    control.dynamic = dynamic;
    control.reports = reports;
    control.policies = policies;
    let listener = TcpListener::bind(address)
        .await
        .map_err(|e| format!("cannot bind control listener ({e})"))?;
    let serving = async {
        let mut api = std::pin::pin!(serve(listener, tls, control));
        if let Some(relay_api) = relay_api {
            tokio::select! {
                result = &mut api => result,
                result = Arc::new(relay_api).serve() => result,
            }
        } else {
            api.await
        }
    };
    if let Some(leader) = leadership {
        supervise(leader.monitor(), serving, recovery).await
    } else {
        serving
            .await
            .map(|_| Term::Stopped)
            .map_err(|e| format!("control listener failed ({e})"))
    }
}

async fn supervise(
    monitor: impl Future<Output = Result<(), String>>,
    serving: impl Future<Output = std::io::Result<()>>,
    profile: Option<super::RecoveryProfile>,
) -> Result<Term, String> {
    tokio::select! {
        biased;
        lost = monitor => match profile {
            Some(super::RecoveryProfile::LonghornQemu) => Ok(Term::Lost),
            _ => lost.map(|_| Term::Stopped),
        },
        result = serving => result.map(|_| Term::Stopped).map_err(|e| format!("control listener failed ({e})")),
    }
}

fn acceptor(cert: &[u8], key: &[u8], ca: &[u8]) -> Result<TlsAcceptor, &'static str> {
    let mut roots = RootCertStore::empty();
    for root in CertificateDer::pem_slice_iter(ca) {
        roots
            .add(root.map_err(|_| "invalid control client CA PEM")?)
            .map_err(|_| "invalid control client CA")?;
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
        .build()
        .map_err(|_| "missing control client CA")?;
    let certs = CertificateDer::pem_slice_iter(cert)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "invalid control certificate PEM")?;
    let key = PrivateKeyDer::from_pem_slice(key).map_err(|_| "invalid control private key PEM")?;
    let mut config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|_| "invalid control TLS protocol configuration")?
        .with_client_cert_verifier(verifier)
        .with_single_cert(certs, key)
        .map_err(|_| "invalid control certificate or private key")?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    config.session_storage = Arc::new(NoServerSessionStorage {});
    config.send_tls13_tickets = 0;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

struct Control<W, C> {
    registry: Registry,
    workloads: W,
    checker: C,
    lifecycle: HashMap<String, Lifecycle>,
    lifecycle_enabled: bool,
    dynamic: Option<Arc<Dynamic>>,
    reports: Option<SharedReports>,
    policies: Option<acl::Policies>,
}

impl<W: Platform, C: Health> Control<W, C> {
    fn new(registry: Registry, workloads: W, checker: C, enabled: bool) -> Self {
        let mut lifecycle = HashMap::new();
        if enabled {
            for server in registry.servers() {
                lifecycle.insert(server.server_id.clone(), Lifecycle::default());
            }
        }
        Self {
            registry,
            workloads,
            checker,
            lifecycle,
            lifecycle_enabled: enabled,
            dynamic: None,
            reports: None,
            policies: None,
        }
    }

    async fn handle(&self, req: Request<axum::body::Body>) -> Response {
        if acl::matches(req.uri().path()) {
            return acl::manage(self.policies.as_deref(), &self.registry, req).await;
        }
        let relay_read = self.reports.is_some()
            && req.uri().path().starts_with("/servers/")
            && req.uri().path().ends_with("/relay");
        if relay_read
            || (self.lifecycle_enabled
                && (req.uri().path().starts_with("/operations/")
                    || req
                        .uri()
                        .path()
                        .strip_prefix("/servers/")
                        .is_some_and(|path| path.contains('/'))))
        {
            let mut response = match self.operation(req).await {
                Ok(response) => response,
                Err(code) => code.into_response(),
            };
            response.headers_mut().insert(
                header::CACHE_CONTROL,
                header::HeaderValue::from_static("no-store"),
            );
            return response;
        }
        let Some(id) = req.uri().path().strip_prefix("/servers/") else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let Some(server) = self.registry.get(id) else {
            if let Some(dynamic) = &self.dynamic
                && req.method() == Method::GET
            {
                let mut response = dynamic
                    .status(id, &self.checker)
                    .await
                    .unwrap_or_else(IntoResponse::into_response);
                response.headers_mut().insert(
                    header::CACHE_CONTROL,
                    header::HeaderValue::from_static("no-store"),
                );
                return response;
            }
            return StatusCode::NOT_FOUND.into_response();
        };
        if req.method() != Method::GET {
            return (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "GET")]).into_response();
        }
        match Lifecycle::status(&self.workloads, server, &self.checker).await {
            Ok(status) => ([(header::CACHE_CONTROL, "no-store")], Json(status)).into_response(),
            Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        }
    }
}

async fn serve(
    listener: TcpListener,
    tls: TlsAcceptor,
    control: Control<impl Platform + 'static, impl Health + 'static>,
) -> std::io::Result<()> {
    let control = Arc::new(control);
    let mut workers = JoinSet::new();
    for id in control.lifecycle.keys() {
        let app = control.clone();
        let id = id.clone();
        workers.spawn(async move {
            let server = app
                .registry
                .get(&id)
                .expect("worker has a registered server");
            let worker = &app.lifecycle[&id];
            loop {
                if worker
                    .reconcile(&app.workloads, server, &app.checker)
                    .await
                    .is_err()
                {
                    eprintln!("astro-router: could not reconcile {id}, will retry from Kubernetes");
                }
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        });
    }
    if control.lifecycle_enabled
        && let Some(dynamic) = control.dynamic.clone()
    {
        let app = control.clone();
        workers.spawn(async move {
            loop {
                dynamic.reconcile(&app.checker).await;
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });
    }
    let api = serve_tls(listener, tls, move |request, _| {
        let app = control.clone();
        async move { app.handle(request.map(axum::body::Body::new)).await }
    });
    tokio::select! {
        Some(_) = workers.join_next(), if !workers.is_empty() => Err(std::io::Error::other("lifecycle worker stopped")),
        result = api => result,
    }
}

async fn serve_tls<F, Fut>(
    listener: TcpListener,
    tls: TlsAcceptor,
    handler: F,
) -> std::io::Result<()>
where
    F: Fn(Request<hyper::body::Incoming>, SocketAddr) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Response> + Send,
{
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            next = listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                let (socket, peer) = match next {
                    Err(error) if matches!(error.kind(), std::io::ErrorKind::ConnectionAborted | std::io::ErrorKind::Interrupted) => continue,
                    result => result?,
                };
                let tls = tls.clone();
                let handler = handler.clone();
                connections.spawn(async move {
                    let _ = timeout(CONNECTION_TIMEOUT, async {
                        let Ok(stream) = tls.accept(socket).await else {return};
                        let service = service_fn(move |request| {
                            let response = handler(request,peer);
                            async move { Ok::<_,Infallible>(response.await) }
                        });
                        let _ = http1::Builder::new()
                            .keep_alive(false)
                            .header_read_timeout(None)
                            .serve_connection(TokioIo::new(stream),service)
                            .await;
                    }).await;
                });
            }
            Some(_) = connections.join_next() => {},
        }
    }
}

#[cfg(test)]
mod tests;
