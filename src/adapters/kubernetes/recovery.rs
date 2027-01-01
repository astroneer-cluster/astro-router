mod volume;

use super::{API, Kubernetes, Server, Unavailable, set_url, token, version};
use crate::{
    adapters::credential,
    application::lifecycle::{Platform, now},
    domain::{
        GameInstance,
        election::REQUEST_TIMEOUT,
        lifecycle::{
            State,
            recovery::{History, ROUTE_TTL_MS, Route, Snapshot, Volume, Writer},
        },
        registry::Registry,
    },
};
use reqwest::{Certificate, Client, Identity, StatusCode, Url, redirect};
use std::env;
use volume::World;

#[derive(Clone)]
pub(super) struct Provider {
    client: Client,
    origin: Url,
}

impl Provider {
    fn endpoint(&self, server: &Server) -> Url {
        let mut url = self.origin.clone();
        url.set_path(&format!("/v1/recovery/{}", server.server_id));
        url
    }

    async fn read(&self, server: &Server) -> Result<Snapshot, Unavailable> {
        let mut response = self
            .client
            .get(self.endpoint(server))
            .send()
            .await
            .map_err(|_| Unavailable)?;
        if response.status() != StatusCode::OK {
            return Err(Unavailable);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| Unavailable)? {
            if chunk.len() > 32 * 1024 - bytes.len() {
                return Err(Unavailable);
            }
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&bytes).map_err(|_| Unavailable)
    }

    async fn exclude(
        &self,
        server: &Server,
        history: &History,
        target: &Writer,
    ) -> Result<(), Unavailable> {
        let request = serde_json::json!({
            "attempt": history.attempt, "target": target, "expected_generation": history.generation()
        });
        let response = self
            .client
            .put(self.endpoint(server))
            .header("content-type", "application/json")
            .body(request.to_string())
            .send()
            .await
            .map_err(|_| Unavailable)?;
        // Only a subsequent authenticated read can establish the outcome.
        (response.status() == StatusCode::OK)
            .then_some(())
            .ok_or(Unavailable)
    }
}

impl Kubernetes {
    pub fn configure_provider(&mut self, registry: &Registry) -> Result<(), String> {
        let authority = env::var("ROUTER_RECOVERY_AUTHORITY")
            .map_err(|_| "missing ROUTER_RECOVERY_AUTHORITY")?;
        if registry
            .servers()
            .any(|s| s.recovery.as_ref().is_none_or(|p| p.authority != authority))
        {
            return Err("recovery authority must match the protected registry".into());
        }
        let origin = env::var("ROUTER_RECOVERY_URL")
            .ok()
            .and_then(|v| Url::parse(&v).ok())
            .filter(|u| {
                u.scheme() == "https"
                    && u.host().is_some()
                    && u.username().is_empty()
                    && u.password().is_none()
                    && u.path() == "/"
                    && u.query().is_none()
                    && u.fragment().is_none()
            })
            .ok_or("ROUTER_RECOVERY_URL must be an HTTPS origin")?;
        let roots = Certificate::from_pem_bundle(&credential("ROUTER_RECOVERY_SERVER_CA_FILE")?)
            .ok()
            .filter(|r| !r.is_empty())
            .ok_or("invalid recovery CA")?;
        let mut pem = credential("ROUTER_RECOVERY_CLIENT_CERT_FILE")?;
        pem.push(b'\n');
        pem.extend(credential("ROUTER_RECOVERY_CLIENT_KEY_FILE")?);
        let client = Client::builder()
            .tls_certs_only(roots)
            .identity(Identity::from_pem(&pem).map_err(|_| "invalid recovery identity")?)
            .https_only(true)
            .no_proxy()
            .redirect(redirect::Policy::none())
            .timeout(REQUEST_TIMEOUT)
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| "invalid recovery client")?;
        self.provider = Some(Provider { client, origin });
        Ok(())
    }

    async fn current(&self, server: &Server) -> Result<(Snapshot, World), Unavailable> {
        let provider = self.provider.as_ref().ok_or(Unavailable)?;
        let token = token().await?;
        let (snapshot, world) =
            tokio::try_join!(provider.read(server), self.world(server, &token))?;
        self.check_leader(&token).await?;
        if !snapshot.fresh(server.recovery.as_ref().ok_or(Unavailable)?, now()) {
            return Err(Unavailable);
        }
        Ok((snapshot, world))
    }

    pub(super) async fn prepare_writer(
        &self,
        server: &Server,
        state: &mut State,
    ) -> Result<(), Unavailable> {
        let (snapshot, world) = self.current(server).await?;
        let Some(history) = &mut state.recovery else {
            let mount = snapshot.mount.ok_or(Unavailable)?;
            if snapshot.evidence.is_some()
                || world.game.is_none()
                || world.writer != mount.writer
                || world.volume != mount.volume
            {
                return Err(Unavailable);
            }
            state.recovery = Some(History::enroll(server, mount).ok_or(Unavailable)?);
            return Ok(());
        };
        if !snapshot.accepted(history, now()) || world.volume != history.attempt.volume {
            return Err(Unavailable);
        }
        if snapshot.grant() != history.admitted.as_ref() {
            // A prior leader may have lost a successful PUT response. Record
            // even an unmounted target before considering another generation.
            history.admitted = snapshot.grant().cloned();
            return Ok(());
        }
        if !history.replacement(&world.writer) {
            return Ok(());
        }
        // Only authorize a scheduled Pod before the game has started. A
        // running unapproved replacement indicates an interlock failure.
        if world.game.is_some() {
            return Err(Unavailable);
        }
        let token = token().await?;
        let confirmed = self.world(server, &token).await?;
        let (latest, _) = self.load(server).await?;
        if latest.intent != state.intent
            || latest.active() != state.active()
            || latest.recovery != state.recovery
            || !latest.permits_recovery(now())
        {
            return Err(Unavailable);
        }
        let history = latest.recovery.as_ref().ok_or(Unavailable)?;
        self.check_leader(&token).await?;
        if confirmed.game.is_some()
            || confirmed.writer != world.writer
            || confirmed.volume != world.volume
            || !snapshot.accepted(history, now())
            || !latest.permits_recovery(now())
        {
            return Err(Unavailable);
        }
        self.provider
            .as_ref()
            .ok_or(Unavailable)?
            .exclude(server, history, &confirmed.writer)
            .await
    }

    pub(super) async fn current_mount(
        &self,
        server: &Server,
        history: &History,
    ) -> Result<(Snapshot, World), Unavailable> {
        let (snapshot, world) = self.current(server).await?;
        let mount = snapshot.mount.as_ref().ok_or(Unavailable)?;
        if !snapshot.accepted(history, now())
            || snapshot.grant() != history.admitted.as_ref()
            || world.volume != mount.volume
            || world.writer != mount.writer
            || !history.mounted(mount, world.game.as_ref().ok_or(Unavailable)?)
        {
            return Err(Unavailable);
        }
        Ok((snapshot, world))
    }

    pub async fn recovery_route(&self, server: &Server) -> Result<Route, Unavailable> {
        let (state, _) = self.load(server).await?;
        let history = state.recovery.as_ref().ok_or(Unavailable)?;
        let (snapshot, world) = self.current_mount(server, history).await?;
        let (latest, _) = self.load(server).await?;
        let now = now();
        if !latest.permits_recovery(now) || state != latest || !snapshot.accepted(history, now) {
            return Err(Unavailable);
        }
        let remaining = i64::from(history.policy.max_age_seconds) - (now - snapshot.observed_at);
        if remaining < 1 {
            return Err(Unavailable);
        }
        Ok(Route {
            server_id: server.server_id.clone(),
            authority: history.policy.authority.clone(),
            endpoint: server.endpoint,
            listener_port: server.listener_port,
            game_service_port: server.game_service_port,
            pod_uid: world.writer.pod_uid,
            ip: world.ip.ok_or(Unavailable)?,
            generation: history.generation(),
            ttl_ms: ROUTE_TTL_MS.min(remaining as u64 * 1000),
        })
    }
}
