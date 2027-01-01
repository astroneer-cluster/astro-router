mod volume;

use super::{API, Kubernetes, Server, Unavailable, set_url, token, version};
use crate::{
    adapters::{RecoveryProfile, credential},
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
    pub(super) profile: RecoveryProfile,
}

fn can_propose(profile: RecoveryProfile, history: &History, snapshot: &Snapshot, at: i64) -> bool {
    match profile {
        RecoveryProfile::Lab => {
            snapshot.accepted(history, at) && snapshot.grant() == history.admitted.as_ref()
        }
        // The external VM fence withdraws the first mount before the
        // scheduled standby can be authorized. This permits a CAS request
        // only. Readiness and forwarding still require a verified mount.
        RecoveryProfile::LonghornQemu => {
            snapshot.fresh(&history.policy, at)
                && history.attempt.previous_generation == 1
                && history.admitted.is_none()
                && snapshot.evidence.is_none()
                && snapshot.mount.is_none()
        }
    }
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
    pub fn configure_provider(
        &mut self,
        registry: &Registry,
        profile: RecoveryProfile,
    ) -> Result<(), String> {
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
        if profile == RecoveryProfile::LonghornQemu {
            // Reconnect through the Kubernetes Service instead of retrying
            // another pooled connection to the failed API server.
            self.fresh_client = Some(
                Self::api_client()?
                    .pool_max_idle_per_host(0)
                    .build()
                    .map_err(|_| "invalid Lease retry client")?,
            );
        }
        self.provider = Some(Provider {
            client,
            origin,
            profile,
        });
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
        if world.volume != history.attempt.volume {
            return Err(Unavailable);
        }
        if snapshot.grant() != history.admitted.as_ref() && snapshot.accepted(history, now()) {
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
        let provider = self.provider.as_ref().ok_or(Unavailable)?;
        if world.game.is_some() || !can_propose(provider.profile, history, &snapshot, now()) {
            return Err(Unavailable);
        }
        let (fresh, confirmed) = self.current(server).await?;
        let (latest, _) = self.load(server).await?;
        if latest.intent != state.intent
            || latest.active() != state.active()
            || latest.recovery != state.recovery
            || !latest.permits_recovery(now())
        {
            return Err(Unavailable);
        }
        let history = latest.recovery.as_ref().ok_or(Unavailable)?;
        self.check_leader(&token().await?).await?;
        if confirmed.game.is_some()
            || confirmed.writer != world.writer
            || confirmed.volume != world.volume
            || fresh.observed_at < snapshot.observed_at
            || !can_propose(provider.profile, history, &fresh, now())
            || !latest.permits_recovery(now())
        {
            return Err(Unavailable);
        }
        provider.exclude(server, history, &confirmed.writer).await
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn quarantined_first_writer_can_only_trigger_a_longhorn_proposal() {
        let mut history: History = serde_json::from_value(json!({
            "policy":{"authority":"fence","max_age_seconds":15},
            "attempt":{
                "id":"aaaabbbb-1111-4444-bbbb-888888888888","server_id":"factory",
                "previous":{"node_name":"first","node_uid":"a","pod_uid":"old"},
                "volume":{"statefulset_uid":"set","pvc_uid":"claim","pv_uid":"pv",
                    "driver":"driver.longhorn.io","handle":"world"},
                "previous_generation":1
            }
        }))
        .unwrap();
        assert!(history.valid_for("factory"));
        let empty: Snapshot = serde_json::from_value(json!({
            "observed_at":100,"evidence":null,"mount":null
        }))
        .unwrap();
        let profile = RecoveryProfile::LonghornQemu;
        assert!(can_propose(profile, &history, &empty, 100));
        assert!(!empty.accepted(&history, 100));
        assert!(!can_propose(RecoveryProfile::Lab, &history, &empty, 100));
        assert!(!can_propose(profile, &history, &empty, 116));
        assert!(!can_propose(profile, &history, &empty, 99));
        let initial: Snapshot = serde_json::from_value(json!({
            "observed_at":100,"evidence":null,
            "mount":{"generation":1,"volume":history.attempt.volume,
                     "writer":history.attempt.previous}
        }))
        .unwrap();
        assert!(initial.accepted(&history, 100));
        assert!(!can_propose(profile, &history, &initial, 100));
        let target = Writer {
            node_name: "second".into(),
            node_uid: "b".into(),
            pod_uid: "new".into(),
        };
        assert!(history.replacement(&target));
        assert!(!history.replacement(&history.attempt.previous));
        history.admitted = Some(
            serde_json::from_value(json!({
                "generation":2,"target":target,"effective_at":100
            }))
            .unwrap(),
        );
        assert!(!can_propose(profile, &history, &empty, 100));
    }
}
