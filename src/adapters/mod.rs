pub mod compose;
pub mod control;
pub mod kubernetes;
pub mod relay;

use std::{env, fs, time::Duration};

use reqwest::{Certificate, Client, Identity, StatusCode, redirect::Policy};

use crate::{
    application::Health,
    domain::{CheckerStatus, GameInstance, registry::Registry, reservations::Inventory},
};

const MAX_STATUS_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RecoveryProfile {
    Lab,
    LonghornQemu,
}

impl RecoveryProfile {
    fn configured() -> Result<Option<Self>, String> {
        let enabled = control::enabled("ROUTER_RECOVERY_ENABLED")?;
        let profile = env::var("ROUTER_RECOVERY_PROFILE");
        match profile.as_deref() {
            Err(env::VarError::NotPresent) => Ok(enabled.then_some(Self::Lab)),
            Ok("lab") if enabled => Ok(Some(Self::Lab)),
            Ok("longhorn-qemu") if enabled => Ok(Some(Self::LonghornQemu)),
            _ => Err(
                "ROUTER_RECOVERY_PROFILE requires recovery enabled and lab or longhorn-qemu".into(),
            ),
        }
    }
}

fn registered_servers() -> Result<Registry, String> {
    let registry = credential("ROUTER_REGISTRY_FILE")?;
    Registry::parse(std::str::from_utf8(&registry).map_err(|_| "invalid registry encoding")?)
        .map_err(Into::into)
}

pub fn check_route(server_id: &str, uid: &str, revision: &str) -> Result<String, String> {
    let registry = registered_servers()?;
    let reservations = credential("ROUTER_RESERVATIONS_FILE")?;
    let inventory = Inventory::parse(&reservations, &registry)?;
    let candidate = inventory.candidate(server_id, uid, revision)?;
    serde_json::to_string(&candidate).map_err(|_| "cannot serialize route candidate".into())
}

pub struct CheckerClient {
    client: Client,
}

impl CheckerClient {
    pub fn from_env() -> Result<Self, String> {
        let ca = credential("ROUTER_CHECKER_SERVER_CA_FILE")?;
        let roots =
            Certificate::from_pem_bundle(&ca).map_err(|_| "invalid checker CA certificate")?;
        if roots.is_empty() {
            return Err("missing checker CA certificate".into());
        }
        let mut pem = credential("ROUTER_CHECKER_CLIENT_CERT_FILE")?;
        pem.push(b'\n');
        pem.extend(credential("ROUTER_CHECKER_CLIENT_KEY_FILE")?);
        let identity = Identity::from_pem(&pem)
            .map_err(|_| "invalid router client certificate or private key")?;

        let client = Client::builder()
            .tls_certs_only(roots)
            .identity(identity)
            .https_only(true)
            .no_proxy()
            .redirect(Policy::none())
            .timeout(Duration::from_secs(3))
            .build()
            .map_err(|_| "invalid checker TLS configuration")?;
        Ok(Self { client })
    }
}

impl Health for CheckerClient {
    async fn status(&self, game: &GameInstance) -> Result<CheckerStatus, &'static str> {
        let url = format!(
            "https://{}-checker.astro-servers.svc:8443/status",
            game.server_id()
        );
        checker_response(self.client.get(url)).await
    }
}

async fn checker_response<T: serde::de::DeserializeOwned>(
    request: reqwest::RequestBuilder,
) -> Result<T, &'static str> {
    let mut response = request.send().await.map_err(|_| "checker request failed")?;
    if response.status() != StatusCode::OK {
        return Err("checker did not return HTTP 200");
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| "incomplete checker status")?
    {
        if chunk.len() > MAX_STATUS_BYTES - body.len() {
            return Err("checker status exceeds the size limit");
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| "invalid checker status")
}

fn credential(variable: &str) -> Result<Vec<u8>, String> {
    let path = env::var_os(variable).ok_or_else(|| format!("{variable} is required"))?;
    fs::read(path).map_err(|_| format!("cannot read {variable}"))
}
