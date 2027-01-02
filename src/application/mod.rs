pub mod acl;
pub mod lifecycle;

use crate::domain::{
    CheckerStatus, GameInstance, Observation,
    registry::{Policy, Server},
};
use serde::Serialize;

pub enum Workload {
    Stopped,
    Stopping,
    Starting,
    Running(GameInstance),
}

#[derive(Debug)]
pub struct Unavailable;

pub trait Workloads: Send + Sync {
    fn read(&self, server: &Server) -> impl Future<Output = Result<Workload, Unavailable>> + Send;
}

pub trait Health: Send + Sync {
    fn status(
        &self,
        game: &GameInstance,
    ) -> impl Future<Output = Result<CheckerStatus, &'static str>> + Send;
}

#[derive(Serialize)]
pub struct ServerStatus<'a> {
    server_id: &'a str,
    policy: Policy,
    desired_state: &'static str,
    pub(crate) observed_state: &'static str,
    reason: &'static str,
    checked_at: Option<String>,
    #[serde(skip)]
    pub(crate) ready_instance: Option<GameInstance>,
}

pub async fn read_status<'a>(
    server: &'a Server,
    workloads: &impl Workloads,
    checker: &impl Health,
) -> Result<ServerStatus<'a>, Unavailable> {
    if server.recovery.is_some() {
        return Err(Unavailable);
    }
    probe(server, workloads, checker, workloads.read(server).await?).await
}

async fn probe<'a>(
    server: &'a Server,
    workloads: &impl Workloads,
    checker: &impl Health,
    mut workload: Workload,
) -> Result<ServerStatus<'a>, Unavailable> {
    let result = |desired_state, observed_state, reason, checked_at| ServerStatus {
        server_id: &server.server_id,
        policy: server.policy,
        desired_state,
        observed_state,
        reason,
        checked_at,
        ready_instance: None,
    };
    let mut sample = None;
    if let Workload::Running(game) = &workload {
        let mut response = checker.status(game).await;
        let received = std::time::Instant::now();
        let latest = workloads.read(server).await?;
        if matches!(&latest, Workload::Running(current) if current == game) {
            if let Ok(status) = &mut response {
                status.account_for_delay(received.elapsed());
            }
            sample = Some(response);
        }
        workload = latest;
    }
    let instance = match workload {
        Workload::Stopped => return Ok(result("stopped", "stopped", "scaled_down", None)),
        Workload::Stopping => return Ok(result("stopped", "stopping", "terminating", None)),
        Workload::Starting => return Ok(result("running", "starting", "waiting_for_game", None)),
        Workload::Running(instance) => instance,
    };
    let status = match sample {
        None => return Ok(result("running", "starting", "instance_changed", None)),
        Some(Err(_)) => return Ok(result("running", "unknown", "checker_unavailable", None)),
        Some(Ok(status)) => status,
    };
    let (state, reason) = match status.observation(&instance) {
        Observation::Mismatch => return Ok(result("running", "unknown", "checker_mismatch", None)),
        Observation::Waiting => ("starting", "waiting_for_sample"),
        Observation::Stale => ("unknown", "stale_sample"),
        Observation::Loading => ("starting", "world_loading"),
        Observation::Unhealthy => ("degraded", "unhealthy"),
        Observation::Ready => ("ready", "ready"),
    };
    let mut response = result("running", state, reason, status.checked_at());
    if state == "ready" {
        response.ready_instance = Some(instance);
    }
    Ok(response)
}

#[cfg(test)]
mod tests;
