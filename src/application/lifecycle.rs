use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::Mutex;

use super::{Health, Unavailable, Workload, Workloads, read_status};
use crate::domain::{
    lifecycle::{Action, Actual, Intent, Operation, Reject, State},
    registry::Server,
};

pub trait Platform: Workloads {
    type Version: Send;
    fn load(
        &self,
        server: &Server,
    ) -> impl Future<Output = Result<(State, Self::Version), Unavailable>> + Send;
    fn save(
        &self,
        server: &Server,
        state: &State,
        version: Self::Version,
    ) -> impl Future<Output = Result<(), Unavailable>> + Send;
    fn scale(
        &self,
        server: &Server,
        action: Action,
    ) -> impl Future<Output = Result<(), Unavailable>> + Send;
}

pub(crate) fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

#[derive(Debug)]
pub enum SubmissionError {
    Conflict,
    Unavailable,
}

/// One lock per registration orders a scale request with respect to new intent.
#[derive(Default)]
pub struct Lifecycle(Mutex<()>);

impl Lifecycle {
    pub async fn submit(
        &self,
        platform: &impl Platform,
        server: &Server,
        actor: &str,
        key: &str,
        action: Action,
    ) -> Result<Operation, SubmissionError> {
        let _guard = self.0.lock().await;
        let (mut state, version) = platform
            .load(server)
            .await
            .map_err(|_| SubmissionError::Unavailable)?;
        let initial = state.clone();
        let operation = state
            .submit(actor, key, action, now())
            .map_err(|err| match err {
                Reject::Conflict => SubmissionError::Conflict,
                Reject::Capacity => SubmissionError::Unavailable,
            })?;
        if initial != state {
            platform
                .save(server, &state, version)
                .await
                .map_err(|_| SubmissionError::Unavailable)?;
        }
        Ok(operation)
    }

    pub async fn lookup(
        &self,
        platform: &impl Platform,
        server: &Server,
        actor: &str,
        id: &str,
    ) -> Result<Option<Operation>, Unavailable> {
        let (mut state, _) = platform.load(server).await?;
        state.expire(now());
        Ok(state.lookup(actor, id).cloned())
    }

    pub async fn reconcile(
        &self,
        platform: &impl Platform,
        server: &Server,
        checker: &impl Health,
    ) -> Result<(), Unavailable> {
        let (mut state, version) = platform.load(server).await?;
        let initial = state.clone();
        state.expire(now());
        let mut scale = None;
        if state.intent == Intent::Maintenance {
            state.interrupt(now());
        } else if let Some(action) = state.target(server.policy) {
            let actual = observe(platform, server, checker, action)
                .await
                .unwrap_or(Actual::Unavailable);
            scale = state.advance(action, actual, now());
        }
        // The observation may have raced a new request. A stale resourceVersion
        // aborts this tick before it can change the workload.
        if state != initial {
            let _guard = self.0.lock().await;
            platform.save(server, &state, version).await?;
            if let Some(action) = scale {
                platform.scale(server, action).await?;
            }
        }
        Ok(())
    }
}

async fn observe(
    platform: &impl Platform,
    server: &Server,
    checker: &impl Health,
    action: Action,
) -> Result<Actual, Unavailable> {
    if action == Action::Stop {
        return Ok(match platform.read(server).await? {
            Workload::Stopped => Actual::Stopped,
            Workload::Stopping => Actual::Stopping,
            Workload::Starting | Workload::Running(_) => Actual::Unready,
        });
    }
    let status = read_status(server, platform, checker).await?;
    Ok(match status.observed_state {
        "stopped" => Actual::Stopped,
        "stopping" => Actual::Stopping,
        "starting" => Actual::Starting,
        "ready" => Actual::Ready,
        _ => Actual::Unready,
    })
}

#[cfg(test)]
mod tests;
