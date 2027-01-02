use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::Mutex;

use super::{Health, ServerStatus, Unavailable, Workload, Workloads, read_status};
use crate::domain::{
    GameInstance,
    lifecycle::{
        Action, Actual, Intent, Operation, Reject, State,
        recovery::{History, Snapshot},
    },
    registry::Server,
};

mod recovery;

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

    fn unchanged_writer(
        &self,
        _server: &Server,
        _uid: &str,
    ) -> impl Future<Output = Result<bool, Unavailable>> + Send {
        std::future::ready(Ok(false))
    }

    // Only reconciliation may checkpoint a first writer or request exclusion.
    fn prepare_recovery(
        &self,
        _server: &Server,
        _state: &mut State,
    ) -> impl Future<Output = Result<(), Unavailable>> + Send {
        std::future::ready(Ok(()))
    }

    fn recovery(
        &self,
        _server: &Server,
        _history: &History,
        _probed: Option<&GameInstance>,
    ) -> impl Future<Output = Result<Snapshot, Unavailable>> + Send {
        std::future::ready(Err(Unavailable))
    }

    // The provider must enforce the current generation and leadership at
    // attachment and write enablement even if this request times out.
    fn start_replacement(
        &self,
        _server: &Server,
        _history: &History,
    ) -> impl Future<Output = Result<(), Unavailable>> + Send {
        std::future::ready(Err(Unavailable))
    }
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
    pub async fn status<'a>(
        platform: &impl Platform,
        server: &'a Server,
        checker: &impl Health,
    ) -> Result<ServerStatus<'a>, Unavailable> {
        if server.recovery.is_none() {
            return read_status(server, platform, checker).await;
        }
        let (mut state, _) = platform.load(server).await?;
        recovery::observe(platform, server, checker, &mut state).await
    }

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
        let mut ready_guard = None;
        if state.intent == Intent::Maintenance {
            state.interrupt(now());
        } else if let Some(action) = state.target(server.policy) {
            let mut actual = if action == Action::Start && server.recovery.is_some() {
                if state == initial
                    && let Some(uid) = state.idle_writer_uid()
                    && platform.unchanged_writer(server, uid).await?
                {
                    return Ok(());
                }
                // A hold must respect the deadline without spending scale attempts.
                let prepared = {
                    let _guard = self.0.lock().await;
                    state.permits_recovery(now())
                        && platform.prepare_recovery(server, &mut state).await.is_ok()
                };
                if prepared && initial.recovery == state.recovery {
                    recovery::observe(platform, server, checker, &mut state)
                        .await
                        .map(actual)
                        .unwrap_or(Actual::Unready)
                } else {
                    Actual::Unready
                }
            } else {
                observe(platform, server, checker, action)
                    .await
                    .unwrap_or(Actual::Unavailable)
            };
            if actual == Actual::Ready && state.active().is_some() {
                // A replay can hold the lock without changing resourceVersion.
                // Never carry a ready sample across that wait.
                ready_guard = self.0.try_lock().ok();
                if ready_guard.is_none() {
                    actual = Actual::Unready;
                }
            }
            scale = state.advance(action, actual, now());
        }
        // The observation may have raced a new request. A stale resourceVersion
        // aborts this tick before it can change the workload.
        if state != initial {
            let _guard = match ready_guard {
                Some(guard) => guard,
                None => self.0.lock().await,
            };
            platform.save(server, &state, version).await?;
            if let Some(action) = scale {
                if action == Action::Start && server.recovery.is_some() {
                    recovery::start(platform, server, &state).await?;
                } else {
                    platform.scale(server, action).await?;
                }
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
    read_status(server, platform, checker).await.map(actual)
}

fn actual(status: ServerStatus<'_>) -> Actual {
    match status.observed_state {
        "stopped" => Actual::Stopped,
        "stopping" => Actual::Stopping,
        "starting" => Actual::Starting,
        "ready" => Actual::Ready,
        _ => Actual::Unready,
    }
}

#[cfg(test)]
mod tests;
