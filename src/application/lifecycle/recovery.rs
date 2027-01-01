use super::{
    Health, History, Platform, Server, ServerStatus, Snapshot, State, Unavailable, Workload, now,
};
use crate::application::probe;

fn binding<'a>(server: &Server, state: &'a State) -> Result<&'a History, Unavailable> {
    let history = state.recovery.as_ref().ok_or(Unavailable)?;
    if !state.permits_recovery(now())
        || !history.valid_for(&server.server_id)
        || Some(&history.policy) != server.recovery.as_ref()
    {
        return Err(Unavailable);
    }
    Ok(history)
}

async fn recheck(
    platform: &impl Platform,
    server: &Server,
    state: &State,
    probed: Option<&crate::domain::GameInstance>,
) -> Result<Snapshot, Unavailable> {
    // Fetch the decision first. A stop or maintenance edit during the
    // authority read must win, and the read itself can outlive the proof.
    let snapshot = platform
        .recovery(server, binding(server, state)?, probed)
        .await?;
    let (latest, _) = platform.load(server).await?;
    let history = binding(server, &latest)?;
    if latest.intent != state.intent
        || latest.active() != state.active()
        || latest.recovery != state.recovery
    {
        return Err(Unavailable);
    }
    if !snapshot.accepted(history, now()) || history.admitted.as_ref() != snapshot.grant() {
        return Err(Unavailable);
    }
    Ok(snapshot)
}

pub(super) async fn observe<'a>(
    platform: &impl Platform,
    server: &'a Server,
    checker: &impl Health,
    state: &mut State,
) -> Result<ServerStatus<'a>, Unavailable> {
    let history = binding(server, state)?;
    let before = platform.recovery(server, history, None).await?;
    if !before.accepted(history, now()) {
        return Err(Unavailable);
    }
    if history.admitted.as_ref() != before.grant() {
        // Checkpoint even a possibly admitted writer before allowing any
        // side effect. A new holder must re-read evidence on its next tick.
        state.recovery.as_mut().ok_or(Unavailable)?.admitted = before.grant().cloned();
        return Err(Unavailable);
    }

    let workload = platform.read(server).await?;
    match (&workload, &before.mount) {
        (Workload::Stopped, None) => {}
        (Workload::Running(game), Some(mount)) if history.mounted(mount, game) => {}
        _ => return Err(Unavailable),
    }
    let status = probe(server, platform, checker, workload).await?;
    let after = recheck(platform, server, state, status.ready_instance.as_ref()).await?;
    if before.mount != after.mount
        || after.observed_at < before.observed_at
        || (status.observed_state == "stopped") != after.mount.is_none()
    {
        return Err(Unavailable);
    }
    Ok(status)
}

pub(super) async fn start(
    platform: &impl Platform,
    server: &Server,
    state: &State,
) -> Result<(), Unavailable> {
    if !matches!(platform.read(server).await?, Workload::Stopped)
        || recheck(platform, server, state, None)
            .await?
            .mount
            .is_some()
    {
        return Err(Unavailable);
    }
    platform
        .start_replacement(server, binding(server, state)?)
        .await
}
