use super::*;
#[cfg(test)]
mod tests;
use crate::{
    adapters::kubernetes::provisioning::StorageError,
    application::{Unavailable, Workload, Workloads, lifecycle::now},
    domain::{
        GameInstance,
        lifecycle::{
            Action, Actual, Intent, Operation, Phase, Reject,
            provisioning::{PROVISIONER, Slot},
        },
    },
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InitialStart {
    route_revision: String,
}

#[derive(Debug, PartialEq, Eq)]
enum Error {
    Missing,
    Invalid,
    Forbidden,
    Temporary,
    Conflict,
    Rejected,
}

impl From<StorageError> for Error {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::Conflict => Self::Conflict,
            StorageError::Unavailable => Self::Temporary,
        }
    }
}

impl From<DiscoveryError> for Error {
    fn from(error: DiscoveryError) -> Self {
        match error {
            DiscoveryError::Rejected(_) => Self::Rejected,
            DiscoveryError::Missing => Self::Missing,
            DiscoveryError::Unavailable => Self::Temporary,
        }
    }
}

impl From<Unavailable> for Error {
    fn from(_: Unavailable) -> Self {
        Self::Temporary
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        match self {
            Error::Missing => StatusCode::NOT_FOUND.into_response(),
            Error::Invalid => StatusCode::BAD_REQUEST.into_response(),
            Error::Forbidden => StatusCode::FORBIDDEN.into_response(),
            Error::Temporary => StatusCode::SERVICE_UNAVAILABLE.into_response(),
            Error::Conflict | Error::Rejected => {
                let reason = if self == Error::Conflict {
                    "resource_conflict"
                } else {
                    "route_rejected"
                };
                (StatusCode::CONFLICT, Json(json!({"reason":reason}))).into_response()
            }
        }
    }
}

fn deadline(view: &View) -> Result<i64, Error> {
    view.registration["status"]["deadline"]
        .as_str()
        .and_then(|text| chrono::DateTime::parse_from_rfc3339(text).ok())
        .map(|time| time.timestamp())
        .ok_or(Error::Temporary)
}

fn authorize(
    view: &View,
    actor: &str,
    key: &str,
    action: Action,
    body: &[u8],
) -> Result<(), Error> {
    if !view.registration["metadata"]["deletionTimestamp"].is_null() {
        return Err(Error::Missing);
    }
    let status = &view.registration["status"];
    if actor != PROVISIONER {
        if !body.is_empty() {
            return Err(Error::Forbidden);
        }
        if status["state"] != "succeeded" {
            return Err(Error::Conflict);
        }
        return Ok(());
    }
    if body.iter().copied().find(|b| !b.is_ascii_whitespace()) != Some(b'{') {
        return Err(Error::Invalid);
    }
    let start: InitialStart = serde_json::from_slice(body).map_err(|_| Error::Invalid)?;
    if action != Action::Start || key != view.binding.key() {
        return Err(Error::Forbidden);
    }
    if status["stage"] != "start_server" || start.route_revision != view.binding.route_revision {
        return Err(Error::Rejected);
    }
    Ok(())
}

fn render(operation: &Operation, slot: &Slot, submission: bool) -> Response {
    let mut body = json!(operation);
    if slot
        .initial_operation()
        .is_some_and(|first| first.operation_id == operation.operation_id)
    {
        body["registration_uid"] = json!(slot.binding.registration_uid);
        body["route_revision"] = json!(slot.binding.route_revision);
        if matches!(
            operation.reason.as_deref(),
            Some("startup_timeout" | "retry_exhausted")
        ) {
            body["reason"] = json!("provisioning_timeout");
        }
    }
    let code = if submission && operation.state.active() {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    (code, Json(body)).into_response()
}

impl Dynamic {
    pub(in crate::adapters::control) async fn submit(
        &self,
        id: &str,
        actor: &str,
        key: &str,
        action: Action,
        body: Body,
    ) -> Response {
        let bytes = match to_bytes(body, 512).await {
            Ok(bytes) => bytes,
            Err(_) => return Error::Invalid.into_response(),
        };
        self.submit_checked(id, actor, key, action, &bytes)
            .await
            .unwrap_or_else(IntoResponse::into_response)
    }

    async fn submit_checked(
        &self,
        id: &str,
        actor: &str,
        key: &str,
        action: Action,
        body: &[u8],
    ) -> Result<Response, Error> {
        let _guard = self.commands.lock().await;
        let view = self.inspect(id).await?;
        authorize(&view, actor, key, action, body)?;
        let (existing, cm) = self.kube.load_slot(&view).await?;
        if action == Action::Start && !self.installed(&view.entry).await {
            return Err(Error::Temporary);
        }
        let claim = self.kube.claim(&view).await?;
        let (slot, operation) = match existing {
            None => {
                if actor != PROVISIONER
                    || view.registration["status"]["state"] != "running"
                    || view.workload["spec"]["replicas"] != 0
                {
                    return Err(Error::Conflict);
                }
                if claim.uid.is_some() && !claim.bound {
                    return Err(Error::Temporary);
                }
                let slot =
                    Slot::initial(id, view.binding.clone(), claim.uid, now(), deadline(&view)?)
                        .map_err(|_| Error::Temporary)?;
                let operation = slot.initial_operation().ok_or(Error::Conflict)?.clone();
                (slot, operation)
            }
            Some(mut slot) => {
                if !slot.pin_claim(claim.uid.as_deref()) {
                    return Err(Error::Conflict);
                }
                let first = slot.initial_operation().ok_or(Error::Conflict)?;
                if actor == PROVISIONER {
                    return Ok(render(first, &slot, true));
                }
                if first.state != Phase::Succeeded {
                    return Err(Error::Conflict);
                }
                let operation = slot.lifecycle.submit(actor, key, action, now()).map_err(
                    |error| match error {
                        Reject::Conflict => Error::Conflict,
                        Reject::Capacity => Error::Temporary,
                    },
                )?;
                (slot, operation)
            }
        };
        self.kube.save_slot(&view, &slot, cm).await?;
        Ok(render(&operation, &slot, true))
    }

    pub(in crate::adapters::control) async fn lookup(
        &self,
        id: &str,
        actor: &str,
        operation_id: &str,
    ) -> Response {
        let result = async {
            let view = self.inspect(id).await?;
            let (slot, _) = self.kube.load_slot(&view).await?;
            let mut slot = slot.ok_or(Error::Missing)?;
            slot.lifecycle.expire(now());
            let operation = slot
                .lifecycle
                .lookup(actor, operation_id)
                .ok_or(Error::Missing)?;
            Ok::<_, Error>(render(operation, &slot, false))
        };
        result.await.unwrap_or_else(IntoResponse::into_response)
    }

    pub(super) async fn ready_claim(
        &self,
        view: &View,
        game: &GameInstance,
    ) -> Result<String, StatusCode> {
        let unavailable = StatusCode::SERVICE_UNAVAILABLE;
        let (slot, _) = self.kube.load_slot(view).await.map_err(|_| unavailable)?;
        let uid = slot.and_then(|state| state.pvc_uid).ok_or(unavailable)?;
        let claim = self.kube.claim(view).await.map_err(|_| unavailable)?;
        if !claim.bound
            || claim.uid.as_ref() != Some(&uid)
            || !self
                .kube
                .mounted(view, game)
                .await
                .map_err(|_| unavailable)?
        {
            return Err(unavailable);
        }
        Ok(uid)
    }

    pub(in crate::adapters::control) async fn reconcile(&self, checker: &impl Health) {
        let Ok(inventory) = self.kube.inventory(&self.registry).await else {
            return;
        };
        for (id, slot) in self.approved.assignments(&inventory) {
            let Ok(view) = self
                .kube
                .route_view(&self.registry, &self.approved, id, Some(slot))
                .await
            else {
                continue;
            };
            if view.registration["status"]["stage"] != "start_server" {
                continue;
            }
            if self.tick(&view, checker).await.is_err() {
                eprintln!("astro-router: retrying lifecycle from persisted state for {id}");
            }
        }
    }

    async fn tick(&self, view: &View, checker: &impl Health) -> Result<(), Error> {
        let (Some(mut slot), cm) = self.kube.load_slot(view).await? else {
            return Ok(());
        };
        let Some(active) = slot.lifecycle.active() else {
            return Ok(());
        };
        let action = active.action;
        let previous = slot.clone();
        if slot.lifecycle.intent == Intent::Maintenance {
            slot.lifecycle.interrupt(now());
            return Ok(self.kube.save_slot(view, &slot, cm).await?);
        }
        let actual = match self.observe(view, &mut slot, checker, action).await {
            Ok(actual) => actual,
            Err(Error::Conflict) => {
                slot.fail("resource_conflict", now());
                return Ok(self.kube.save_slot(view, &slot, cm).await?);
            }
            Err(error) => return Err(error),
        };
        let _guard = self.commands.lock().await;
        let fresh = self.inspect(&view.server.server_id).await?;
        if fresh.entry != view.entry || fresh.binding != view.binding {
            return Err(Error::Temporary);
        }
        let actual = if action == Action::Start && !self.installed(&fresh.entry).await {
            Actual::Unready
        } else {
            actual
        };
        let scale = slot.lifecycle.advance(action, actual, now());
        if slot != previous {
            self.kube.save_slot(&fresh, &slot, cm).await?;
        }
        if let Some(action) = scale {
            self.scale(&fresh, &slot, action).await?;
        }
        Ok(())
    }

    async fn observe(
        &self,
        view: &View,
        slot: &mut Slot,
        checker: &impl Health,
        action: Action,
    ) -> Result<Actual, Error> {
        let claim = self.kube.claim(view).await?;
        if !slot.pin_claim(claim.uid.as_deref()) {
            return Err(Error::Conflict);
        }
        if action == Action::Stop {
            return Ok(match self.kube.read(&view.server).await? {
                Workload::Stopped => Actual::Stopped,
                Workload::Stopping => Actual::Stopping,
                _ => Actual::Unready,
            });
        }
        let status = read_status(&view.server, &self.kube, checker).await?;
        if let Some(game) = status.ready_instance {
            let latest = self.kube.claim(view).await?;
            if !slot.pin_claim(latest.uid.as_deref()) {
                return Err(Error::Conflict);
            }
            if latest.bound && self.kube.mounted(view, &game).await? {
                return Ok(Actual::Ready);
            }
            return Ok(Actual::Unready);
        }
        Ok(match status.observed_state {
            "stopped" if claim.uid.is_none() || claim.bound => Actual::Stopped,
            "starting" => Actual::Starting,
            "stopping" => Actual::Stopping,
            _ => Actual::Unready,
        })
    }

    async fn scale(&self, view: &View, slot: &Slot, action: Action) -> Result<(), Error> {
        let latest = self.inspect(&view.server.server_id).await?;
        if view.entry != latest.entry || view.binding != latest.binding {
            return Err(Error::Temporary);
        }
        if action == Action::Start {
            let claim = self.kube.claim(&latest).await?;
            if claim.uid != slot.pvc_uid || claim.uid.is_some() && !claim.bound {
                return Err(Error::Conflict);
            }
            if latest.registration["status"]["state"] != "succeeded" && now() >= deadline(&latest)?
            {
                return Err(Error::Temporary);
            }
            if !self.installed(&latest.entry).await {
                return Err(Error::Temporary);
            }
        }
        Ok(self.kube.scale_slot(&latest, action).await?)
    }
}
