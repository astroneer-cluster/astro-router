use super::{
    Body, Control, Health, IntoResponse, Json, Method, Platform, Request, Response, StatusCode,
};
use crate::{
    application::lifecycle::SubmissionError,
    domain::lifecycle::{Action, valid_actor, valid_operation_id},
    domain::traffic::Scope,
};
use axum::http::HeaderMap;

pub(super) fn single<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

impl<W: Platform, C: Health> Control<W, C> {
    pub(super) async fn operation(
        &self,
        request: Request<axum::body::Body>,
    ) -> Result<Response, StatusCode> {
        let (request, body) = request.into_parts();
        let headers = &request.headers;
        let actor = single(headers, "x-astro-actor")
            .filter(|id| valid_actor(id))
            .ok_or(StatusCode::FORBIDDEN)?;
        let permission = single(headers, "x-astro-permission")
            .filter(|v| matches!(*v, "view" | "operate"))
            .ok_or(StatusCode::FORBIDDEN)?;
        let target = single(headers, "x-astro-server-id").ok_or(StatusCode::FORBIDDEN)?;
        let registered = self.registry.get(target).zip(self.lifecycle.get(target));

        let path = request.uri.path();
        if let Some(operation_id) = path.strip_prefix("/operations/") {
            if !valid_operation_id(operation_id) {
                return Err(StatusCode::NOT_FOUND);
            }
            if request.method != Method::GET {
                return Err(StatusCode::METHOD_NOT_ALLOWED);
            }
            let Some((server, worker)) = registered else {
                return Ok(self
                    .dynamic
                    .as_ref()
                    .ok_or(StatusCode::NOT_FOUND)?
                    .lookup(target, actor, operation_id)
                    .await);
            };
            let operation = worker
                .lookup(&self.workloads, server, actor, operation_id)
                .await
                .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
                .ok_or(StatusCode::NOT_FOUND)?;
            return Ok(Json(operation).into_response());
        }

        let (id, verb) = path
            .strip_prefix("/servers/")
            .and_then(|s| s.split_once('/'))
            .ok_or(StatusCode::NOT_FOUND)?;
        if id != target {
            return Err(StatusCode::NOT_FOUND);
        }
        if verb == "relay" {
            let reports = self.reports.as_ref().ok_or(StatusCode::NOT_FOUND)?;
            if request.method != Method::GET {
                return Err(StatusCode::METHOD_NOT_ALLOWED);
            }
            if request.uri.query().is_some() || !body.is_end_stream() {
                return Err(StatusCode::BAD_REQUEST);
            }
            let entry;
            let scope = if let Some(server) = self.registry.get(id) {
                Scope::Static(id, server.listener_port)
            } else {
                entry = self
                    .dynamic
                    .as_ref()
                    .ok_or(StatusCode::NOT_FOUND)?
                    .installed_entry(id)
                    .await?;
                Scope::Dynamic(&entry)
            };
            let reports = reports.lock().await;
            let relays = reports.samples(scope, std::time::Instant::now());
            if relays.is_empty() {
                return Err(StatusCode::SERVICE_UNAVAILABLE);
            }
            return Ok(Json(serde_json::json!({"server_id":id, "relays":relays})).into_response());
        }
        let action = match verb {
            "start" => Action::Start,
            "stop" => Action::Stop,
            _ => return Err(StatusCode::NOT_FOUND),
        };
        if request.method != Method::POST {
            return Err(StatusCode::METHOD_NOT_ALLOWED);
        }
        if permission != "operate" {
            return Err(StatusCode::FORBIDDEN);
        }
        if request.uri.query().is_some() {
            return Err(StatusCode::BAD_REQUEST);
        }
        let key = single(headers, "idempotency-key")
            .filter(|key| {
                (1..=128).contains(&key.len()) && key.bytes().all(|b| b.is_ascii_graphic())
            })
            .ok_or(StatusCode::BAD_REQUEST)?;
        let Some((server, worker)) = registered else {
            return Ok(self
                .dynamic
                .as_ref()
                .ok_or(StatusCode::NOT_FOUND)?
                .submit(id, actor, key, action, body)
                .await);
        };
        if !body.is_end_stream() {
            return Err(StatusCode::BAD_REQUEST);
        }
        let operation = worker
            .submit(&self.workloads, server, actor, key, action)
            .await
            .map_err(|err| match err {
                SubmissionError::Conflict => StatusCode::CONFLICT,
                SubmissionError::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            })?;
        let code = if operation.state.active() {
            StatusCode::ACCEPTED
        } else {
            StatusCode::OK
        };
        Ok((code, Json(operation)).into_response())
    }
}
