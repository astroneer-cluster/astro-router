use super::{Kubernetes, Registry, Response, operations::single};
use crate::{
    application::acl::{Control, Store},
    domain::{
        acl::{
            Change, Command, Error, MAX_REVISION, Mode, delivery::Status, normalize, valid_uuid,
        },
        delivery::Relay,
        lifecycle::valid_actor,
        valid_key,
    },
};
use axum::{
    Json,
    body::{Body, to_bytes},
    http::{HeaderMap, Method, Request, StatusCode, header},
    response::IntoResponse,
};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;

pub(super) type Policies = Arc<Control<Kubernetes>>;
const DELIVERY: &str = "/internal/relay/ip-acls";

pub(super) fn matches(path: &str) -> bool {
    path.strip_prefix("/servers/")
        .and_then(|p| p.split_once('/'))
        .is_some_and(|(_, suffix)| suffix == "ip-acl" || suffix.starts_with("ip-acl/"))
}

pub(super) fn is_delivery(path: &str) -> bool {
    path == DELIVERY || path.starts_with("/internal/relay/ip-acls/")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    receipt: String,
}

pub(super) async fn delivery(
    app: &Control<impl Store>,
    request: Request<Body>,
    relay: Relay,
) -> Result<Response, StatusCode> {
    let instance = app
        .authenticate(&relay)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .ok_or(StatusCode::FORBIDDEN)?;
    let path = request.uri().path();
    if path == DELIVERY && request.method() == Method::GET {
        if !to_bytes(request.into_body(), 0)
            .await
            .map_err(|_| StatusCode::BAD_REQUEST)?
            .is_empty()
        {
            return Err(StatusCode::BAD_REQUEST);
        }
        return Ok(Json(app.snapshot(instance).await).into_response());
    }
    let id = path
        .strip_prefix(DELIVERY)
        .and_then(|suffix| suffix.strip_prefix('/'))
        .and_then(|suffix| suffix.strip_suffix("/ack"))
        .filter(|id| valid_uuid(id))
        .ok_or(StatusCode::NOT_FOUND)?
        .to_owned();
    if request.method() != Method::POST {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    let raw = to_bytes(request.into_body(), 512)
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let ack: Receipt = object(&raw).map_err(|_| StatusCode::BAD_REQUEST)?;
    if !app.ack(&instance, &id, &ack.receipt).await {
        return Err(StatusCode::CONFLICT);
    }
    Ok(StatusCode::NO_CONTENT.into_response())
}

struct Reject(StatusCode, &'static str);

const INVALID: Reject = Reject(StatusCode::BAD_REQUEST, "invalid_acl_request");
const FORBIDDEN: Reject = Reject(StatusCode::FORBIDDEN, "forbidden");
const MISSING: Reject = Reject(StatusCode::NOT_FOUND, "not_found");
const UNAVAILABLE: Reject = Reject(StatusCode::SERVICE_UNAVAILABLE, "upstream_unavailable");

impl From<Error> for Reject {
    fn from(error: Error) -> Self {
        match error {
            Error::Invalid => INVALID,
            Error::NotFound => MISSING,
            Error::Conflict => Self(StatusCode::CONFLICT, "acl_conflict"),
            Error::KeyConflict => Self(StatusCode::CONFLICT, "idempotency_conflict"),
            Error::Stale => Self(StatusCode::PRECONDITION_FAILED, "stale_revision"),
            Error::Unavailable => UNAVAILABLE,
        }
    }
}

impl IntoResponse for Reject {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"code":self.1}))).into_response()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Add {
    cidr: String,
    expires_at: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Set {
    mode: Mode,
}

fn object<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, Reject> {
    // Serde also accepts positional arrays for named structs.
    if bytes.trim_ascii_start().first() != Some(&b'{') {
        return Err(INVALID);
    }
    serde_json::from_slice(bytes).map_err(|_| INVALID)
}

fn json_content(headers: &HeaderMap) -> bool {
    single(headers, "content-type").is_some_and(|value| {
        let mut parts = value.split(';').map(str::trim);
        parts
            .next()
            .is_some_and(|mime| mime.eq_ignore_ascii_case("application/json"))
            && parts
                .next()
                .is_none_or(|p| p.eq_ignore_ascii_case("charset=utf-8"))
            && parts.next().is_none()
    })
}

fn command(actor: &str, headers: &HeaderMap, action: Change) -> Result<Command, Reject> {
    let key = single(headers, "idempotency-key")
        .filter(|k| valid_key(k))
        .ok_or(Reject(StatusCode::BAD_REQUEST, "invalid_idempotency_key"))?;
    if !headers.contains_key(header::IF_MATCH) {
        return Err(Reject(
            StatusCode::PRECONDITION_REQUIRED,
            "precondition_required",
        ));
    }
    let (binding, number) = single(headers, "if-match")
        .and_then(|s| s.strip_prefix('"')?.strip_suffix('"')?.split_once(':'))
        .ok_or(INVALID)?;
    let revision = number.parse::<u64>().map_err(|_| INVALID)?;
    if !valid_uuid(binding)
        || !(1..=MAX_REVISION).contains(&revision)
        || revision.to_string() != number
    {
        return Err(INVALID);
    }
    Ok(Command {
        actor: actor.into(),
        key: key.into(),
        binding_id: binding.into(),
        revision,
        action,
    })
}

pub(super) async fn manage(
    app: Option<&Control<impl Store>>,
    registry: &Registry,
    request: Request<Body>,
) -> Response {
    let mut response = handle(app, registry, request)
        .await
        .unwrap_or_else(IntoResponse::into_response);
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}

async fn handle(
    app: Option<&Control<impl Store>>,
    registry: &Registry,
    request: Request<Body>,
) -> Result<Response, Reject> {
    let (parts, body) = request.into_parts();
    let (id, suffix) = parts
        .uri
        .path()
        .strip_prefix("/servers/")
        .and_then(|s| s.split_once('/'))
        .ok_or(MISSING)?;
    let headers = &parts.headers;
    let actor = single(headers, "x-astro-actor")
        .filter(|a| valid_actor(a))
        .ok_or(FORBIDDEN)?;
    if single(headers, "x-astro-permission") != Some("operate")
        || single(headers, "x-astro-server-id") != Some(id)
    {
        return Err(FORBIDDEN);
    }
    let server = registry.get(id).ok_or(MISSING)?;
    if parts.uri.query().is_some() {
        return Err(INVALID);
    }
    let method = match suffix {
        "ip-acl" => Method::GET,
        "ip-acl/entries" => Method::POST,
        "ip-acl/mode" => Method::PUT,
        _ if suffix.starts_with("ip-acl/entries/") => Method::DELETE,
        _ => return Err(MISSING),
    };
    if parts.method != method {
        return Ok((
            StatusCode::METHOD_NOT_ALLOWED,
            [(header::ALLOW, method.as_str())],
            Json(json!({"code":"method_not_allowed"})),
        )
            .into_response());
    }
    let bytes = to_bytes(body, 4096)
        .await
        .map_err(|_| Reject(StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large"))?;
    let action = match method {
        Method::GET if bytes.is_empty() => None,
        Method::POST if json_content(headers) => {
            let Add { cidr, expires_at } = object(&bytes)?;
            Some(Change::Add {
                cidr: normalize(&cidr)?,
                expires_at,
            })
        }
        Method::DELETE if bytes.is_empty() => {
            let entry_id = suffix
                .strip_prefix("ip-acl/entries/")
                .filter(|id| valid_uuid(id))
                .ok_or(INVALID)?;
            Some(Change::Remove {
                entry_id: entry_id.into(),
            })
        }
        Method::PUT if json_content(headers) => {
            let Set { mode } = object(&bytes)?;
            Some(Change::Set { mode })
        }
        _ => return Err(INVALID),
    };
    let command = action
        .map(|action| command(actor, headers, action))
        .transpose()?;
    if server.ip_acl_binding_id.is_none() {
        if command.is_some() {
            return Err(Reject(StatusCode::CONFLICT, "acl_unsupported"));
        }
        let view = json!({
            "server_id":id,"binding_id":null,"listener_port":server.listener_port,"mode":null,
            "entries":[],"desired_revision":null,"applied_revision":null,"status":"unsupported"
        });
        return Ok(Json(view).into_response());
    }
    let (policy, status) = app
        .ok_or(UNAVAILABLE)?
        .policy(server, command.as_ref())
        .await?;
    let mut view = json!(policy);
    view["status"] = json!(status);
    view["applied_revision"] =
        json!((status == Status::Applied).then_some(policy.desired_revision));
    let code = if command.is_none() || status == Status::Applied {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    Ok((code, Json(view)).into_response())
}

#[cfg(test)]
mod tests;
