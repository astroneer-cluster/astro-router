use std::time::{Duration, Instant, SystemTime};

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use tokio::{
    sync::watch,
    time::{sleep, timeout_at},
};

use super::{API, Kubernetes, RequestError, Unavailable, set_url, token, version};
use crate::domain::election::{Candidate, Deadline, LEASE_DURATION};

const NAME: &str = "astro-router-control";
const INTERVAL: Duration = Duration::from_secs(3);

fn lease_url() -> String {
    format!("{API}/apis/coordination.k8s.io/v1/namespaces/astro-router/leases/{NAME}")
}

fn timestamp() -> String {
    DateTime::<Utc>::from(SystemTime::now()).to_rfc3339_opts(SecondsFormat::Micros, true)
}

fn lease_uid(lease: &Value) -> Result<&str, Unavailable> {
    version(lease, "astro-router", NAME)?;
    let spec = &lease["spec"];
    if lease["apiVersion"] != "coordination.k8s.io/v1"
        || lease["kind"] != "Lease"
        || !spec.is_object()
        || !spec["strategy"].is_null()
        || !spec["preferredHolder"].is_null()
    {
        return Err(Unavailable);
    }
    lease["metadata"]["uid"]
        .as_str()
        .filter(|uid| !uid.is_empty())
        .ok_or(Unavailable)
}

#[derive(Clone)]
struct Holder {
    uid: String,
    identity: String,
    term: i32,
}

impl Holder {
    fn owns(&self, lease: &Value) -> bool {
        let spec = &lease["spec"];
        lease_uid(lease).is_ok_and(|uid| uid == self.uid)
            && spec["holderIdentity"] == self.identity
            && spec["leaseTransitions"] == self.term
            && spec["leaseDurationSeconds"] == LEASE_DURATION.as_secs()
    }
}

fn prepare(
    lease: &mut Value,
    identity: &str,
    candidate: &mut Candidate,
    now: Instant,
) -> Result<Option<Holder>, Unavailable> {
    let uid = lease_uid(lease)?;
    let spec = &lease["spec"];
    let occupied = !spec["holderIdentity"].is_null()
        && !spec["holderIdentity"]
            .as_str()
            .ok_or(Unavailable)?
            .is_empty();
    if occupied {
        if spec["leaseDurationSeconds"] != LEASE_DURATION.as_secs() {
            return Err(Unavailable);
        }
        if !candidate.expired(uid, version(lease, "astro-router", NAME)?, now) {
            return Ok(None);
        }
    }
    let previous = match spec.get("leaseTransitions") {
        None | Some(Value::Null) => 0,
        Some(value) => {
            i32::try_from(value.as_u64().ok_or(Unavailable)?).map_err(|_| Unavailable)?
        }
    };
    let holder = Holder {
        uid: uid.to_owned(),
        identity: identity.to_owned(),
        term: previous.checked_add(1).ok_or(Unavailable)?,
    };
    let time = timestamp();
    lease["spec"] = json!({
        "holderIdentity":identity,"leaseDurationSeconds":LEASE_DURATION.as_secs(),
        "leaseTransitions":holder.term,"acquireTime":time,"renewTime":time
    });
    Ok(Some(holder))
}

fn pinned(set: &Value, node: &str) -> bool {
    set["spec"]["template"]["spec"]["nodeSelector"]["kubernetes.io/hostname"] == node
        && set["spec"]["volumeClaimTemplates"]
            .as_array()
            .is_some_and(|claims| {
                claims.iter().any(|c| {
                    c["metadata"]["name"] == "saved"
                        && c["spec"]["storageClassName"] == "local-path"
                })
            })
}

#[derive(Clone)]
pub(super) struct Permit {
    node: Option<String>,
    holder: Holder,
    deadline: watch::Sender<Option<Deadline>>,
}

impl Permit {
    fn live(&self) -> bool {
        self.deadline
            .borrow()
            .is_some_and(|deadline| deadline.permits(Instant::now()))
    }

    fn revoke(&self) {
        self.deadline.send_replace(None);
    }

    fn check(&self, lease: &Value) -> Result<(), Unavailable> {
        if !self.holder.owns(lease) {
            self.revoke();
            return Err(Unavailable);
        }
        self.live().then_some(()).ok_or(Unavailable)
    }
}

pub struct Leadership {
    kube: Kubernetes,
    permit: Permit,
}

impl Drop for Leadership {
    fn drop(&mut self) {
        self.permit.revoke();
    }
}

impl Leadership {
    async fn renew(&self) -> Result<Instant, Unavailable> {
        sleep(INTERVAL).await;
        let started = Instant::now();
        let token = token().await?;
        let mut lease = self.kube.lease(&token).await?;
        self.permit.check(&lease)?;
        lease["spec"]["renewTime"] = json!(timestamp());
        self.kube.put(lease_url(), &lease, &token).await?;
        Ok(started)
    }

    pub async fn monitor(self) -> Result<(), String> {
        let mut session = self.permit.deadline.subscribe();
        let failure = "controller leadership lost";
        loop {
            let deadline = (*session.borrow()).ok_or(failure)?;
            let started = tokio::select! {
                biased;
                _ = session.wait_for(Option::is_none) => return Err(failure.into()),
                result = timeout_at(deadline.0.into(), self.renew()) => {
                    result.map_err(|_| failure)?.map_err(|_| failure)?
                }
            };
            // A local timeout or a failed mutation check invalidates the entire term.
            if !self.permit.deadline.send_if_modified(|current| {
                current
                    .as_mut()
                    .is_some_and(|d| d.renew(started, Instant::now()))
            }) {
                return Err(failure.into());
            }
        }
    }
}

impl Kubernetes {
    async fn read_lease(&self, url: &str, token: &str) -> Result<Value, RequestError> {
        let value = self
            .get_bounded(url, token, 2)
            .await?
            .ok_or(RequestError::Invalid)?;
        lease_uid(&value).map_err(|_| RequestError::Invalid)?;
        Ok(value)
    }

    async fn lease(&self, token: &str) -> Result<Value, Unavailable> {
        self.read_lease(&lease_url(), token)
            .await
            .map_err(|_| Unavailable)
    }

    async fn try_acquire(
        &self,
        url: &str,
        token: &str,
        identity: &str,
        candidate: &mut Candidate,
    ) -> Result<Option<(Holder, Value)>, Unavailable> {
        let acquire = async {
            let mut lease = self.read_lease(url, token).await?;
            let Some(holder) = prepare(&mut lease, identity, candidate, Instant::now())
                .map_err(|_| RequestError::Invalid)?
            else {
                return Ok(None);
            };
            // A lost response may hide a successful acquisition. Never replay
            // the PUT. The next campaign tick starts with a fresh version.
            self.put_once(url, &lease, token).await?;
            let confirmed = self.read_lease(url, token).await?;
            Ok(Some((holder, confirmed)))
        };
        match acquire.await {
            Ok(result) => Ok(result),
            Err(RequestError::Transient | RequestError::Conflict)
                if self.fresh_client.is_some() =>
            {
                Ok(None)
            }
            Err(_) => Err(Unavailable),
        }
    }

    pub async fn campaign(
        &mut self,
        identity: &str,
        node: Option<String>,
    ) -> Result<Leadership, Unavailable> {
        if node.is_none() != self.provider.is_some() {
            return Err(Unavailable);
        }
        let mut candidate = Candidate::default();
        let url = lease_url();
        loop {
            let started = Instant::now();
            let token = token().await?;
            let Some((holder, confirmed)) = self
                .try_acquire(&url, &token, identity, &mut candidate)
                .await?
            else {
                sleep(INTERVAL).await;
                continue;
            };
            let permit = Permit {
                node,
                holder,
                deadline: watch::channel(Some(Deadline::new(started))).0,
            };
            permit.check(&confirmed)?;
            // Keep the elected controller's renewal requests off the
            // workload connection pool. Never retry a renewal PUT.
            let mut renewing = self.clone();
            if self.fresh_client.is_some() {
                renewing.client = Self::api_client()
                    .map_err(|_| Unavailable)?
                    .build()
                    .map_err(|_| Unavailable)?;
            }
            let leadership = Leadership {
                kube: renewing,
                permit: permit.clone(),
            };
            self.leadership = Some(permit);
            return Ok(leadership);
        }
    }

    pub(super) async fn authorize_mutation(
        &self,
        id: &str,
        token: &str,
        set: Option<&Value>,
    ) -> Result<(), Unavailable> {
        let Some(permit) = &self.leadership else {
            return Ok(());
        };
        let fetched;
        let set = match set {
            Some(value) => value,
            None => {
                fetched = self.get(set_url(id), token).await?.ok_or(Unavailable)?;
                &fetched
            }
        };
        version(set, "astro-servers", id)?;
        match &permit.node {
            Some(node) if pinned(set, node) => {}
            None if self.provider.is_some() => {}
            _ => return Err(Unavailable),
        }
        self.check_leader(token).await
    }

    pub(super) async fn check_leader(&self, token: &str) -> Result<(), Unavailable> {
        let permit = self.leadership.as_ref().ok_or(Unavailable)?;
        // No cached authorization across lifecycle writes, even within one reconcile.
        match self.lease(token).await {
            Ok(lease) => permit.check(&lease),
            Err(error) => {
                permit.revoke();
                Err(error)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::election::REQUEST_TIMEOUT;
    use reqwest::Client;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        task::JoinHandle,
    };

    fn controller(retry: bool) -> Kubernetes {
        let client = Client::builder()
            .no_proxy()
            .pool_max_idle_per_host(0)
            .build()
            .unwrap();
        Kubernetes {
            client: client.clone(),
            leadership: None,
            provider: None,
            fresh_client: retry.then_some(client),
        }
    }

    async fn api(replies: Vec<(u16, Value)>) -> (String, JoinHandle<Vec<String>>) {
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/lease", socket.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let mut methods = Vec::new();
            for (code, body) in replies {
                let (mut stream, _) = socket.accept().await.unwrap();
                let mut buffer = [0; 4096];
                let len = stream.read(&mut buffer).await.unwrap();
                methods.push(
                    String::from_utf8_lossy(&buffer[..len])
                        .split_whitespace()
                        .next()
                        .unwrap()
                        .to_string(),
                );
                if code == 0 {
                    continue;
                }
                let body = body.to_string();
                let reply = format!(
                    "HTTP/1.1 {code} Result\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(reply.as_bytes()).await.unwrap();
            }
            methods
        });
        (url, task)
    }

    #[tokio::test]
    async fn protected_workload_get_reconnects_once_and_preserves_definitive_failures() {
        for code in [0, 502, 503, 504] {
            let (url, calls) = api(vec![(code, Value::Null), (200, json!({"id":"new"}))]).await;
            let body = controller(true).get::<Value>(url, "token").await.unwrap();
            assert_eq!(body.unwrap()["id"], "new");
            assert_eq!(calls.await.unwrap(), ["GET", "GET"]);
        }
        for (enabled, code) in [(true, 403), (true, 404), (true, 409), (false, 503)] {
            let (url, calls) = api(vec![(code, Value::Null), (200, empty())]).await;
            let response = controller(enabled).get::<Value>(url, "token").await;
            assert!(!matches!(response, Ok(Some(_))));
            calls.abort();
        }
    }

    #[tokio::test]
    async fn protected_workload_retry_is_bounded_and_never_replays_a_write() {
        let (url, calls) = api(vec![
            (503, Value::Null),
            (503, Value::Null),
            (503, Value::Null),
        ])
        .await;
        let kube = controller(true);
        assert!(kube.get::<Value>(url.clone(), "token").await.is_err());
        assert!(kube.put(url, &empty(), "token").await.is_err());
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), calls)
                .await
                .unwrap()
                .unwrap(),
            ["GET", "GET", "PUT"]
        );
    }

    #[tokio::test]
    async fn stalled_connections_share_one_request_deadline() {
        // TCP connects, but no connection ever receives a response.
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/lease", socket.local_addr().unwrap());
        let result = tokio::time::timeout(
            REQUEST_TIMEOUT + Duration::from_secs(1),
            controller(true).read_lease(&url, "token"),
        )
        .await;
        assert!(matches!(result, Ok(Err(RequestError::Transient))));
    }

    #[tokio::test]
    async fn lost_acquisition_response_does_not_authorize_the_candidate_or_repeat_the_put() {
        let mut committed = empty();
        prepare(
            &mut committed,
            "me",
            &mut Candidate::default(),
            Instant::now(),
        )
        .unwrap();
        committed["metadata"]["resourceVersion"] = json!("6");
        let (url, calls) = api(vec![(200, empty()), (0, Value::Null), (200, committed)]).await;
        let kube = controller(true);
        let mut candidate = Candidate::default();
        for _ in 0..2 {
            assert!(
                kube.try_acquire(&url, "token", "me", &mut candidate)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(calls.await.unwrap(), ["GET", "PUT", "GET"]);
    }

    #[tokio::test]
    async fn only_protected_exercise_retries_transient_lease_reads() {
        for (retry, status, success) in [
            (true, 0, true),
            (true, 503, true),
            (false, 503, false),
            (true, 403, false),
            (true, 404, false),
            (true, 200, false),
        ] {
            let (url, calls) = api(vec![(status, json!({})), (200, empty())]).await;
            let result = controller(retry).read_lease(&url, "token").await;
            assert_eq!(result.is_ok(), success);
            if success {
                assert_eq!(calls.await.unwrap(), ["GET", "GET"]);
            } else {
                calls.abort();
            }
        }
        let (url, calls) = api(vec![(504, Value::Null); 3]).await;
        assert!(controller(true).read_lease(&url, "token").await.is_err());
        assert_eq!(calls.await.unwrap(), ["GET", "GET", "GET"]);
    }

    #[tokio::test]
    async fn standby_rereads_after_a_conflict_and_preserves_only_unchanged_observations() {
        let mut occupied = empty();
        prepare(
            &mut occupied,
            "other",
            &mut Candidate::default(),
            Instant::now(),
        )
        .unwrap();
        let mut candidate = Candidate::default();
        assert!(!candidate.expired("uid-1", "5", Instant::now() - LEASE_DURATION));
        let mut renewed = occupied.clone();
        renewed["metadata"]["resourceVersion"] = json!("6");
        let (url, calls) = api(vec![
            (503, Value::Null),
            (503, Value::Null),
            (503, Value::Null),
            (200, occupied),
            (409, Value::Null),
            (200, renewed),
        ])
        .await;
        let kube = controller(true);
        for _ in 0..3 {
            assert!(
                kube.try_acquire(&url, "token", "me", &mut candidate)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(
            calls.await.unwrap(),
            ["GET", "GET", "GET", "GET", "PUT", "GET"]
        );
        assert!(!candidate.expired("uid-1", "6", Instant::now()));
    }

    fn empty() -> Value {
        json!({"apiVersion":"coordination.k8s.io/v1","kind":"Lease",
            "metadata":{"name":"astro-router-control","namespace":"astro-router","uid":"uid-1","resourceVersion":"5"},
            "spec":{}})
    }

    #[test]
    fn two_candidates_cannot_assume_the_same_epoch_and_loss_revokes_the_old_holder() {
        let now = Instant::now();
        let mut lease = empty();
        let first = prepare(&mut lease, "first", &mut Candidate::default(), now)
            .unwrap()
            .unwrap();
        assert_eq!(lease["metadata"]["resourceVersion"], "5");
        assert!(first.owns(&lease));
        let mut follower = Candidate::default();
        assert!(
            prepare(&mut lease, "second", &mut follower, now)
                .unwrap()
                .is_none()
        );
        assert!(
            prepare(
                &mut lease,
                "second",
                &mut follower,
                now + Duration::from_secs(29)
            )
            .unwrap()
            .is_none()
        );
        let second = prepare(&mut lease, "second", &mut follower, now + LEASE_DURATION)
            .unwrap()
            .unwrap();
        assert!(!first.owns(&lease));
        assert!(second.owns(&lease));
        assert_eq!(lease["spec"]["leaseTransitions"], 2);
        lease["metadata"]["uid"] = json!("recreated");
        assert!(!second.owns(&lease));
    }

    #[test]
    fn a_lost_or_expired_term_cannot_authorize_another_mutation() {
        let mut lease = empty();
        let now = Instant::now();
        let holder = prepare(&mut lease, "first", &mut Candidate::default(), now)
            .unwrap()
            .unwrap();
        let permit = Permit {
            node: Some("single".to_owned()),
            holder,
            deadline: watch::channel(Some(Deadline::new(now))).0,
        };
        let other_worker = permit.clone();
        assert!(permit.check(&lease).is_ok());
        let mut replacement = lease.clone();
        replacement["spec"]["leaseTransitions"] = json!(2);
        assert!(other_worker.check(&replacement).is_err());
        assert!(permit.check(&lease).is_err());
        let expired = Permit {
            deadline: watch::channel(Some(Deadline(now))).0,
            ..permit
        };
        assert!(expired.check(&lease).is_err());
    }

    #[test]
    fn malformed_or_incompatible_leases_fail_closed() {
        let mut lease = empty();
        lease["spec"] = json!({"holderIdentity":"someone","leaseDurationSeconds":90});
        assert!(prepare(&mut lease, "new", &mut Candidate::default(), Instant::now()).is_err());
        for field in ["uid", "name", "namespace", "resourceVersion"] {
            let mut lease = empty();
            lease["metadata"][field] = Value::Null;
            assert!(prepare(&mut lease, "new", &mut Candidate::default(), Instant::now()).is_err());
        }
    }

    #[test]
    fn elected_writes_require_the_pinned_test_node_and_local_claim() {
        let mut set = json!({"spec":{
            "template":{"spec":{"nodeSelector":{"kubernetes.io/hostname":"single"}}},
            "volumeClaimTemplates":[{"metadata":{"name":"saved"},"spec":{"storageClassName":"local-path"}}]
        }});
        assert!(pinned(&set, "single"));
        assert!(!pinned(&set, "other"));
        set["spec"]["volumeClaimTemplates"][0]["spec"]["storageClassName"] = json!("portable");
        assert!(!pinned(&set, "single"));
        assert!(!pinned(&json!({}), "single"));
    }
}
