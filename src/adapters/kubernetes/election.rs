use std::time::{Duration, Instant, SystemTime};

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use tokio::{
    sync::watch,
    time::{sleep, timeout_at},
};

use super::{API, Kubernetes, Unavailable, set_url, token, version};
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
    async fn lease(&self, token: &str) -> Result<Value, Unavailable> {
        self.get(lease_url(), token).await?.ok_or(Unavailable)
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
        loop {
            let started = Instant::now();
            let token = token().await?;
            let mut lease = self.lease(&token).await?;
            let Some(holder) = prepare(&mut lease, identity, &mut candidate, Instant::now())?
            else {
                sleep(INTERVAL).await;
                continue;
            };
            // The original resourceVersion is carried through the acquire PUT.
            self.put(lease_url(), &lease, &token).await?;
            let permit = Permit {
                node,
                holder,
                deadline: watch::channel(Some(Deadline::new(started))).0,
            };
            permit.check(&self.lease(&token).await?)?;
            let leadership = Leadership {
                kube: self.clone(),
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
