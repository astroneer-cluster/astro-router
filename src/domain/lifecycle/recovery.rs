use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::domain::{GameInstance, registry::RecoveryPolicy};

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Volume {
    statefulset_uid: String,
    pvc_uid: String,
    pv_uid: String,
    driver: String,
    handle: String,
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Writer {
    node_name: String,
    node_uid: String,
    pod_uid: String,
}

impl Writer {
    fn valid(&self) -> bool {
        [&self.node_name, &self.node_uid, &self.pod_uid]
            .iter()
            .all(|value| !value.trim().is_empty())
    }

    fn replaces(&self, previous: &Self) -> bool {
        self.valid()
            && self.node_name != previous.node_name
            && self.node_uid != previous.node_uid
            && self.pod_uid != previous.pod_uid
    }
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Attempt {
    id: String,
    server_id: String,
    volume: Volume,
    previous: Writer,
    previous_generation: u64,
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    generation: u64,
    target: Writer,
    effective_at: i64,
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct History {
    pub policy: RecoveryPolicy,
    pub attempt: Attempt,
    #[serde(
        default,
        deserialize_with = "crate::domain::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub admitted: Option<Grant>,
}

/// The adapter authenticates the issuer, verifies current leadership and
/// rejects conflicting decisions. A grant excludes all earlier generations,
/// including any writer whose attachment response was lost.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Evidence {
    authority: String,
    attempt: Attempt,
    pub grant: Grant,
    pub observed_at: i64,
}

/// Independent observation of the actual read-write mount.
#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Mount {
    volume: Volume,
    writer: Writer,
    generation: u64,
}

impl History {
    pub fn valid_for(&self, id: &str) -> bool {
        let volume = &self.attempt.volume;
        self.attempt.server_id == id
            && Uuid::parse_str(&self.attempt.id).is_ok_and(|id| !id.is_nil())
            && self.attempt.previous.valid()
            && [
                &volume.statefulset_uid,
                &volume.pvc_uid,
                &volume.pv_uid,
                &volume.driver,
                &volume.handle,
            ]
            .iter()
            .all(|value| !value.trim().is_empty())
            && self
                .admitted
                .as_ref()
                .is_none_or(|grant| self.valid_grant(grant))
    }

    fn valid_grant(&self, grant: &Grant) -> bool {
        grant.generation > self.attempt.previous_generation
            && grant.effective_at > 0
            && grant.target.replaces(&self.attempt.previous)
    }

    pub fn accepts(&self, evidence: &Evidence, now: i64) -> bool {
        let grant = &evidence.grant;
        evidence.attempt == self.attempt
            && evidence.authority == self.policy.authority
            && self.valid_grant(grant)
            && grant.effective_at <= evidence.observed_at
            && evidence.observed_at <= now
            && now - evidence.observed_at <= i64::from(self.policy.max_age_seconds)
            && self.admitted.as_ref().is_none_or(|old| {
                grant == old
                    || (grant.generation > old.generation
                        && grant.effective_at >= old.effective_at
                        && grant.target.pod_uid != old.target.pod_uid)
            })
    }

    pub fn mounted(&self, mount: &Mount, game: &GameInstance) -> bool {
        self.admitted.as_ref().is_some_and(|grant| {
            game.server_id() == self.attempt.server_id
                && game.game_started_at.timestamp() >= grant.effective_at
                && mount.volume == self.attempt.volume
                && mount.generation == grant.generation
                && mount.writer == grant.target
                && mount.writer.pod_uid == game.pod_uid
        })
    }
}
