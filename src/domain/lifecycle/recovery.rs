use serde::{Deserialize, Serialize};
use std::net::{Ipv4Addr, SocketAddrV4};
use uuid::Uuid;

use crate::domain::{
    GameInstance,
    registry::{RecoveryPolicy, Server},
};

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Volume {
    pub statefulset_uid: String,
    pub pvc_uid: String,
    pub pv_uid: String,
    pub driver: String,
    pub handle: String,
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Writer {
    pub node_name: String,
    pub node_uid: String,
    pub pod_uid: String,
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
    pub volume: Volume,
    pub previous: Writer,
    pub previous_generation: u64,
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub generation: u64,
    pub target: Writer,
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
    pub volume: Volume,
    pub writer: Writer,
    pub generation: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub observed_at: i64,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub evidence: Option<Evidence>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub mount: Option<Mount>,
}

pub const ROUTE_TTL_MS: u64 = 2000;

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub server_id: String,
    pub authority: String,
    pub endpoint: SocketAddrV4,
    pub listener_port: u16,
    pub game_service_port: u16,
    pub pod_uid: String,
    pub ip: Ipv4Addr,
    pub generation: u64,
    pub ttl_ms: u64,
}

impl Route {
    pub fn follows(&self, old: &Self) -> bool {
        (self.generation > old.generation && self.pod_uid != old.pod_uid)
            || (self.generation == old.generation
                && self.pod_uid == old.pod_uid
                && self.ip == old.ip)
    }

    pub fn matches(&self, server: &Server) -> bool {
        server
            .recovery
            .as_ref()
            .is_some_and(|p| p.authority == self.authority)
            && self.server_id == server.server_id
            && self.endpoint == server.endpoint
            && self.listener_port == server.listener_port
            && self.game_service_port == server.game_service_port
            && !self.pod_uid.trim().is_empty()
            && self.ip.is_private()
            && self.generation > 0
            && (1..=ROUTE_TTL_MS).contains(&self.ttl_ms)
    }
}

impl Snapshot {
    pub fn fresh(&self, policy: &RecoveryPolicy, now: i64) -> bool {
        self.observed_at > 0
            && self.observed_at <= now
            && now - self.observed_at <= i64::from(policy.max_age_seconds)
    }

    pub fn accepted(&self, history: &History, now: i64) -> bool {
        if !self.fresh(&history.policy, now) {
            return false;
        }
        match &self.evidence {
            Some(evidence) => {
                evidence.observed_at == self.observed_at
                    && history.accepts(evidence, now)
                    && self.mount.as_ref().is_none_or(|mount| {
                        mount.volume == evidence.attempt.volume
                            && mount.writer == evidence.grant.target
                            && mount.generation == evidence.grant.generation
                    })
            }
            None => {
                history.admitted.is_none()
                    && self.mount.as_ref().is_some_and(|m| history.initial(m))
            }
        }
    }

    pub fn grant(&self) -> Option<&Grant> {
        self.evidence.as_ref().map(|e| &e.grant)
    }
}

impl History {
    pub fn enroll(server: &Server, mount: Mount) -> Option<Self> {
        if mount.generation != 1 {
            return None;
        }
        let history = Self {
            policy: server.recovery.clone()?,
            attempt: Attempt {
                id: Uuid::new_v4().to_string(),
                server_id: server.server_id.clone(),
                volume: mount.volume,
                previous: mount.writer,
                previous_generation: mount.generation,
            },
            admitted: None,
        };
        history.valid_for(&server.server_id).then_some(history)
    }

    fn initial(&self, mount: &Mount) -> bool {
        mount.generation == 1
            && self.attempt.previous_generation == mount.generation
            && self.attempt.volume == mount.volume
            && self.attempt.previous == mount.writer
    }

    pub fn generation(&self) -> u64 {
        self.admitted
            .as_ref()
            .map_or(self.attempt.previous_generation, |g| g.generation)
    }

    pub fn replacement(&self, target: &Writer) -> bool {
        target.replaces(&self.attempt.previous)
            && self
                .admitted
                .as_ref()
                .is_none_or(|g| target.pod_uid != g.target.pod_uid)
    }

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
        game.server_id() == self.attempt.server_id
            && mount.writer.pod_uid == game.pod_uid
            && match &self.admitted {
                Some(grant) => {
                    game.game_started_at.timestamp() >= grant.effective_at
                        && mount.volume == self.attempt.volume
                        && mount.generation == grant.generation
                        && mount.writer == grant.target
                }
                None => self.initial(mount),
            }
    }
}
