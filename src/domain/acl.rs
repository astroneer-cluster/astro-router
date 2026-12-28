use super::{lifecycle::valid_actor, registry::Server, valid_key};
use chrono::DateTime;
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, net::Ipv4Addr};
use uuid::Uuid;

pub mod delivery;
pub mod enforcement;

const MAX_ENTRIES: usize = 256;
const MAX_REPLAYS: usize = 512;
const RETENTION: i64 = 86_400;
pub const MAX_REVISION: u64 = 9_007_199_254_740_991;

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Invalid,
    NotFound,
    Conflict,
    KeyConflict,
    Stale,
    Unavailable,
}

pub fn valid_uuid(id: &str) -> bool {
    Uuid::parse_str(id).is_ok_and(|value| value.to_string() == id)
}

pub fn timestamp(value: &str) -> Option<i64> {
    let dt = DateTime::parse_from_rfc3339(value).ok()?;
    (value.len() == 20
        && value.as_bytes()[10] == b'T'
        && value.ends_with('Z')
        && dt.timestamp_subsec_nanos() == 0)
        .then(|| dt.timestamp())
}

pub fn normalize(input: &str) -> Result<String, Error> {
    let (ip, bits) = input.split_once('/').unwrap_or((input, "32"));
    let address = ip.parse::<Ipv4Addr>().map_err(|_| Error::Invalid)?;
    let prefix = bits.parse::<u32>().map_err(|_| Error::Invalid)?;
    if !(1..=32).contains(&prefix) || prefix.to_string() != bits {
        return Err(Error::Invalid);
    }
    let network = Ipv4Addr::from(u32::from(address) & (u32::MAX << (32 - prefix)));
    Ok(format!("{network}/{prefix}"))
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Open,
    Allowlist,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub entry_id: String,
    pub cidr: String,
    // An omitted expiry in storage must never turn a timed grant into a permanent one.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub expires_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub server_id: String,
    pub binding_id: String,
    pub listener_port: u16,
    pub mode: Mode,
    pub entries: Vec<Entry>,
    pub desired_revision: u64,
}

fn valid_cidr(cidr: &str) -> bool {
    normalize(cidr).is_ok_and(|value| value == cidr)
}

impl Policy {
    pub fn matches(&self, server: &Server) -> bool {
        let mut ids = HashSet::new();
        let mut networks = HashSet::new();
        self.server_id == server.server_id
            && self.listener_port == server.listener_port
            && server.ip_acl_binding_id.as_ref() == Some(&self.binding_id)
            && (1..=MAX_REVISION).contains(&self.desired_revision)
            && self.entries.len() <= MAX_ENTRIES
            && self.entries.iter().all(|e| {
                valid_uuid(&e.entry_id)
                    && ids.insert(&e.entry_id)
                    && valid_cidr(&e.cidr)
                    && networks.insert(&e.cidr)
                    && e.expires_at
                        .as_deref()
                        .is_none_or(|t| timestamp(t).is_some())
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum Change {
    Add {
        cidr: String,
        expires_at: Option<String>,
    },
    Remove {
        entry_id: String,
    },
    Set {
        mode: Mode,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub actor: String,
    pub key: String,
    pub binding_id: String,
    pub revision: u64,
    pub action: Change,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Replay {
    command: Command,
    result_revision: u64,
    accepted_at: i64,
}

impl Replay {
    fn valid_for(&self, policy: &Policy) -> bool {
        let c = &self.command;
        valid_actor(&c.actor)
            && valid_key(&c.key)
            && c.binding_id == policy.binding_id
            && self.accepted_at >= 0
            && c.revision > 0
            && self.result_revision <= policy.desired_revision
            && (c.revision.checked_add(1) == Some(self.result_revision)
                || (c.revision == self.result_revision && matches!(c.action, Change::Set { .. })))
            && match &c.action {
                Change::Add { cidr, expires_at } => {
                    valid_cidr(cidr)
                        && expires_at
                            .as_deref()
                            .is_none_or(|t| timestamp(t).is_some_and(|v| v > self.accepted_at))
                }
                Change::Remove { entry_id } => valid_uuid(entry_id),
                Change::Set { .. } => true,
            }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct State {
    #[serde(flatten)]
    pub policy: Policy,
    replays: Vec<Replay>,
}

impl State {
    pub fn load(raw: &str, server: &Server) -> Result<Self, Error> {
        let parsed: Self = serde_json::from_str(raw).map_err(|_| Error::Unavailable)?;
        let mut seen = HashSet::new();
        if !parsed.policy.matches(server)
            || parsed.replays.len() > MAX_REPLAYS
            || !parsed.replays.iter().all(|r| {
                r.valid_for(&parsed.policy) && seen.insert((&r.command.actor, &r.command.key))
            })
        {
            return Err(Error::Unavailable);
        }
        Ok(parsed)
    }

    /// Return true only when the policy and its replay record need committing together.
    pub fn mutate(&mut self, c: &Command, now: i64) -> Result<bool, Error> {
        let policy = &mut self.policy;
        if c.binding_id != policy.binding_id {
            return Err(Error::Stale);
        }
        self.replays
            .retain(|r| now.saturating_sub(r.accepted_at) < RETENTION);
        if let Some(r) = self
            .replays
            .iter()
            .find(|r| r.command.actor == c.actor && r.command.key == c.key)
        {
            if &r.command != c {
                return Err(Error::KeyConflict);
            }
            if r.result_revision != policy.desired_revision {
                return Err(Error::Stale);
            }
            return Ok(false);
        }
        if c.revision != policy.desired_revision {
            return Err(Error::Stale);
        }
        let unchanged = matches!(c.action, Change::Set { mode } if mode == policy.mode);
        if self.replays.len() >= MAX_REPLAYS || (!unchanged && c.revision >= MAX_REVISION) {
            return Err(Error::Unavailable);
        }
        match &c.action {
            Change::Add { cidr, expires_at } => {
                if !valid_cidr(cidr)
                    || expires_at
                        .as_deref()
                        .is_some_and(|s| timestamp(s).is_none_or(|expiry| expiry <= now))
                {
                    return Err(Error::Invalid);
                }
                if policy.entries.len() >= MAX_ENTRIES
                    || policy.entries.iter().any(|e| e.cidr == *cidr)
                {
                    return Err(Error::Conflict);
                }
                policy.entries.push(Entry {
                    entry_id: Uuid::new_v4().to_string(),
                    cidr: cidr.clone(),
                    expires_at: expires_at.clone(),
                });
            }
            Change::Remove { entry_id } => {
                let index = policy
                    .entries
                    .iter()
                    .position(|e| e.entry_id == *entry_id)
                    .ok_or(Error::NotFound)?;
                policy.entries.remove(index);
            }
            Change::Set { mode } => policy.mode = *mode,
        }
        policy.desired_revision += u64::from(!unchanged);
        self.replays.push(Replay {
            command: c.clone(),
            accepted_at: now,
            result_revision: policy.desired_revision,
        });
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
