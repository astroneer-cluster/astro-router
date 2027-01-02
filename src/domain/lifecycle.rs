use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::registry::Policy;
pub mod provisioning;
pub mod recovery;

const MAX_ASSOCIATIONS: usize = 512;
const RETENTION: i64 = 24 * 60 * 60;
const MAX_ATTEMPTS: u8 = 5;

#[derive(Debug, Deserialize, Serialize, Copy, Clone, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Start,
    Stop,
}

#[derive(Debug, Deserialize, Serialize, Copy, Clone, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Queued,
    Running,
    Succeeded,
    Failed,
    Interrupted,
}

impl Phase {
    pub fn active(self) -> bool {
        matches!(self, Self::Queued | Self::Running)
    }
}

#[derive(Deserialize, Serialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Operation {
    pub server_id: String,
    pub operation_id: String,
    pub action: Action,
    pub state: Phase,
    pub reason: Option<String>,
}

#[derive(Deserialize, Serialize, Clone, PartialEq, Eq, Hash)]
#[serde(deny_unknown_fields)]
struct Request {
    actor: String,
    key_digest: [u8; 32],
}

#[derive(Deserialize, Serialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Record {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    initial: bool,
    operation: Operation,
    requests: Vec<Request>,
    deadline: i64,
    completed_at: Option<i64>,
}

#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Intent {
    Automatic,
    Running,
    Stopped,
    Maintenance,
}

#[derive(Deserialize, Serialize, PartialEq, Eq, Clone)]
#[serde(deny_unknown_fields)]
pub struct State {
    server_id: String,
    pub intent: Intent,
    operations: Vec<Record>,
    #[serde(default)]
    attempts: u8,
    #[serde(default)]
    retry_at: i64,
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub recovery: Option<recovery::History>,
}

#[derive(Debug)]
pub enum Reject {
    Conflict,
    Capacity,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Actual {
    Stopped,
    Stopping,
    Starting,
    Unready,
    Ready,
    Unavailable,
}

pub fn valid_actor(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:@-".contains(&b))
}

pub fn valid_operation_id(id: &str) -> bool {
    id.strip_prefix("router-")
        .is_some_and(|s| Uuid::parse_str(s).is_ok_and(|uuid| uuid.to_string() == s))
}

impl State {
    pub fn automatic(id: &str) -> Self {
        Self {
            server_id: id.into(),
            intent: Intent::Automatic,
            operations: Vec::new(),
            attempts: 0,
            retry_at: 0,
            recovery: None,
        }
    }

    pub fn valid_for(&self, id: &str) -> bool {
        if self.server_id != id
            || self.attempts > MAX_ATTEMPTS
            || self
                .recovery
                .as_ref()
                .is_some_and(|history| !history.valid_for(id))
        {
            return false;
        }
        let mut ids = HashSet::new();
        let mut keys = HashSet::new();
        for (index, record) in self.operations.iter().enumerate() {
            let op = &record.operation;
            if op.server_id != id
                || !valid_operation_id(&op.operation_id)
                || !ids.insert(&op.operation_id)
                || record.requests.is_empty()
                || record.deadline <= 0
                || op.state.active() != record.completed_at.is_none()
                || (op.state.active() && index + 1 != self.operations.len())
            {
                return false;
            }
            for request in &record.requests {
                if !valid_actor(&request.actor) || !keys.insert((op.action, request)) {
                    return false;
                }
            }
        }
        let consistent = self.active().is_none_or(|op| {
            matches!(
                (self.intent, op.action),
                (Intent::Running, Action::Start)
                    | (Intent::Stopped, Action::Stop)
                    | (Intent::Maintenance, _)
            )
        });
        consistent && keys.len() <= MAX_ASSOCIATIONS
    }

    pub fn expire(&mut self, now: i64) {
        self.operations.retain(|r| {
            r.initial
                || r.completed_at
                    .is_none_or(|at| now.saturating_sub(at) < RETENTION)
        });
    }

    pub fn lookup(&self, actor: &str, id: &str) -> Option<&Operation> {
        self.operations
            .iter()
            .find(|r| {
                r.operation.operation_id == id && r.requests.iter().any(|req| req.actor == actor)
            })
            .map(|r| &r.operation)
    }

    pub fn active(&self) -> Option<&Operation> {
        self.operations
            .last()
            .map(|r| &r.operation)
            .filter(|op| op.state.active())
    }

    #[cfg(target_os = "linux")]
    pub fn active_deadline(&self) -> Option<i64> {
        self.operations
            .last()
            .filter(|record| record.operation.state.active())
            .map(|record| record.deadline)
    }

    pub fn permits_recovery(&self, now: i64) -> bool {
        matches!(self.intent, Intent::Automatic | Intent::Running)
            && (!self.exhausted() || self.active().is_some() || self.retry_at > now)
            && self
                .operations
                .last()
                .is_none_or(|record| !record.operation.state.active() || record.deadline > now)
    }

    /// Only an idle background tick may use this identity to skip work.
    /// It gives no permission to start, report readiness or route traffic.
    pub fn idle_writer_uid(&self) -> Option<&str> {
        if !matches!(self.intent, Intent::Automatic | Intent::Running)
            || self.active().is_some()
            || self.attempts != 0
            || self.retry_at != 0
        {
            return None;
        }
        let history = self.recovery.as_ref()?;
        let writer = history
            .admitted
            .as_ref()
            .map_or(&history.attempt.previous, |g| &g.target);
        Some(&writer.pod_uid)
    }

    pub fn submit(
        &mut self,
        actor: &str,
        key: &str,
        action: Action,
        now: i64,
    ) -> Result<Operation, Reject> {
        self.expire(now);
        let request = Request {
            actor: actor.to_string(),
            key_digest: Sha256::digest(key.as_bytes()).into(),
        };
        if let Some(record) = self
            .operations
            .iter()
            .find(|r| r.operation.action == action && r.requests.contains(&request))
        {
            return Ok(record.operation.clone());
        }
        if self.intent == Intent::Maintenance || self.active().is_some_and(|op| op.action != action)
        {
            return Err(Reject::Conflict);
        }
        if self
            .operations
            .iter()
            .map(|r| r.requests.len())
            .sum::<usize>()
            >= MAX_ASSOCIATIONS
        {
            return Err(Reject::Capacity);
        }
        if let Some(active) = self
            .operations
            .last_mut()
            .filter(|r| r.operation.state.active())
        {
            active.requests.push(request);
            return Ok(active.operation.clone());
        }
        let (intent, seconds) = match action {
            Action::Start => (Intent::Running, 15 * 60),
            Action::Stop => (Intent::Stopped, 5 * 60),
        };
        self.intent = intent;
        self.reset_attempts();
        let operation = Operation {
            server_id: self.server_id.clone(),
            operation_id: format!("router-{}", Uuid::new_v4()),
            action,
            state: Phase::Queued,
            reason: None,
        };
        self.operations.push(Record {
            initial: false,
            operation: operation.clone(),
            requests: vec![request],
            deadline: now + seconds,
            completed_at: None,
        });
        Ok(operation)
    }

    pub fn target(&self, policy: Policy) -> Option<Action> {
        match self.intent {
            Intent::Maintenance => None,
            Intent::Stopped => Some(Action::Stop),
            Intent::Running | Intent::Automatic if policy == Policy::AlwaysOn => {
                Some(Action::Start)
            }
            _ => self.active().map(|op| op.action),
        }
    }

    pub fn interrupt(&mut self, now: i64) {
        self.complete(Phase::Interrupted, "maintenance", now);
    }

    fn complete(&mut self, phase: Phase, reason: &str, now: i64) {
        if let Some(active) = self
            .operations
            .last_mut()
            .filter(|r| r.operation.state.active())
        {
            active.operation.state = phase;
            active.operation.reason = Some(reason.to_owned());
            active.completed_at = Some(now);
        }
    }

    fn reset_attempts(&mut self) {
        self.attempts = 0;
        self.retry_at = 0;
    }

    pub fn exhausted(&self) -> bool {
        self.attempts >= MAX_ATTEMPTS
    }

    /// Record the next attempt before issuing a scale request. A later tick observes
    /// the actual replica count even if the controller lost the previous response.
    pub fn advance(&mut self, action: Action, actual: Actual, now: i64) -> Option<Action> {
        if let Some(record) = self
            .operations
            .last_mut()
            .filter(|r| r.operation.state.active())
        {
            if now >= record.deadline {
                let reason = match action {
                    Action::Start => "startup_timeout",
                    Action::Stop => "stop_timeout",
                };
                self.complete(Phase::Failed, reason, now);
                self.attempts = MAX_ATTEMPTS;
                self.retry_at = 0;
                return None;
            }
            record.operation.state = Phase::Running;
        }
        let done = match (action, actual) {
            (Action::Start, Actual::Ready) => Some("ready"),
            (Action::Stop, Actual::Stopped) => Some("stopped"),
            _ => None,
        };
        if let Some(reason) = done {
            self.complete(Phase::Succeeded, reason, now);
            self.reset_attempts();
            return None;
        }
        let scale_needed = matches!(
            (action, actual),
            (Action::Start, Actual::Stopped)
                | (
                    Action::Stop,
                    Actual::Starting | Actual::Unready | Actual::Ready
                )
        );
        if (!scale_needed && actual != Actual::Unavailable) || now < self.retry_at {
            return None;
        }
        if self.exhausted() {
            self.complete(Phase::Failed, "retry_exhausted", now);
            return None;
        }
        self.retry_at = now + (2_i64 << self.attempts);
        self.attempts += 1;
        scale_needed.then_some(action)
    }
}

#[cfg(test)]
mod tests;
