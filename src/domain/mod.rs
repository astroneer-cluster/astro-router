use chrono::{DateTime, FixedOffset};
use serde::{Deserialize, Deserializer};

pub mod acl;
pub mod delivery;
pub mod election;
pub mod lifecycle;
pub mod registry;
pub mod reservations;
pub mod traffic;

const MAX_SAMPLE_AGE_MS: u64 = 30_000;

pub(crate) fn valid_key(key: &str) -> bool {
    (1..=128).contains(&key.len()) && key.bytes().all(|b| b.is_ascii_graphic())
}

// Optional fields may be omitted, but a present field must never be null.
pub(crate) fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(PartialEq, Eq)]
pub struct GameInstance {
    server_id: String,
    pub(crate) pod_uid: String,
    pub(crate) game_started_at: DateTime<FixedOffset>,
}

impl GameInstance {
    pub fn new(
        server_id: &str,
        pod_uid: &str,
        game_started_at: &str,
    ) -> Result<Self, &'static str> {
        if !valid_server_id(server_id) {
            return Err("invalid server ID");
        }
        if pod_uid.trim().is_empty() {
            return Err("missing Pod UID");
        }
        let game_started_at =
            DateTime::parse_from_rfc3339(game_started_at).map_err(|_| "invalid game start time")?;
        Ok(Self {
            server_id: server_id.to_owned(),
            pod_uid: pod_uid.to_owned(),
            game_started_at,
        })
    }

    pub fn server_id(&self) -> &str {
        &self.server_id
    }
}

pub(crate) fn valid_server_id(id: &str) -> bool {
    id.len() <= 40
        && id != "servers"
        && id.starts_with(|c: char| c.is_ascii_lowercase())
        && !id.ends_with('-')
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

#[derive(Deserialize)]
pub struct CheckerStatus {
    pod_uid: String,
    #[serde(flatten)]
    sample: CheckerSample,
}

#[derive(Deserialize)]
pub(crate) struct CheckerSample {
    server_id: String,
    local: LocalStatus,
    world: Option<World>,
}

#[derive(Deserialize)]
struct LocalStatus {
    state: String,
    udp_bound: bool,
    rcon_responded: bool,
    probe_started_at: Option<String>,
    checked_at: Option<String>,
    sample_age_ms: Option<u64>,
}

#[derive(Deserialize)]
struct World {
    name: Option<String>,
}

#[derive(PartialEq, Eq)]
pub enum Observation {
    Mismatch,
    Waiting,
    Stale,
    Loading,
    Unhealthy,
    Ready,
}

impl CheckerStatus {
    pub(crate) fn account_for_delay(&mut self, delay: std::time::Duration) {
        if let Some(age) = &mut self.sample.local.sample_age_ms {
            *age = age.saturating_add(delay.as_millis().try_into().unwrap_or(u64::MAX));
        }
    }

    pub fn ready_for(&self, game: &GameInstance) -> bool {
        self.observation(game) == Observation::Ready
    }

    pub fn checked_at(&self) -> Option<String> {
        self.sample
            .local
            .checked_at
            .as_ref()
            .filter(|time| DateTime::parse_from_rfc3339(time).is_ok())
            .cloned()
    }

    pub fn observation(&self, game: &GameInstance) -> Observation {
        if self.pod_uid != game.pod_uid {
            return Observation::Mismatch;
        }
        self.sample
            .observation(game.server_id(), game.game_started_at)
    }
}

impl CheckerSample {
    #[cfg(target_os = "linux")]
    pub(crate) fn compose_reason(
        &self,
        server_id: &str,
        started_at: DateTime<FixedOffset>,
    ) -> &'static str {
        let now: DateTime<chrono::Utc> = std::time::SystemTime::now().into();
        if self
            .local
            .checked_at
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .is_some_and(|end| end > now)
        {
            return "stale_sample";
        }
        match self.observation(server_id, started_at) {
            Observation::Mismatch => "checker_mismatch",
            Observation::Stale => "stale_sample",
            Observation::Ready => "ready",
            _ if self.local.udp_bound && !self.local.rcon_responded => "rcon_unavailable",
            _ => "game_unready",
        }
    }

    pub(crate) fn observation(
        &self,
        server_id: &str,
        started_at: DateTime<FixedOffset>,
    ) -> Observation {
        if self.server_id != server_id {
            return Observation::Mismatch;
        }
        if self.local.checked_at.is_none() {
            return Observation::Waiting;
        }
        if !self.local.is_current(started_at) {
            return Observation::Stale;
        }
        if self.local.state == "starting" {
            return Observation::Loading;
        }
        if self.local.state != "ready" || !self.local.udp_bound || !self.local.rcon_responded {
            return Observation::Unhealthy;
        }
        if self
            .world
            .as_ref()
            .and_then(|w| w.name.as_ref())
            .is_none_or(|name| name.trim().is_empty())
        {
            return Observation::Loading;
        }
        Observation::Ready
    }
}

impl LocalStatus {
    fn is_current(&self, game_started_at: DateTime<FixedOffset>) -> bool {
        let parse = |value: &str| DateTime::parse_from_rfc3339(value).ok();
        let Some(start) = self.probe_started_at.as_deref().and_then(parse) else {
            return false;
        };
        let Some(end) = self.checked_at.as_deref().and_then(parse) else {
            return false;
        };
        game_started_at < start
            && start <= end
            && self
                .sample_age_ms
                .is_some_and(|age| age <= MAX_SAMPLE_AGE_MS)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    const GAME_START: &str = "2026-12-19T00:00:01Z";

    fn observation() -> Value {
        json!({
            "server_id": "factory-2",
            "pod_uid": "pod-123",
            "local": {
                "state": "ready",
                "udp_bound": true,
                "rcon_responded": true,
                "probe_started_at": "2026-12-19T00:00:02Z",
                "checked_at": "2026-12-19T00:00:03Z",
                "sample_age_ms": 30000,
            },
            "world": { "name": "World 1" }
        })
    }

    fn ready(response: Value) -> bool {
        let instance = GameInstance::new("factory-2", "pod-123", GAME_START).unwrap();
        let status: CheckerStatus = serde_json::from_value(response).unwrap();
        status.ready_for(&instance)
    }

    #[test]
    fn accepts_a_matching_world_at_the_age_limit() {
        assert!(ready(observation()));
    }

    #[test]
    fn rejects_different_servers_replaced_pods_and_missing_worlds() {
        for (key, value) in [
            ("server_id", json!("another")),
            ("pod_uid", json!("old-pod")),
            ("world", Value::Null),
            ("world", json!({})),
            ("world", json!({"name": "  "})),
        ] {
            let mut response = observation();
            response[key] = value;
            assert!(!ready(response), "{key}");
        }
    }

    #[test]
    fn rejects_unhealthy_stale_incomplete_or_inconsistent_samples() {
        for (key, value) in [
            ("state", json!("starting")),
            ("state", json!("degraded")),
            ("udp_bound", json!(false)),
            ("rcon_responded", json!(false)),
            ("sample_age_ms", json!(30001)),
            ("sample_age_ms", Value::Null),
            ("probe_started_at", Value::Null),
            ("checked_at", Value::Null),
            ("checked_at", json!("tomorrow")),
            ("probe_started_at", json!("not a timestamp")),
            ("checked_at", json!(GAME_START)),
            ("probe_started_at", json!(GAME_START)),
            // A probe that started before the game restarted may finish afterwards.
            ("probe_started_at", json!("2026-12-19T09:00:00+09:00")),
        ] {
            let mut response = observation();
            response["local"][key] = value;
            assert!(!ready(response), "{key}");
        }
    }

    #[test]
    fn validates_server_labels_and_required_identity_fields() {
        for bad_id in [
            "",
            "servers",
            "1game",
            "-game",
            "game-",
            "Game",
            "a.b",
            "a/b",
            "a:1",
            "a@b",
            &"a".repeat(41),
        ] {
            assert!(
                GameInstance::new(bad_id, "pod", GAME_START).is_err(),
                "{bad_id}"
            );
        }
        assert!(GameInstance::new("a", "pod", GAME_START).is_ok());
        assert!(GameInstance::new(&"a".repeat(40), "pod", GAME_START).is_ok());
        assert!(GameInstance::new("factory", "  ", GAME_START).is_err());
        assert!(GameInstance::new("factory", "pod", "invalid").is_err());
    }
}
