use std::time::{Duration, Instant};

pub const LEASE_DURATION: Duration = Duration::from_secs(30);
const RENEWAL_DEADLINE: Duration = Duration::from_secs(10);
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Default)]
pub struct Candidate {
    observed: Option<(String, String, Instant)>,
}

impl Candidate {
    /// Measure a quiet interval locally. A foreign renewTime depends on another clock.
    pub fn expired(&mut self, uid: &str, version: &str, now: Instant) -> bool {
        if let Some((last_uid, last_version, since)) = &self.observed
            && last_uid == uid
            && last_version == version
        {
            return now.duration_since(*since) >= LEASE_DURATION;
        }
        self.observed = Some((uid.to_owned(), version.to_owned(), now));
        false
    }
}

#[derive(Clone, Copy)]
pub struct Deadline(pub Instant);

impl Deadline {
    pub fn new(started: Instant) -> Self {
        Self(started + RENEWAL_DEADLINE)
    }

    pub fn permits(&self, now: Instant) -> bool {
        now + REQUEST_TIMEOUT < self.0
    }

    pub fn renew(&mut self, started: Instant, now: Instant) -> bool {
        let next = Self::new(started);
        if now >= self.0 || !next.permits(now) {
            return false;
        }
        *self = next;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observing_a_changed_version_restarts_the_full_takeover_wait() {
        let t = Instant::now();
        let mut candidate = Candidate::default();
        assert!(!candidate.expired("lease", "8", t));
        assert!(!candidate.expired("lease", "8", t + Duration::from_secs(29)));
        assert!(!candidate.expired("lease", "9", t + Duration::from_secs(30)));
        assert!(!candidate.expired("lease", "9", t + Duration::from_secs(59)));
        assert!(candidate.expired("lease", "9", t + Duration::from_secs(60)));
        assert!(!candidate.expired("recreated", "9", t + Duration::from_secs(61)));
    }

    #[test]
    fn a_slow_or_expired_renewal_cannot_authorize_more_writes() {
        let t = Instant::now();
        let mut deadline = Deadline::new(t);
        assert!(deadline.permits(t));
        assert!(!deadline.permits(t + Duration::from_secs(8)));
        assert!(deadline.renew(t + Duration::from_secs(3), t + Duration::from_secs(4)));
        assert!(deadline.permits(t + Duration::from_secs(8)));
        assert!(!deadline.renew(t + Duration::from_secs(8), t + Duration::from_secs(15)));
        assert!(!deadline.permits(t + Duration::from_secs(15)));
    }
}
