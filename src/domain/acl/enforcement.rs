use super::{Mode, Policy, timestamp};
use std::{
    net::IpAddr,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

struct Network {
    base: u32,
    mask: u32,
    expiry: Option<Duration>,
}

pub struct Lease {
    pub revision: u64,
    deadline: Instant,
    mode: Mode,
    networks: Vec<Network>,
}

impl Lease {
    pub fn mounted(generation: u64, deadline: Instant) -> Self {
        Self {
            revision: generation,
            deadline,
            mode: Mode::Open,
            networks: vec![],
        }
    }

    /// Only compile a route after validating the binding and the entire policy.
    pub fn compile(policy: &Policy, deadline: Instant) -> Option<Self> {
        let mut networks = Vec::new();
        for entry in &policy.entries {
            let (address, bits) = entry.cidr.split_once('/')?;
            let prefix = bits.parse::<u32>().ok()?;
            if !(1..=32).contains(&prefix) {
                return None;
            }
            let expiry = match entry.expires_at.as_deref() {
                None => None,
                Some(value) => Some(Duration::from_secs(timestamp(value)?.max(0) as u64)),
            };
            networks.push(Network {
                base: u32::from(address.parse::<std::net::Ipv4Addr>().ok()?),
                mask: u32::MAX << (32 - prefix),
                expiry,
            });
        }
        Some(Self {
            revision: policy.desired_revision,
            deadline,
            mode: policy.mode,
            networks,
        })
    }

    fn admits(&self, address: IpAddr, now: Instant, wall: Duration) -> bool {
        let IpAddr::V4(ip) = address else {
            return false;
        };
        now < self.deadline
            && (self.mode == Mode::Open
                || self.networks.iter().any(|r| {
                    u32::from(ip) & r.mask == r.base && r.expiry.is_none_or(|expiry| wall < expiry)
                }))
    }
}

/// Preserve the wall-clock high-water mark across renewals. Moving the clock
/// backward cannot revive a timed grant or stretch the monotonic control lease.
pub struct Gate {
    lease: Option<Lease>,
    observed: Instant,
    wall: Duration,
}

impl Default for Gate {
    fn default() -> Self {
        Self {
            lease: None,
            observed: Instant::now(),
            wall: Duration::ZERO,
        }
    }
}

impl Gate {
    fn advance(&mut self, now: Instant, wall: Duration) {
        self.wall = wall.max(self.wall.saturating_add(now.duration_since(self.observed)));
        self.observed = now;
    }

    fn sample(&mut self) {
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or(Duration::MAX);
        self.advance(Instant::now(), wall);
    }

    pub fn allows(&mut self, ip: IpAddr) -> bool {
        self.sample();
        self.lease
            .as_ref()
            .is_some_and(|lease| lease.admits(ip, self.observed, self.wall))
    }

    pub fn replace(&mut self, lease: Option<Lease>) {
        self.lease = lease;
    }

    pub fn revision(&mut self) -> Option<u64> {
        self.sample();
        self.lease
            .as_ref()
            .filter(|l| l.deadline > self.observed)
            .map(|l| l.revision)
    }

    /// Remove elapsed grants once and wake at the next entry or lease deadline.
    pub fn expire(&mut self) -> (u64, Option<Instant>) {
        self.sample();
        let Some(lease) = &mut self.lease else {
            return (0, None);
        };
        if lease.deadline <= self.observed {
            self.lease = None;
            return (1, None);
        }
        let count = lease.networks.len();
        let mut next = lease.deadline;
        lease.networks.retain(|network| {
            let Some(expiry) = network.expiry else {
                return true;
            };
            if expiry <= self.wall {
                return false;
            }
            if let Some(deadline) = self.observed.checked_add(expiry - self.wall) {
                next = next.min(deadline);
            }
            true
        });
        ((count - lease.networks.len()) as u64, Some(next))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::acl::Entry;

    #[test]
    fn cidr_boundaries_overlap_expiry_and_clock_rollback() {
        let mut policy = Policy {
            server_id: "factory".into(),
            binding_id: "test".into(),
            listener_port: 8777,
            mode: Mode::Allowlist,
            entries: vec![],
            desired_revision: 1,
        };
        for (cidr, expiry) in [
            ("198.51.100.8/29", Some("2030-01-01T00:00:00Z")),
            ("198.51.100.10/32", None),
        ] {
            policy.entries.push(Entry {
                entry_id: "test".into(),
                cidr: cidr.into(),
                expires_at: expiry.map(String::from),
            });
        }
        let now = Instant::now();
        let deadline = now + Duration::from_secs(15);
        let lease = Lease::compile(&policy, deadline).unwrap();
        let expiry = Duration::from_secs(timestamp("2030-01-01T00:00:00Z").unwrap() as u64);
        let source = |n| IpAddr::from([198, 51, 100, n]);
        for i in 7..=16 {
            assert_eq!(
                lease.admits(source(i), now, expiry - Duration::from_secs(1)),
                (8..=15).contains(&i)
            );
            assert_eq!(lease.admits(source(i), now, expiry), i == 10);
            assert!(!lease.admits(source(i), deadline, expiry));
        }
        let mut gate = Gate::default();
        gate.advance(now, expiry);
        gate.advance(now + Duration::from_secs(1), Duration::ZERO);
        assert!(gate.wall >= expiry + Duration::from_secs(1));
        assert!(!lease.admits(source(8), now, gate.wall));
        policy.mode = Mode::Open;
        let open = Lease::compile(&policy, deadline).unwrap();
        assert!(open.admits(source(7), now, expiry));
        assert!(!open.admits(source(7), deadline, expiry));
    }
}
