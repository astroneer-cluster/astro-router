use super::{Session, stats};
use crate::domain::{
    acl::enforcement::{Gate, Lease},
    traffic::Closed,
};
use std::{
    collections::HashMap,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    net::UdpSocket,
    sync::{mpsc, oneshot},
    time::sleep_until,
};

mod delivery;
#[cfg(test)]
mod tests;
pub(super) use delivery::run;

#[derive(Clone, Default)]
pub(super) struct Access(Option<Arc<Mutex<Gate>>>);

impl Access {
    fn allows(&self, peer: SocketAddr) -> bool {
        self.0
            .as_ref()
            .is_none_or(|g| g.lock().unwrap().allows(peer.ip()))
    }

    // Hold the same short critical section as policy replacement through the
    // nonblocking socket operation. No lock spans a readiness wait.
    pub(super) fn guarded<T>(
        &self,
        peer: SocketAddr,
        send: impl FnOnce() -> io::Result<T>,
    ) -> io::Result<T> {
        let Some(gate) = &self.0 else {
            return send();
        };
        let mut gate = gate.lock().unwrap();
        if !gate.allows(peer.ip()) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        send()
    }

    pub(super) async fn send(
        &self,
        socket: &UdpSocket,
        peer: SocketAddr,
        payload: &[u8],
        reply: bool,
    ) -> io::Result<usize> {
        if self.0.is_none() {
            return if reply {
                socket.send_to(payload, peer).await
            } else {
                socket.send(payload).await
            };
        }
        loop {
            socket.writable().await?;
            let result = self.guarded(peer, || {
                if reply {
                    socket.try_send_to(payload, peer)
                } else {
                    socket.try_send(payload)
                }
            });
            match result {
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => continue,
                other => return other,
            }
        }
    }
}

pub(super) struct Update {
    pub(super) lease: Option<Lease>,
    pub(super) applied: oneshot::Sender<()>,
}

pub(super) type Sender = mpsc::Sender<Update>;

pub(super) struct Controller {
    id: String,
    updates: mpsc::Receiver<Update>,
    access: Access,
    deadline: Option<Instant>,
    report: Instant,
    admitted: u64,
    denied: u64,
    expired: u64,
}

pub(super) fn channel(id: &str) -> (Sender, Controller) {
    let (sender, updates) = mpsc::channel(1);
    (
        sender,
        Controller {
            id: id.to_owned(),
            updates,
            access: Access(Some(Arc::default())),
            deadline: None,
            report: Instant::now() + Duration::from_secs(10),
            admitted: 0,
            denied: 0,
            expired: 0,
        },
    )
}

pub(super) async fn event(controller: &mut Option<Controller>) -> io::Result<Option<Update>> {
    let Some(c) = controller else {
        return std::future::pending().await;
    };
    let wake = c.deadline.unwrap_or(c.report).min(c.report);
    tokio::select! {
        biased;
        _=sleep_until(wake.into())=>Ok(None),
        update=c.updates.recv()=>update.map(Some).ok_or_else(||io::ErrorKind::BrokenPipe.into()),
    }
}

impl Controller {
    pub(super) fn access(&self) -> Access {
        self.access.clone()
    }

    pub(super) fn admit(&mut self, peer: SocketAddr) -> bool {
        let allowed = self.access.allows(peer);
        let count = if allowed {
            &mut self.admitted
        } else {
            &mut self.denied
        };
        *count = count.saturating_add(1);
        allowed
    }

    pub(super) async fn apply(
        &mut self,
        update: Option<Update>,
        flows: &mut HashMap<SocketAddr, Session>,
        stats: Option<&stats::Counters>,
    ) {
        // Expire the previous policy first even if a renewal races the timer.
        let mut revoked = Vec::new();
        let receipt = {
            let mut gate = self.access.0.as_ref().unwrap().lock().unwrap();
            let (elapsed, next) = gate.expire();
            self.expired = self.expired.saturating_add(elapsed);
            self.deadline = next;
            for peer in flows.keys() {
                if !gate.allows(peer.ip()) {
                    revoked.push(*peer);
                }
            }
            if let Some(update) = update {
                gate.replace(update.lease);
                self.deadline = gate.expire().1;
                for peer in flows.keys() {
                    if !gate.allows(peer.ip()) {
                        revoked.push(*peer);
                    }
                }
                Some(update.applied)
            } else {
                None
            }
        };
        let mut stopped = Vec::new();
        for peer in revoked {
            if let Some(session) = flows.remove(&peer) {
                session.worker.abort();
                if let (Some(c), Some(p)) = (stats, &session.flow.packets) {
                    c.close(p, Closed::Disconnected);
                }
                if let Some(done) = session.stopped {
                    stopped.push(done);
                }
            }
        }
        for done in stopped {
            let _ = done.await;
        }
        if let Some(applied) = receipt {
            let _ = applied.send(());
        }
        if Instant::now() >= self.report {
            let revision = self.access.0.as_ref().unwrap().lock().unwrap().revision();
            eprintln!(
                "astro-router: acl server={} applied_revision={} admitted={} denied={} expired={}",
                self.id,
                revision.unwrap_or(0),
                self.admitted,
                self.denied,
                self.expired
            );
            self.report = Instant::now() + Duration::from_secs(10);
        }
    }
}
