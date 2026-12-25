use crate::domain::traffic::{Closed, Flow, LimitDrops, Listener, RECENT};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::time::sleep;

#[derive(Clone, Default)]
pub(super) struct Listeners(Arc<Mutex<Vec<Weak<Counters>>>>);

impl Listeners {
    pub(super) fn listen(&self, id: &str, port: u16, revision: Option<String>) -> Arc<Counters> {
        let counters = Arc::new(Counters {
            server_id: id.into(),
            listener_port: port,
            route_revision: revision,
            state: Mutex::default(),
        });
        let mut listeners = self.0.lock().unwrap();
        listeners.retain(|l| l.strong_count() > 0);
        listeners.push(Arc::downgrade(&counters));
        counters
    }

    pub(super) fn snapshot(&self) -> Vec<Listener> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
            .map(|c| c.snapshot())
            .collect()
    }

    pub(super) async fn report(self, client: reqwest::Client) {
        let url = "https://astro-router-control.astro-router.svc:8445/internal/relay/stats";
        loop {
            sleep(Duration::from_secs(10)).await;
            let Ok(bytes) = serde_json::to_vec(&self.snapshot()) else {
                continue;
            };
            // Delivery is best effort and independent of the route refresh task.
            let _ = client
                .post(url)
                .header("content-type", "application/json")
                .body(bytes)
                .send()
                .await;
        }
    }
}

pub(super) struct Counters {
    server_id: String,
    listener_port: u16,
    route_revision: Option<String>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    next_id: u64,
    active: BTreeMap<u64, Arc<Packets>>,
    recent: VecDeque<Flow>,
    limit_drops: LimitDrops,
}

impl Counters {
    pub(super) fn reject(&self, which: impl FnOnce(&mut LimitDrops) -> &mut u64) {
        let mut state = self.state.lock().unwrap();
        let count = which(&mut state.limit_drops);
        *count = count.saturating_add(1);
    }

    pub(super) fn open(&self) -> Arc<Packets> {
        let mut state = self.state.lock().unwrap();
        state.next_id += 1;
        let id = state.next_id;
        let packets = Arc::new(Packets {
            id,
            ..Packets::default()
        });
        packets.from_client.fetch_add(1, Relaxed);
        state.active.insert(id, packets.clone());
        packets
    }

    pub(super) fn close(&self, packets: &Packets, reason: Closed) {
        let mut state = self.state.lock().unwrap();
        state.active.remove(&packets.id);
        if state.recent.len() == RECENT {
            state.recent.pop_front();
        }
        state.recent.push_back(packets.sample(Some(reason)));
    }

    fn snapshot(&self) -> Listener {
        let state = self.state.lock().unwrap();
        Listener {
            server_id: self.server_id.clone(),
            listener_port: self.listener_port,
            route_revision: self.route_revision.clone(),
            limit_drops: state.limit_drops,
            flows: state
                .active
                .values()
                .map(|p| p.sample(None))
                .chain(state.recent.iter().cloned())
                .collect(),
        }
    }
}

#[derive(Default)]
pub(super) struct Packets {
    id: u64,
    pub(super) from_client: AtomicU64,
    pub(super) to_game: AtomicU64,
    pub(super) from_game: AtomicU64,
    pub(super) to_client: AtomicU64,
    pub(super) queue_full: AtomicU64,
}

impl Packets {
    fn sample(&self, closed: Option<Closed>) -> Flow {
        let mut flow = Flow {
            id: self.id,
            from_client: self.from_client.load(Relaxed),
            to_game: self.to_game.load(Relaxed),
            from_game: self.from_game.load(Relaxed),
            to_client: self.to_client.load(Relaxed),
            queue_full: self.queue_full.load(Relaxed),
            unsent: 0,
            closed,
        };
        if closed.is_some() {
            // Only reconcile after the receiver closes. In-flight data is not a loss.
            flow.unsent = flow
                .from_client
                .saturating_sub(flow.to_game)
                .saturating_sub(flow.queue_full)
                .saturating_add(flow.from_game.saturating_sub(flow.to_client));
        }
        flow
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_accounts_for_unsent_packets_and_caps_retention() {
        let listeners = Listeners::default();
        let listener = listeners.listen("factory", 18777, None);
        for _ in 0..RECENT + 2 {
            let flow = listener.open();
            flow.from_client.fetch_add(3, Relaxed);
            flow.queue_full.fetch_add(1, Relaxed);
            flow.to_game.fetch_add(1, Relaxed);
            assert_eq!(listeners.snapshot()[0].flows[0].unsent, 0);
            listener.close(&flow, Closed::SendGame);
        }
        let sample = listeners.snapshot();
        let flows = &sample[0].flows;
        assert_eq!(flows.len(), RECENT);
        assert_eq!(flows[0].id, 3);
        assert_eq!(flows[0].queue_full, 1);
        assert_eq!(flows[0].unsent, 2);
    }
}
