use super::{Unavailable, lifecycle::now};
use crate::domain::{
    acl::{
        Command, Error, Policy, State,
        delivery::{Coverage, Instance, Route, Snapshot, Status},
    },
    delivery::Relay,
    registry::{Registry, Server},
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex, RwLock},
    task::JoinSet,
    time::timeout,
};

pub trait Store: Send + Sync + 'static {
    type Version: Send;
    fn read(
        &self,
        server: &Server,
    ) -> impl Future<Output = Result<(State, Self::Version), Unavailable>> + Send;
    fn write(
        &self,
        server: &Server,
        state: &State,
        version: Self::Version,
    ) -> impl Future<Output = Result<(), Unavailable>> + Send;
    fn instance(
        &self,
        relay: &Relay,
        registry: &Registry,
        node: &str,
    ) -> impl Future<Output = Result<Option<(Instance, bool)>, Unavailable>> + Send;
}

pub struct Control<S> {
    store: Arc<S>,
    registry: Registry,
    node: String,
    coverage: Mutex<Coverage>,
    // Snapshot reads are exclusive with commits. Independent writers use
    // Kubernetes resourceVersion checks and may proceed concurrently.
    commits: RwLock<()>,
}

impl<S: Store> Control<S> {
    pub fn new(store: S, registry: Registry, node: String) -> Self {
        Self {
            store: Arc::new(store),
            registry,
            node,
            coverage: Mutex::new(Coverage::new(Instant::now())),
            commits: RwLock::new(()),
        }
    }

    pub async fn policy(
        &self,
        server: &Server,
        command: Option<&Command>,
    ) -> Result<(Policy, Status), Error> {
        let policy = match command {
            Some(command) => self.submit(server, command).await?,
            None => {
                self.store
                    .read(server)
                    .await
                    .map_err(|_| Error::Unavailable)?
                    .0
                    .policy
            }
        };
        let current = self.coverage.lock().await.current().cloned();
        let ready = if let Some(instance) = current {
            self.store
                .instance(&instance.pod, &self.registry, &self.node)
                .await
                .ok()
                .flatten()
                .filter(|(_, ready)| *ready)
                .map(|(instance, _)| instance)
        } else {
            None
        };
        let status = self
            .coverage
            .lock()
            .await
            .status(&policy, ready.as_ref(), Instant::now());
        Ok((policy, status))
    }

    async fn submit(&self, server: &Server, command: &Command) -> Result<Policy, Error> {
        let _guard = self.commits.read().await;
        // A conflict or lost response may already have committed this exact key.
        // Reread and reevaluate the original command without rebasing it.
        for attempt in 0..=2 {
            let (mut state, version) = self
                .store
                .read(server)
                .await
                .map_err(|_| Error::Unavailable)?;
            let original = state.policy.desired_revision;
            if !state.mutate(command, now())? {
                return Ok(state.policy);
            }
            if attempt == 2 {
                break;
            }
            if state.policy.desired_revision != original {
                self.coverage.lock().await.invalidate(&server.server_id);
            }
            if self.store.write(server, &state, version).await.is_ok() {
                return Ok(state.policy);
            }
        }
        Err(Error::Unavailable)
    }

    pub async fn authenticate(&self, relay: &Relay) -> Result<Option<Instance>, Unavailable> {
        Ok(self
            .store
            .instance(relay, &self.registry, &self.node)
            .await?
            .map(|(instance, _)| instance))
    }

    pub async fn snapshot(&self, instance: Instance) -> Snapshot {
        let _guard = self.commits.write().await;
        let mut reads = JoinSet::new();
        for server in self
            .registry
            .servers()
            .filter(|s| s.ip_acl_binding_id.is_some() && s.recovery.is_none())
        {
            let store = self.store.clone();
            let server = server.clone();
            reads.spawn(async move {
                let (state, _) = store.read(&server).await.ok()?;
                Some(Route::new(&server, state.policy))
            });
        }
        // Withdraw missing and slow assignments. Keep healthy worlds renewing
        // inside the five-second client request budget.
        let mut routes = Vec::new();
        let _ = timeout(Duration::from_secs(2), async {
            while let Some(result) = reads.join_next().await {
                if let Ok(Some(route)) = result {
                    routes.push(route);
                }
            }
        })
        .await;
        routes.sort_by_key(|r| r.policy.listener_port);
        self.coverage
            .lock()
            .await
            .issue(instance, routes, Instant::now())
    }

    pub async fn ack(&self, instance: &Instance, id: &str, receipt: &str) -> bool {
        self.coverage
            .lock()
            .await
            .ack(instance, id, receipt, Instant::now())
    }
}

#[cfg(test)]
mod tests;
