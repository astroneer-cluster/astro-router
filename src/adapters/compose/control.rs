use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use tokio::{
    runtime::Handle,
    signal::unix::{SignalKind, signal},
    task::JoinSet,
    time::sleep,
};

use super::{Project, Registry};
use crate::{
    application::lifecycle::now,
    domain::lifecycle::{Action, Actual, Intent, State},
};

mod socket;
mod store;
use store::Store;

pub fn initialize(id: &str) -> Result<(), &'static str> {
    let project = Registry::load()?.select(id)?;
    let store = Store::lock(true)?;
    let _lock = project.lock()?;
    project.verify_services()?;
    store.initialize(&project)
}

struct Worker {
    project: Project,
    store: Arc<Store>,
    state_lock: Mutex<()>,
    observation_lock: tokio::sync::Mutex<()>,
    stopping: Arc<AtomicBool>,
}

impl Worker {
    fn new(project: Project, store: Arc<Store>, stopping: Arc<AtomicBool>) -> Self {
        Self {
            project,
            store,
            stopping,
            state_lock: Mutex::new(()),
            observation_lock: tokio::sync::Mutex::new(()),
        }
    }

    fn registered(&self, registry: Registry) -> Result<bool, &'static str> {
        let Ok(registered) = registry.select(&self.project.server_id) else {
            return Ok(false);
        };
        if registered.directory.as_os_str() != self.project.directory.as_os_str() {
            return Err("Compose registration changed");
        }
        Ok(true)
    }

    fn require_registration(&self) -> Result<(), &'static str> {
        self.registered(Registry::load()?)?
            .then_some(())
            .ok_or("unknown Compose server")
    }

    async fn observe(&self, action: Action) -> Result<Actual, &'static str> {
        self.project.verify_services()?;
        let runtime = self.project.inspect()?;
        runtime.check_transition(action)?;
        match action {
            Action::Stop if runtime.reached(action) => Ok(Actual::Stopped),
            Action::Stop => Ok(Actual::Unready),
            Action::Start if !runtime.reached(action) => Ok(Actual::Stopped),
            Action::Start if matches!(self.project.observe().await, Ok("ready")) => {
                Ok(Actual::Ready)
            }
            Action::Start => Ok(Actual::Unready),
        }
    }

    async fn reconcile(&self) -> Result<(), &'static str> {
        let record = self.store.load(&self.project)?;
        let Some(operation) = record.lifecycle.active() else {
            return Ok(());
        };
        let action = operation.action;
        let deadline = record
            .lifecycle
            .active_deadline()
            .ok_or("missing operation deadline")?;
        // Give a waiting worker priority over the next status probe. The
        // project file lock still excludes other processes and orphaned commands.
        let _observation = self.observation_lock.lock().await;
        let lock = if record.lifecycle.intent == Intent::Maintenance {
            Err("maintenance")
        } else if deadline <= now() {
            Err("expired operation")
        } else {
            self.require_registration()
                .and_then(|_| self.project.lock())
        };
        // An unknown observation advances the absolute deadline without
        // authorizing a mutation or spending an attempt.
        let observation = match &lock {
            Ok(_) => self.observe(action).await.and_then(|actual| {
                self.require_registration()?;
                Ok(actual)
            }),
            Err(error) => Err(*error),
        };
        // Reload under the same lock as submission. A new key can join
        // while the worker is inspecting Docker or waiting for the checker.
        let guard = self
            .state_lock
            .lock()
            .map_err(|_| "Compose state lock failed")?;
        if self.stopping.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut current = self.store.load(&self.project)?;
        if current.lifecycle.intent == Intent::Maintenance {
            current.lifecycle.interrupt(now());
            return self.store.save(&self.project, &current);
        }
        if current.lifecycle.active().map(|op| &op.operation_id) != Some(&operation.operation_id) {
            return Ok(());
        }
        let previous = current.lifecycle.clone();
        let mutation =
            current
                .lifecycle
                .advance(action, observation.unwrap_or(Actual::Stopping), now());
        if current.lifecycle != previous {
            self.store.save(&self.project, &current)?;
        }
        drop(guard);
        if let Some(target) = mutation
            && !self.stopping.load(Ordering::Acquire)
        {
            self.project
                .transition(target, &lock?, deadline.saturating_sub(now()))?;
        }
        observation.map(|_| ())
    }

    async fn run(self: Arc<Self>) -> Result<(), &'static str> {
        let mut failure = None;
        loop {
            let worker = self.clone();
            // Docker commands can block until their own deadlines. Other
            // projects and the request listener must keep making progress.
            let result =
                tokio::task::spawn_blocking(move || Handle::current().block_on(worker.reconcile()))
                    .await
                    .map_err(|_| "Compose worker failed")?;
            if let Err(error) = result
                && failure != Some(error)
            {
                eprintln!("astro-router: {}: {error}", self.project.server_id);
            }
            failure = result.err();
            sleep(Duration::from_secs(1)).await;
        }
    }
}

pub async fn run() -> Result<(), &'static str> {
    let store = Arc::new(Store::lock(false)?);
    let stopping = Arc::new(AtomicBool::new(false));
    let mut terminate = signal(SignalKind::terminate()).map_err(|_| "cannot handle termination")?;
    let mut interrupt =
        signal(SignalKind::interrupt()).map_err(|_| "cannot handle interruption")?;
    let registry = Registry::load()?;
    let endpoint = socket::Endpoint::bind()?;
    let mut workers = HashMap::new();
    let mut tasks = JoinSet::new();
    for project in registry.projects {
        let worker = Arc::new(Worker::new(project, store.clone(), stopping.clone()));
        workers.insert(worker.project.server_id.clone(), worker.clone());
        tasks.spawn(worker.run());
    }
    let result = tokio::select! {
        _ = terminate.recv() => Ok(()),
        _ = interrupt.recv() => Ok(()),
        result = endpoint.serve(workers) => result,
        Some(_) = tasks.join_next() => Err("Compose worker exited"),
    };
    // A blocking worker can outlive its JoinSet. Keep the writer lock
    // with it and avoid a fresh mutation after shutdown during inspection.
    stopping.store(true, Ordering::Release);
    result
}
