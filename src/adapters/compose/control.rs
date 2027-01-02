use std::{fs::File, sync::Arc, time::Duration};

use tokio::{runtime::Handle, task::JoinSet, time::sleep};

use super::{Project, Registry};
use crate::{
    application::lifecycle::now,
    domain::lifecycle::{Action, Actual, Intent, State},
};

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
}

impl Worker {
    fn registered_lock(&self) -> Result<File, &'static str> {
        let registered = Registry::load()?.select(&self.project.server_id)?;
        if registered.directory.as_os_str() != self.project.directory.as_os_str() {
            return Err("Compose registration changed");
        }
        self.project.lock()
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
        let mut record = self.store.load(&self.project)?;
        if record.lifecycle.intent == Intent::Maintenance && record.lifecycle.active().is_some() {
            record.lifecycle.interrupt(now());
            return self.store.save(&self.project, &record);
        }
        let Some(operation) = record.lifecycle.active() else {
            return Ok(());
        };
        let action = operation.action;
        let deadline = record
            .lifecycle
            .active_deadline()
            .ok_or("missing operation deadline")?;
        let lock = if deadline <= now() {
            Err("expired operation")
        } else {
            self.registered_lock()
        };
        // An unknown observation advances the absolute deadline without
        // authorizing a mutation or spending an attempt.
        let observation = match &lock {
            Ok(_) => self.observe(action).await,
            Err(error) => Err(*error),
        };
        let mut current = self.store.load(&self.project)?;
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
        if let Some(target) = mutation {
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
    let mut tasks = JoinSet::new();
    for project in Registry::load()?.projects {
        let worker = Arc::new(Worker {
            project,
            store: store.clone(),
        });
        tasks.spawn(worker.run());
    }
    let _ = tasks.join_next().await;
    Err("Compose controller has no active workers")
}
