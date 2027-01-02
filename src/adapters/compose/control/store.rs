use std::{
    fs::{self, File},
    io::{self, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Project, State};

pub(super) const STATE_DIR: &str = "/var/lib/astro-router/compose";

pub(super) fn private_directory(path: &Path, create: bool) -> Result<File, &'static str> {
    if !fs::metadata("/proc/self").is_ok_and(|m| m.uid() == 0) {
        return Err("local Compose control requires root");
    }
    for part in path.ancestors().collect::<Vec<_>>().into_iter().rev() {
        let meta = match fs::symlink_metadata(part) {
            Err(e) if create && e.kind() == io::ErrorKind::NotFound => {
                fs::DirBuilder::new()
                    .mode(0o700)
                    .create(part)
                    .map_err(|_| "cannot create control directory")?;
                File::open(part.parent().ok_or("missing parent directory")?)
                    .and_then(|parent| parent.sync_all())
                    .map_err(|_| "cannot sync control directory")?;
                fs::symlink_metadata(part)
            }
            result => result,
        }
        .map_err(|_| "cannot inspect control directory")?;
        if !meta.is_dir()
            || meta.uid() != 0
            || meta.mode() & 0o022 != 0
            || (part == path && meta.mode() & 0o7777 != 0o700)
        {
            return Err("untrusted local control directory");
        }
    }
    File::open(path).map_err(|_| "cannot open control directory")
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    directory: PathBuf,
    pub lifecycle: State,
}

pub(super) struct Store {
    base: PathBuf,
    owner: u32,
    // Blocking workers may outlive the task driving the service.
    writer: File,
}

impl Store {
    pub fn lock(create: bool) -> Result<Self, &'static str> {
        let base = PathBuf::from(STATE_DIR);
        let lock = private_directory(&base, create)?;
        lock.try_lock().map_err(|_| "Compose controller is busy")?;
        Ok(Self {
            base,
            owner: 0,
            writer: lock,
        })
    }

    fn path(&self, project: &Project) -> PathBuf {
        self.base.join(format!("{}.json", project.server_id))
    }

    pub fn initialize(&self, project: &Project) -> Result<(), &'static str> {
        match fs::symlink_metadata(self.path(project)) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => self.save(
                project,
                &Record {
                    directory: project.directory.clone(),
                    lifecycle: State::automatic(&project.server_id),
                },
            ),
            _ => self.load(project).and_then(|_| self.sync_directory()),
        }
    }

    // A previous save may have completed rename but failed the final
    // directory sync. A visible record alone does not confirm durability.
    pub fn sync_directory(&self) -> Result<(), &'static str> {
        self.writer
            .sync_all()
            .map_err(|_| "cannot sync Compose state directory")
    }

    pub fn load(&self, project: &Project) -> Result<Record, &'static str> {
        let path = self.path(project);
        let meta = fs::symlink_metadata(&path).map_err(|_| "missing Compose state")?;
        if !meta.is_file()
            || meta.uid() != self.owner
            || meta.nlink() != 1
            || meta.mode() & 0o7777 != 0o600
        {
            return Err("untrusted Compose state");
        }
        let bytes = fs::read(path).map_err(|_| "cannot read Compose state")?;
        let record: Record = serde_json::from_slice(&bytes).map_err(|_| "invalid Compose state")?;
        if record.directory.as_os_str() != project.directory.as_os_str()
            || record.lifecycle.recovery.is_some()
            || !record.lifecycle.valid_for(&project.server_id)
        {
            return Err("inconsistent Compose state");
        }
        Ok(record)
    }

    pub fn save(&self, project: &Project, record: &Record) -> Result<(), &'static str> {
        let temp = self.base.join(format!(".{}.tmp", Uuid::new_v4()));
        let mut file = File::options()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp)
            .map_err(|_| "cannot create Compose checkpoint")?;
        let mut write = || -> io::Result<()> {
            file.write_all(&serde_json::to_vec(record)?)?;
            file.sync_all()?;
            fs::rename(&temp, self.path(project))?;
            self.writer.sync_all()
        };
        if write().is_err() {
            let _ = fs::remove_file(temp);
            return Err("cannot commit Compose checkpoint");
        }
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::domain::lifecycle::{Action, Actual, Intent, Phase};
    use std::os::unix::fs::{PermissionsExt, symlink};

    fn fixture() -> (Store, Project) {
        let base = std::env::temp_dir().join(format!("router-state-{}", Uuid::new_v4()));
        fs::DirBuilder::new().mode(0o700).create(&base).unwrap();
        let owner = fs::metadata(&base).unwrap().uid();
        (
            Store {
                writer: File::open(&base).unwrap(),
                base,
                owner,
            },
            Project {
                server_id: "factory".into(),
                directory: "/srv/factory".into(),
            },
        )
    }

    pub(in crate::adapters::compose::control) fn initialized() -> (PathBuf, super::super::Worker) {
        let (store, project) = fixture();
        store.initialize(&project).unwrap();
        (
            store.base.clone(),
            super::super::Worker::new(project, std::sync::Arc::new(store), Default::default()),
        )
    }

    pub(in crate::adapters::compose::control) fn failing_sync() -> (PathBuf, super::super::Worker) {
        let (base, mut worker) = initialized();
        // Linux rejects fsync on /dev/null. The checkpoint itself remains
        // readable so this simulates a failed directory sync after rename.
        std::sync::Arc::get_mut(&mut worker.store).unwrap().writer =
            File::open("/dev/null").unwrap();
        (base, worker)
    }

    #[test]
    fn replacement_reloads_stopped_intent_replay_keys_and_attempt_budget() {
        let (store, project) = fixture();
        assert!(store.load(&project).is_err());
        store.initialize(&project).unwrap();
        let mut record = store.load(&project).unwrap();
        let operation = record
            .lifecycle
            .submit("root", "key", Action::Stop, 100)
            .unwrap();
        assert_eq!(
            record.lifecycle.advance(Action::Stop, Actual::Ready, 100),
            Some(Action::Stop)
        );
        store.save(&project, &record).unwrap();
        store.initialize(&project).unwrap();
        let mut recovered = store.load(&project).unwrap().lifecycle;
        assert_eq!(recovered.intent, Intent::Stopped);
        assert_eq!(
            recovered
                .submit("root", "key", Action::Stop, 101)
                .unwrap()
                .operation_id,
            operation.operation_id
        );
        assert_eq!(recovered.advance(Action::Stop, Actual::Ready, 101), None);
        assert_eq!(recovered.advance(Action::Stop, Actual::Stopped, 102), None);
        assert_eq!(
            recovered
                .lookup("root", &operation.operation_id)
                .unwrap()
                .state,
            Phase::Succeeded
        );
        fs::remove_dir_all(store.base).unwrap();
    }

    #[test]
    fn refuses_corruption_redirects_public_files_and_changed_registration() {
        let (store, mut project) = fixture();
        store.initialize(&project).unwrap();
        project.directory = "/other".into();
        assert!(store.initialize(&project).is_err());
        project.directory = "/srv/factory".into();
        let path = store.path(&project);
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(store.load(&project).is_err());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        fs::write(&path, b"{").unwrap();
        assert!(store.initialize(&project).is_err());
        assert_eq!(fs::read(&path).unwrap(), b"{");
        fs::remove_file(&path).unwrap();
        symlink("elsewhere", &path).unwrap();
        assert!(store.initialize(&project).is_err());
        fs::remove_dir_all(store.base).unwrap();
    }

    #[tokio::test]
    async fn replacement_expires_overdue_work_before_touching_the_project() {
        let (base, worker) = initialized();
        let mut record = worker.store.load(&worker.project).unwrap();
        let op = record
            .lifecycle
            .submit("root", "overdue", Action::Start, 100)
            .unwrap();
        worker.store.save(&worker.project, &record).unwrap();
        assert_eq!(worker.reconcile().await, Err("expired operation"));
        let reloaded = worker.store.load(&worker.project).unwrap();
        let result = reloaded.lifecycle.lookup("root", &op.operation_id).unwrap();
        assert_eq!(result.state, Phase::Failed);
        assert_eq!(result.reason.as_deref(), Some("startup_timeout"));
        worker.reconcile().await.unwrap();
        fs::remove_dir_all(base).unwrap();
    }
}
