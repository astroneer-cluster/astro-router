use std::{
    fs,
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::PathBuf,
    time::Duration,
};

use chrono::{DateTime, FixedOffset};
use reqwest::{Client, redirect::Policy};
use serde::{Deserialize, Serialize};

use super::{PS_FORMAT, Project, State};
use crate::{adapters::checker_response, domain::CheckerSample};

// Select the checker mount without exposing container environment or other mounts.
const DETAILS: &str = concat!(
    r#"{"id":{{json .Id}},"pid":{{json .State.Pid}},"#,
    r#""started_at":{{json .State.StartedAt}},"status":{{json .State.Status}},"#,
    r#""run":[{{range .Mounts}}{{if and (eq .Type "bind") (eq .Destination "/run/astroneer-checker")}}{{json .Source}}{{end}}{{end}}]}"#,
);

#[derive(Deserialize)]
struct Details {
    id: String,
    pid: u32,
    started_at: String,
    status: State,
    run: Vec<PathBuf>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    device: u64,
    inode: u64,
}

impl From<fs::Metadata> for FileIdentity {
    fn from(meta: fs::Metadata) -> Self {
        Self {
            device: meta.dev(),
            inode: meta.ino(),
        }
    }
}

#[derive(PartialEq, Eq)]
struct Instance {
    id: String,
    started_at: DateTime<FixedOffset>,
    namespace: FileIdentity,
}

impl Details {
    fn instance(self, id: &str) -> Result<Instance, &'static str> {
        if self.id != id || self.pid == 0 || self.status != State::Running {
            return Err("runtime_changed");
        }
        let started_at =
            DateTime::parse_from_rfc3339(&self.started_at).map_err(|_| "runtime_unavailable")?;
        let namespace = fs::metadata(format!("/proc/{}/ns/net", self.pid))
            .map_err(|_| "namespace_unavailable")?
            .into();
        Ok(Instance {
            id: self.id,
            started_at,
            namespace,
        })
    }
}

#[derive(PartialEq, Eq)]
struct Pair {
    game: Instance,
    checker: Instance,
    socket: FileIdentity,
}

impl Project {
    fn current_pair(&self) -> Result<Pair, &'static str> {
        let [game, checker] = self
            .containers(&["ps", "--no-trunc", "--all", "--format", PS_FORMAT])
            .map_err(|_| "runtime_unavailable")?;
        match game.state {
            State::Created | State::Exited => return Err("game_stopped"),
            State::Running => (),
            _ => return Err("game_unready"),
        }
        if checker.state != State::Running {
            return Err("checker_unavailable");
        }
        let ids = [&game.id, &checker.id];
        if game.id == checker.id
            || ids
                .iter()
                .any(|id| id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err("runtime_unavailable");
        }
        let mut cmd = Self::docker("10s").map_err(|_| "runtime_unavailable")?;
        cmd.args(["inspect", "--type", "container", "--format", DETAILS])
            .args(ids);
        let raw = Self::execute(cmd).map_err(|_| "runtime_unavailable")?;
        let mut rows = serde_json::Deserializer::from_slice(&raw).into_iter::<Details>();
        let (Some(Ok(game_details)), Some(Ok(checker_details)), None) =
            (rows.next(), rows.next(), rows.next())
        else {
            return Err("runtime_unavailable");
        };
        let run = self.directory.join("run");
        if checker_details.run != [run.clone()] || !run.symlink_metadata().is_ok_and(|m| m.is_dir())
        {
            return Err("checker_unavailable");
        }
        let game = game_details.instance(&game.id)?;
        let checker = checker_details.instance(&checker.id)?;
        if game.namespace != checker.namespace {
            return Err("namespace_mismatch");
        }
        let socket = run
            .join("checker.sock")
            .symlink_metadata()
            .map_err(|_| "checker_unavailable")?;
        if !socket.file_type().is_socket() {
            return Err("checker_unavailable");
        }
        Ok(Pair {
            game,
            checker,
            socket: socket.into(),
        })
    }

    pub(super) async fn observe(&self) -> Result<&'static str, &'static str> {
        let before = self.current_pair()?;
        let client = Client::builder()
            .unix_socket(self.directory.join("run/checker.sock"))
            .no_proxy()
            .redirect(Policy::none())
            .timeout(Duration::from_secs(3))
            .build()
            .map_err(|_| "checker_unavailable")?;
        let sample: CheckerSample = checker_response(client.get("http://localhost/status"))
            .await
            .map_err(|_| "checker_unavailable")?;
        if self.current_pair()? != before {
            return Err("runtime_changed");
        }
        Ok(sample.compose_reason(
            &self.server_id,
            before.game.started_at.max(before.checker.started_at),
        ))
    }
}

#[derive(Serialize)]
pub struct Status<'a> {
    server_id: &'a str,
    pub ready: bool,
    pub(super) reason: &'static str,
}

impl Project {
    pub(super) async fn readiness(&self) -> Status<'_> {
        let reason = self.observe().await.unwrap_or_else(|reason| reason);
        Status {
            server_id: &self.server_id,
            ready: reason == "ready",
            reason,
        }
    }
}

pub async fn check(id: &str) -> Result<Status<'_>, &'static str> {
    let (project, _lock) = Project::open(id)?;
    let status = project.readiness().await;
    Ok(Status {
        server_id: id,
        ..status
    })
}
