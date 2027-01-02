use std::{
    collections::HashSet,
    env, fs,
    path::PathBuf,
    process::{Command, Stdio},
};

use serde::{Deserialize, Serialize};

use crate::domain::{lifecycle::Action, valid_server_id};

#[cfg(target_os = "linux")]
pub mod control;
#[cfg(target_os = "linux")]
pub mod readiness;

// Ask Compose for only the identity and state fields. Labels in its default
// JSON output are comma-separated and can themselves contain commas.
const PS_FORMAT: &str = concat!(
    r#"{"project":{{json .Project}},"id":{{json .ID}},"#,
    r#""directory":{{json (.Label "com.docker.compose.project.working_dir")}},"#,
    r#""service":{{json .Service}},"state":{{json .State}},"#,
    r#""oneoff":{{json (.Label "com.docker.compose.oneoff")}}}"#,
);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Registry {
    projects: Vec<Project>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Project {
    server_id: String,
    directory: PathBuf,
}

impl Registry {
    fn load() -> Result<Self, &'static str> {
        let bytes = super::credential("ROUTER_COMPOSE_REGISTRY_FILE")
            .map_err(|_| "cannot load ROUTER_COMPOSE_REGISTRY_FILE")?;
        let registry: Self =
            serde_json::from_slice(&bytes).map_err(|_| "invalid Compose registry")?;
        let mut ids = HashSet::new();
        let mut paths = HashSet::new();
        for project in &registry.projects {
            if !valid_server_id(&project.server_id)
                || !ids.insert(&project.server_id)
                || !paths.insert(&project.directory)
                || !project.directory.is_absolute()
            {
                return Err("invalid or duplicate Compose registration");
            }
        }
        Ok(registry)
    }

    fn select(self, id: &str) -> Result<Project, &'static str> {
        self.projects
            .into_iter()
            .find(|project| project.server_id == id)
            .ok_or("unknown Compose server")
    }
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum State {
    Created,
    Exited,
    Running,
    Restarting,
    Removing,
    Paused,
    Dead,
}

#[derive(Deserialize)]
struct Container {
    id: String,
    project: String,
    directory: PathBuf,
    service: String,
    oneoff: String,
    state: State,
}

#[derive(Serialize)]
struct Runtime<'a> {
    server_id: &'a str,
    astroneer: State,
    checker: State,
}

impl Runtime<'_> {
    fn reached(&self, target: Action) -> bool {
        [self.astroneer, self.checker]
            .into_iter()
            .all(|state| match target {
                Action::Start => state == State::Running,
                Action::Stop => matches!(state, State::Created | State::Exited),
            })
    }

    fn check_transition(&self, target: Action) -> Result<(), &'static str> {
        for state in [self.astroneer, self.checker] {
            match state {
                State::Restarting if target == Action::Start => {
                    return Err("Docker recovery in progress");
                }
                State::Removing | State::Paused | State::Dead => {
                    return Err("unsafe Compose runtime state");
                }
                _ => {}
            }
        }
        Ok(())
    }
}

impl Project {
    fn open(id: &str) -> Result<(Self, fs::File), &'static str> {
        let project = Registry::load()?.select(id)?;
        let lock = project.lock()?;
        project.verify_services()?;
        Ok((project, lock))
    }

    fn lock(&self) -> Result<fs::File, &'static str> {
        let canonical =
            fs::canonicalize(&self.directory).map_err(|_| "missing project directory")?;
        if !canonical.is_dir() || canonical.as_os_str() != self.directory.as_os_str() {
            return Err("noncanonical project directory");
        }
        let directory = fs::File::open(canonical).map_err(|_| "cannot open project directory")?;
        directory
            .try_lock()
            .map_err(|_| "Compose project is busy")?;
        for name in ["compose.yml", "compose.checker.yml"] {
            if !self
                .directory
                .join(name)
                .symlink_metadata()
                .is_ok_and(|meta| meta.is_file())
            {
                return Err("expected regular Compose files");
            }
        }
        Ok(directory)
    }

    fn docker(deadline: &str) -> Result<Command, &'static str> {
        let mut cmd = Command::new("/usr/bin/timeout");
        cmd.env_clear()
            .stdin(Stdio::null())
            .env(
                "PATH",
                env::var_os("PATH").ok_or("missing executable search path")?,
            )
            .args([
                "--kill-after=2s",
                deadline,
                "docker",
                "--host",
                "unix:///var/run/docker.sock",
            ]);
        Ok(cmd)
    }

    fn compose(&self, args: &[&str], deadline: &str) -> Result<Command, &'static str> {
        let mut cmd = Self::docker(deadline)?;
        cmd.args([
            "compose",
            "--project-name",
            &self.server_id,
            "--project-directory",
        ])
        .arg(&self.directory)
        .arg("--file")
        .arg(self.directory.join("compose.yml"))
        .arg("--file")
        .arg(self.directory.join("compose.checker.yml"))
        .args(args);
        Ok(cmd)
    }

    fn transition(
        &self,
        action: Action,
        lock: &fs::File,
        seconds: i64,
    ) -> Result<(), &'static str> {
        if seconds <= 0 {
            return Err("Compose transition expired");
        }
        let command = match action {
            Action::Start => "start",
            Action::Stop => "stop",
        };
        let deadline = format!("{}s", seconds.min(300));
        let mut cmd = self.compose(&[command, "astroneer", "checker"], &deadline)?;
        // Keep the open file description (and its lock) in timeout even
        // when a controller is killed before Docker returns.
        cmd.stdin(Stdio::from(
            lock.try_clone().map_err(|_| "cannot share project lock")?,
        ));
        Self::execute(cmd).map(|_| ())
    }

    fn execute(mut cmd: Command) -> Result<Vec<u8>, &'static str> {
        let output = cmd
            .stderr(Stdio::null())
            .output()
            .map_err(|_| "cannot execute Compose command")?;
        match output.status.code() {
            Some(0) => Ok(output.stdout),
            Some(124) | None => Err("Compose command timed out or was interrupted"),
            _ => Err("Compose command failed"),
        }
    }

    fn verify_services(&self) -> Result<(), &'static str> {
        // Compose expands dependencies even when start names specific services.
        let output =
            Self::execute(self.compose(&["--profile", "*", "config", "--services"], "10s")?)?;
        let text = std::str::from_utf8(&output).map_err(|_| "invalid Compose service list")?;
        let mut services: Vec<_> = text.lines().collect();
        services.sort_unstable();
        if services != ["astroneer", "checker"] {
            return Err("expected only astroneer and checker services");
        }
        Ok(())
    }

    fn containers(&self, args: &[&str]) -> Result<[Container; 2], &'static str> {
        let rows = Self::execute(self.compose(args, "10s")?)?;
        let mut game = None;
        let mut checker = None;
        for row in serde_json::Deserializer::from_slice(&rows).into_iter::<Container>() {
            let row = row.map_err(|_| "invalid Compose status")?;
            if row.project != self.server_id
                || row.directory != self.directory
                || !row.oneoff.eq_ignore_ascii_case("false")
            {
                return Err("untrusted Compose container");
            }
            match row.service.as_str() {
                "astroneer" if game.is_none() => game = Some(row),
                "checker" if checker.is_none() => checker = Some(row),
                _ => return Err("unexpected or duplicate Compose container"),
            }
        }
        Ok([
            game.ok_or("missing game container")?,
            checker.ok_or("missing checker container")?,
        ])
    }

    fn inspect(&self) -> Result<Runtime<'_>, &'static str> {
        let [game, checker] = self.containers(&["ps", "--all", "--format", PS_FORMAT])?;
        Ok(Runtime {
            server_id: &self.server_id,
            astroneer: game.state,
            checker: checker.state,
        })
    }
}

pub fn run(id: &str, verb: &str) -> Result<String, &'static str> {
    let action = match verb {
        "status" => None,
        "start" => Some(Action::Start),
        "stop" => Some(Action::Stop),
        _ => return Err("expected status, start or stop"),
    };
    let (project, lock) = Project::open(id)?;
    let mut runtime = project.inspect()?;
    if let Some(target) = action
        && !runtime.reached(target)
    {
        runtime.check_transition(target)?;
        project.transition(target, &lock, 300)?;
        runtime = project.inspect()?;
        if !runtime.reached(target) {
            return Err("Compose transition still pending");
        }
    }
    serde_json::to_string(&runtime).map_err(|_| "cannot encode Compose runtime")
}
