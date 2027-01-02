#![cfg(target_os = "linux")]

use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::PathBuf,
    process::{Command, Output},
};
use uuid::Uuid;

#[path = "compose_runtime/readiness.rs"]
mod readiness;

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("astro compose {}", Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let docker = root.join("docker");
        fs::write(
            &docker,
            r#"#!/bin/sh
set -eu
dir=${0%/*}
test "$1" = --host
test "$2" = unix:///var/run/docker.sock
if [ "$3" = inspect ]; then
    test "$4" = --type
    test "$5" = container
    test "$6" = --format
    test "$8" = "$(printf '%064d' 1)"
    test "$9" = "$(printf '%064d' 2)"
    echo inspect >> "$dir/calls"
    cat "$dir/instances"
    exit 0
fi
test "$3" = compose
test "$4" = --project-name
test "$5" = factory
test "$6" = --project-directory
test "$7" = "$dir"
test "$8" = --file
test "$9" = "$dir/compose.yml"
shift 9
test "$1" = --file
test "$2" = "$dir/compose.checker.yml"
shift 2
if [ "$1" = --profile ]; then
    test "$2" = '*'
    shift 2
    test "$1" = config
else
    test "$1" != config
fi
echo "$1" >> "$dir/calls"
case "$1" in
  config)
    test "$#" = 2
    test "$2" = --services
    cat "$dir/services"
    ;;
  ps)
    if [ "$2" = --no-trunc ]; then shift; fi
    test "$#" = 4
    test "$2" = --all
    test "$3" = --format
    cat "$dir/status"
    ;;
  start|stop)
    test "$#" = 3
    test "$2 $3" = "astroneer checker"
    cp "$dir/$1" "$dir/status"
    ;;
  *) exit 2 ;;
esac
"#,
        )
        .unwrap();
        fs::set_permissions(&docker, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(root.join("services"), "checker\nastroneer\n").unwrap();
        for file in ["compose.yml", "compose.checker.yml"] {
            fs::write(root.join(file), "").unwrap();
        }
        let project = json!({"server_id":"factory","directory":root});
        fs::write(
            root.join("registry"),
            json!({"projects":[project]}).to_string(),
        )
        .unwrap();
        let fixture = Self(root);
        fixture.states("status", "exited", "created");
        fixture.states("start", "running", "running");
        fixture.states("stop", "exited", "exited");
        fixture
    }

    fn states(&self, file: &str, game: &str, checker: &str) {
        let row = |service: &str, state: &str| {
            json!({
                "project":"factory","directory":self.0,"service":service,"state":state,"oneoff":"False",
                "id":format!("{:064}", if service == "astroneer" { 1 } else { 2 })
            })
        };
        fs::write(
            self.0.join(file),
            format!("{}\n{}\n", row("checker", checker), row("astroneer", game)),
        )
        .unwrap();
    }

    fn run(&self, server: &str, action: &str) -> Output {
        Command::new(env!("CARGO_BIN_EXE_astro-router"))
            .args(["compose-runtime", server, action])
            .env("ROUTER_COMPOSE_REGISTRY_FILE", self.0.join("registry"))
            .env("PATH", format!("{}:/usr/bin:/bin", self.0.display()))
            .output()
            .unwrap()
    }

    fn calls(&self) -> String {
        fs::read_to_string(self.0.join("calls")).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn scopes_both_services_rechecks_state_and_skips_repeated_mutations() {
    let setup = Fixture::new();
    for action in ["start", "start", "stop", "stop"] {
        let output = setup.run("factory", action);
        assert!(output.status.success(), "{output:?}");
        let status: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(status["server_id"], "factory");
        let expected = if action == "start" {
            "running"
        } else {
            "exited"
        };
        assert_eq!(status["astroneer"], expected);
        assert_eq!(status["checker"], expected);
    }
    assert_eq!(
        setup.calls(),
        "config\nps\nstart\nps\nconfig\nps\nconfig\nps\nstop\nps\nconfig\nps\n"
    );
}

#[test]
fn reports_checker_outage_and_defers_to_docker_recovery() {
    let setup = Fixture::new();
    setup.states("status", "running", "exited");
    let output = setup.run("factory", "status");
    assert!(output.status.success());
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["checker"], "exited");
    assert_eq!(status["astroneer"], "running");
    setup.states("status", "restarting", "exited");
    assert!(!setup.run("factory", "start").status.success());
    assert_eq!(setup.calls(), "config\nps\nconfig\nps\n");
}

#[test]
fn rejects_unknown_servers_commands_and_symlinked_files_before_docker() {
    let setup = Fixture::new();
    assert!(!setup.run("../factory", "start").status.success());
    assert!(!setup.run("factory", "down").status.success());
    let file = setup.0.join("compose.checker.yml");
    fs::remove_file(&file).unwrap();
    symlink("compose.yml", &file).unwrap();
    assert!(!setup.run("factory", "stop").status.success());
    assert!(!setup.0.join("calls").exists());
}

#[test]
fn local_control_rejects_unknown_projects_before_loading_or_creating_state() {
    let setup = Fixture::new();
    let output = Command::new(env!("CARGO_BIN_EXE_astro-router"))
        .args(["compose-init", "unregistered"])
        .env("ROUTER_COMPOSE_REGISTRY_FILE", setup.0.join("registry"))
        .env("PATH", format!("{}:/usr/bin:/bin", setup.0.display()))
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("unknown Compose server"));
    assert!(!setup.0.join("calls").exists());
}

#[test]
fn rejects_ambiguous_registrations_and_project_contention() {
    let setup = Fixture::new();
    let registry = setup.0.join("registry");
    let lock = fs::File::open(&setup.0).unwrap();
    lock.try_lock().unwrap();
    assert!(!setup.run("factory", "start").status.success());
    drop(lock);
    let factory = json!({"server_id":"factory","directory":setup.0});
    for other in [
        json!({"server_id":"factory","directory":"/somewhere-else"}),
        json!({"server_id":"second","directory":setup.0}),
        json!({"server_id":"servers","directory":"."}),
    ] {
        fs::write(&registry, json!({"projects":[factory,other]}).to_string()).unwrap();
        assert!(!setup.run("factory", "start").status.success());
    }
    assert!(!setup.0.join("calls").exists());
}

#[test]
fn refuses_foreign_missing_duplicate_and_unsafe_containers() {
    let setup = Fixture::new();
    let status = setup.0.join("status");
    let valid = fs::read_to_string(&status).unwrap();
    let checker = valid.lines().next().unwrap();
    for invalid in [
        valid.replace("factory", "second"),
        valid.replace(setup.0.to_str().unwrap(), "/another/project"),
        valid.replace("False", "True"),
        checker.to_owned(),
        format!("{valid}{checker}"),
        format!("{valid}{}", checker.replace("checker", "orphan")),
        valid.replace("created", "paused"),
        valid.replace("created", "unknown"),
    ] {
        fs::write(&status, invalid).unwrap();
        assert!(!setup.run("factory", "start").status.success());
    }
    assert!(
        setup
            .calls()
            .lines()
            .all(|verb| matches!(verb, "config" | "ps"))
    );
}

#[test]
fn rejects_dependencies_and_incomplete_service_sets_before_mutation() {
    let setup = Fixture::new();
    for services in [
        "astroneer\nchecker\nsidecar\n",
        "astroneer\n",
        "astroneer\nchecker\nchecker\n",
    ] {
        fs::write(setup.0.join("services"), services).unwrap();
        assert!(!setup.run("factory", "start").status.success());
    }
    assert_eq!(setup.calls(), "config\nconfig\nconfig\n");
}

#[test]
fn pending_transition_and_timeout_never_report_success() {
    let setup = Fixture::new();
    setup.states("start", "running", "restarting");
    assert!(!setup.run("factory", "start").status.success());
    assert_eq!(setup.calls(), "config\nps\nstart\nps\n");
    fs::write(
        setup.0.join("docker"),
        "#!/bin/sh\necho sensitive-error >&2\nexit 124\n",
    )
    .unwrap();
    let output = setup.run("factory", "stop");
    assert!(!output.status.success());
    let message = String::from_utf8(output.stderr).unwrap();
    assert!(message.contains("timed out"));
    assert!(!message.contains("sensitive-error"));
}
