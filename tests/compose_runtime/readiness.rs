use super::*;
use std::{
    io::{BufRead, BufReader, Write},
    os::unix::net::UnixListener,
    thread,
    time::{Duration, Instant},
};

fn sample() -> Value {
    json!({
        "server_id": "factory",
        "local": {
            "probe_started_at":"2026-12-25T11:59:59Z",
            "checked_at":"2026-12-25T12:00:03Z",
            "sample_age_ms":30000,
            "state":"ready",
            "udp_bound":true,
            "rcon_responded":true
        },
        "world":{"name":"test"}
    })
}

fn instances(setup: &Fixture, start: &str) -> String {
    let row = |n: u8| {
        json!({
            "id":format!("{n:064}"),
            "started_at":start,
            "pid":std::process::id(),
            "status":"running",
            "run":[setup.0.join("run")]
        })
    };
    format!("{}\n{}\n", row(1), row(2))
}

impl Fixture {
    fn running() -> Self {
        let setup = Self::new();
        setup.states("status", "running", "running");
        fs::create_dir(setup.0.join("run")).unwrap();
        fs::write(
            setup.0.join("instances"),
            instances(&setup, "2026-12-25T11:59:55Z"),
        )
        .unwrap();
        setup
    }

    fn check(&self, reason: &str) {
        let output = Command::new(env!("CARGO_BIN_EXE_astro-router"))
            .args(["compose-readiness", "factory"])
            .env("ROUTER_COMPOSE_REGISTRY_FILE", self.0.join("registry"))
            .env("PATH", format!("{}:/usr/bin:/bin", self.0.display()))
            .output()
            .unwrap();
        let status: Value = serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|_| panic!("expected readiness for {reason}: {output:?}"));
        let ready = reason == "ready";
        assert_eq!(
            status,
            json!({"server_id":"factory", "ready":ready, "reason":reason})
        );
        assert_eq!(output.status.success(), ready);
    }

    fn serve(&self, response: Value, replacement: Option<String>, reason: &str) {
        let path = self.0.join("run/checker.sock");
        let listener = UnixListener::bind(&path).unwrap();
        listener.set_nonblocking(true).unwrap();
        thread::scope(|scope| {
            scope.spawn(|| {
                let deadline = Instant::now() + Duration::from_secs(5);
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(e)
                            if e.kind() == std::io::ErrorKind::WouldBlock
                                && Instant::now() < deadline =>
                        {
                            thread::sleep(Duration::from_millis(5))
                        }
                        Err(e) => panic!("expected Unix request: {e}"),
                    }
                };
                stream
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut input = BufReader::new(&stream).lines();
                assert_eq!(input.next().unwrap().unwrap(), "GET /status HTTP/1.1");
                for line in input {
                    if line.unwrap().is_empty() {
                        break;
                    }
                }
                if let Some(replacement) = replacement {
                    fs::write(self.0.join("instances"), replacement).unwrap();
                }
                let body = response.to_string();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            });
            self.check(reason);
        });
        fs::remove_file(path).unwrap();
    }
}

#[test]
fn a_check_finishing_after_a_game_restart_can_still_belong_to_the_old_game() {
    let setup = Fixture::running();
    fs::write(
        setup.0.join("instances"),
        instances(&setup, "2026-12-25T12:00:01Z"),
    )
    .unwrap();
    setup.serve(sample(), None, "stale_sample");
    assert_eq!(setup.calls(), "config\nps\ninspect\nps\ninspect\n");
}

#[test]
fn rechecks_docker_after_the_response_and_rejects_a_restart() {
    let setup = Fixture::running();
    setup.serve(
        sample(),
        Some(instances(&setup, "2026-12-25T12:00:04Z")),
        "runtime_changed",
    );
}

#[test]
fn rejects_future_samples_and_checks_taken_before_the_checker_started() {
    let setup = Fixture::running();
    let mut future = sample();
    future["local"]["checked_at"] = json!("2999-01-01T00:00:00Z");
    setup.serve(future, None, "stale_sample");
    let first = instances(&setup, "2026-12-25T11:59:55Z");
    let restarted = instances(&setup, "2026-12-25T12:00:01Z");
    fs::write(
        setup.0.join("instances"),
        format!(
            "{}\n{}\n",
            first.lines().next().unwrap(),
            restarted.lines().last().unwrap()
        ),
    )
    .unwrap();
    setup.serve(sample(), None, "stale_sample");
}

#[test]
fn rejects_a_redirected_socket_and_a_foreign_checker_mount_before_get() {
    let setup = Fixture::running();
    let socket = setup.0.join("run/checker.sock");
    let actual = setup.0.join("other.sock");
    let _listener = UnixListener::bind(&actual).unwrap();
    symlink(&actual, &socket).unwrap();
    setup.check("checker_unavailable");
    fs::remove_file(&socket).unwrap();
    fs::rename(&actual, &socket).unwrap();
    let rows = instances(&setup, "2026-12-25T11:59:55Z").replace("/run\"", "/foreign\"");
    fs::write(setup.0.join("instances"), rows).unwrap();
    setup.check("checker_unavailable");
    assert_eq!(setup.calls(), "config\nps\ninspect\nconfig\nps\ninspect\n");
}

#[test]
fn distinguishes_rcon_failure_outage_stopped_game_and_old_checker() {
    let setup = Fixture::running();
    setup.serve(sample(), None, "ready");
    let mut rcon = sample();
    rcon["local"]["rcon_responded"] = json!(false);
    setup.serve(rcon, None, "rcon_unavailable");
    let mut legacy = sample();
    legacy["local"]
        .as_object_mut()
        .unwrap()
        .remove("probe_started_at");
    setup.serve(legacy, None, "stale_sample");
    let mut wrong = sample();
    wrong["server_id"] = json!("another");
    setup.serve(wrong, None, "checker_mismatch");
    setup.check("checker_unavailable");
    setup.states("status", "running", "exited");
    setup.check("checker_unavailable");
    setup.states("status", "exited", "running");
    setup.check("game_stopped");
}
