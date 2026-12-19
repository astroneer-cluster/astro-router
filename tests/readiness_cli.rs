use std::process::Command;

fn router() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_astro-router"));
    command.env_remove("ROUTER_CHECKER_SERVER_CA_FILE");
    command
}

#[test]
fn help_is_available_without_tls_configuration() {
    let help = router().arg("--help").output().unwrap();
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("check-readiness"));
}

#[test]
fn control_requires_configuration_at_startup() {
    let response = router()
        .arg("control")
        .env_remove("ROUTER_CONTROL_LISTEN")
        .output()
        .unwrap();
    assert_eq!(response.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&response.stderr).contains("ROUTER_CONTROL_LISTEN"));
}

#[test]
fn rejects_bad_arguments_before_loading_credentials() {
    let response = router()
        .args([
            "check-readiness",
            "invalid.name",
            "pod",
            "2026-12-19T01:00:00Z",
        ])
        .output()
        .unwrap();
    assert_eq!(response.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&response.stderr).contains("server ID"));
}

#[test]
fn fails_closed_without_the_checker_ca() {
    let response = router()
        .args(["check-readiness", "factory", "pod", "2026-12-19T01:00:00Z"])
        .output()
        .unwrap();
    assert_eq!(response.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&response.stderr).contains("ROUTER_CHECKER_SERVER_CA_FILE"));
}
