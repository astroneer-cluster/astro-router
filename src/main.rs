mod adapters;
mod application;
mod domain;

use std::{env, process::ExitCode};

use adapters::CheckerClient;
use application::Health;
use domain::GameInstance;

const USAGE: &str = "Usage: astro-router [--help]
       astro-router capabilities
       astro-router control
       astro-router relay
       astro-router check-route <server-id> <registration-uid> <route-revision>
       astro-router check-route-resources <server-id> <origin-service> <origin-port>
       astro-router compose-runtime <server-id> <status|start|stop>
       astro-router compose-readiness <server-id>
       astro-router compose-init <server-id>
       astro-router compose-control
       astro-router check-readiness <server-id> <pod-uid> <game-started-at>";

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args: Vec<_> = env::args_os().skip(1).collect();
    match args.as_slice() {
        [] => help(),
        [flag] if flag == "--help" => help(),
        [command] if command == "capabilities" => {
            println!("skip-terminating-registrations/v1");
            println!("static-ip-acl/v1");
            ExitCode::SUCCESS
        }
        [command] if command == "control" => match adapters::control::run().await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => config_error(&error),
        },
        [command] if command == "relay" => match adapters::relay::run().await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => config_error(&error),
        },
        #[cfg(target_os = "linux")]
        [command, server] if command == "compose-init" => {
            match adapters::compose::control::initialize(server.to_str().unwrap_or_default()) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => config_error(error),
            }
        }
        #[cfg(target_os = "linux")]
        [command] if command == "compose-control" => {
            match adapters::compose::control::run().await {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => config_error(error),
            }
        }
        #[cfg(target_os = "linux")]
        [command, server] if command == "compose-readiness" => {
            let Some(id) = server.to_str() else {
                return config_error(USAGE);
            };
            match adapters::compose::readiness::check(id).await {
                Ok(status) => {
                    println!("{}", serde_json::to_string(&status).unwrap());
                    if status.ready {
                        ExitCode::SUCCESS
                    } else {
                        ExitCode::FAILURE
                    }
                }
                Err(error) => config_error(error),
            }
        }
        [command, server, action] if command == "compose-runtime" => {
            let (Some(id), Some(action)) = (server.to_str(), action.to_str()) else {
                return config_error(USAGE);
            };
            match adapters::compose::run(id, action) {
                Ok(status) => {
                    println!("{status}");
                    ExitCode::SUCCESS
                }
                Err(error) => {
                    eprintln!("astro-router: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        [command, server, origin, port] if command == "check-route-resources" => {
            let (Some(id), Some(origin), Some(port)) =
                (server.to_str(), origin.to_str(), port.to_str())
            else {
                return config_error(USAGE);
            };
            match adapters::kubernetes::routes::check(id, origin, port).await {
                Ok(observation) => {
                    println!("{observation}");
                    ExitCode::SUCCESS
                }
                Err(error) => config_error(&error),
            }
        }
        [command, server, uid, revision] if command == "check-route" => {
            let (Some(id), Some(uid), Some(revision)) =
                (server.to_str(), uid.to_str(), revision.to_str())
            else {
                return config_error(USAGE);
            };
            match adapters::check_route(id, uid, revision) {
                Ok(candidate) => {
                    println!("{candidate}");
                    ExitCode::SUCCESS
                }
                Err(error) => config_error(&error),
            }
        }
        [command, server, pod, start] if command == "check-readiness" => {
            let game = match GameInstance::new(
                server.to_str().unwrap_or_default(),
                pod.to_str().unwrap_or_default(),
                start.to_str().unwrap_or_default(),
            ) {
                Ok(game) => game,
                Err(error) => return config_error(error),
            };
            check_readiness(&game).await
        }
        _ => config_error(USAGE),
    }
}

async fn check_readiness(game: &GameInstance) -> ExitCode {
    let checker = match CheckerClient::from_env() {
        Ok(checker) => checker,
        Err(error) => return config_error(&error),
    };
    match checker.status(game).await {
        Ok(status) if status.ready_for(game) => {
            println!("ready");
            ExitCode::SUCCESS
        }
        Ok(_) => {
            println!("not ready");
            ExitCode::FAILURE
        }
        Err(error) => {
            eprintln!("astro-router: {error}");
            ExitCode::FAILURE
        }
    }
}

fn config_error(message: &str) -> ExitCode {
    eprintln!("astro-router: {message}");
    ExitCode::from(2)
}

fn help() -> ExitCode {
    println!(
        "{USAGE}\n\nUse the game container's RFC 3339 start time. See docs/SPEC.md for control and TLS configuration."
    );
    ExitCode::SUCCESS
}
