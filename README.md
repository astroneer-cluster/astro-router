# astro-router

A Rust project for controlling Astroneer server startup and recovery and forwarding game UDP traffic in K3s and Kubernetes. The CLI checks a running game instance against its authenticated checker. The [PRD](docs/PRD.md) and [SPEC](docs/SPEC.md) describe the two planned runtime modes.

## Check a game instance

Run `check-readiness` from the router control network with its read-only health credentials. Set the PEM paths to the mounted checker CA, router client certificate chain, and matching private key. Pass the registered server ID, the current Pod's `metadata.uid`, and the game container's `state.running.startedAt` in RFC 3339 format.

```sh
export ROUTER_CHECKER_SERVER_CA_FILE=/run/checker/ca.crt
export ROUTER_CHECKER_CLIENT_CERT_FILE=/run/checker/tls.crt
export ROUTER_CHECKER_CLIENT_KEY_FILE=/run/checker/tls.key
astro-router check-readiness factory 22e6ab68-04bb-4db4-b689-af6a0d44b966 2026-12-19T00:00:01Z
```

For `factory`, the CLI requests `https://factory-checker.astro-servers.svc:8443/status` with mutual TLS. It accepts a fresh probe for that Pod and game start only when UDP, RCON, and the world are ready. Check the current Pod identity again before using a result to complete startup. [Readiness criteria](docs/SPEC.md#checker-readiness)

| Exit | Meaning |
| --- | --- |
| `0` | `ready` confirms the sample qualifies. |
| `1` | `not ready` means the observation failed a readiness check. Transport and response failures write a diagnostic to stderr instead. |
| `2` | Check command arguments and TLS configuration. |

## Planned runtime modes

| Mode | Role |
| --- | --- |
| `control` | Accepts start and stop requests from `astro-api` and scales the registered server's StatefulSet between `0` and `1`. It uses a fresh `astro-checker` result to determine readiness and preserves the operator's stop intent and the existing world's PVC. |
| `relay` | Forwards datagrams to the game Service registered for the destination IP and UDP port. Different destination IPs can use the same public `8777/UDP` port. |

Kubernetes scaling permissions are granted to `control`. The `relay` mode is designed to manage listener ports assigned by the load balancer and per-client flows, and to reject duplicate registrations for the same listener endpoint.

## Local build and verification

Build the current CLI from `astro-router/` and check its help output.

```sh
cargo run --locked -- --help
cargo fmt --check
cargo test --locked
cargo clippy --all-targets --locked -- -D warnings
```

The Docker image prints the same help output.

```sh
docker build -t astro-router:local .
docker run --rm astro-router:local --help
```

Follow the test and design guidelines in [AGENTS.md](AGENTS.md). The `astroneeer-cluster` repository owns shared service contracts and K3s deployment configuration.
