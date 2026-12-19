# astro-router

A Rust project for controlling Astroneer server startup and recovery and forwarding game UDP traffic in K3s and Kubernetes. A buildable CLI scaffold is available. The [PRD](docs/PRD.md) and [SPEC](docs/SPEC.md) describe the two planned runtime modes.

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
