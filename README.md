# astro-router

[![Image build](https://github.com/astroneer-cluster/astro-router/actions/workflows/image.yml/badge.svg?branch=main)](https://github.com/astroneer-cluster/astro-router/actions/workflows/image.yml)
[![Release](https://img.shields.io/github/v/release/astroneer-cluster/astro-router)](https://github.com/astroneer-cluster/astro-router/releases)
[![Docker image](https://img.shields.io/badge/GHCR-astro--router-2496ED?logo=docker&logoColor=white)](https://github.com/astroneer-cluster/astro-router/pkgs/container/astro-router)
[![Platforms](https://img.shields.io/badge/platforms-linux%2Famd64%20%7C%20linux%2Farm64-555)](https://github.com/astroneer-cluster/astro-router/pkgs/container/astro-router)
[![GitHub issues](https://img.shields.io/github/issues/astroneer-cluster/astro-router)](https://github.com/astroneer-cluster/astro-router/issues)
[![License](https://img.shields.io/github/license/astroneer-cluster/astro-router)](https://github.com/astroneer-cluster/astro-router/blob/main/LICENSE)
[![Sponsor](https://img.shields.io/badge/Sponsor-%E2%9D%A4-ea4aaa?logo=githubsponsors)](https://github.com/sponsors/smallmiro)

A Rust service that manages Astroneer servers in K3s and Kubernetes. One binary and one image contain all modes.

| Command | Purpose |
| --- | --- |
| `capabilities` | Lists supported operator features, one per line, without cluster access. See [retiring registrations](docs/SPEC.md#retiring-registrations). |
| `control` | [Reports server state](#read-registered-server-status) over internal HTTPS and [starts and stops](#enable-single-controller-lifecycle) registered StatefulSets |
| `relay` | [Forwards game UDP](#relay-static-udp-endpoints) to the assigned server |
| `check-readiness` | [Checks one running game](#check-a-game-instance) against its authenticated checker |
| `check-route`, `check-route-resources` | [Verify the route of a provisioned server](docs/SPEC.md#dynamically-provisioned-servers) without changing it |
| `compose-runtime` | [Reads, starts or stops](docs/SPEC.md#local-compose-runtime) one registered local Compose project |

## Read registered server status

Run `astro-router control` in a Pod with the standard projected ServiceAccount CA and token. Grant the account `get` on the named StatefulSets and Pods in `astro-servers`. Mount the [JSON registry](docs/SPEC.md#registered-status) and the controller's TLS material. Set the three `ROUTER_CHECKER_*` variables in the next section and the following listener settings.

```sh
export ROUTER_REGISTRY_FILE=/etc/astro-router/servers.json
export ROUTER_CONTROL_LISTEN=0.0.0.0:8443
export ROUTER_CONTROL_TLS_CERT_FILE=/run/control/tls.crt
export ROUTER_CONTROL_TLS_KEY_FILE=/run/control/tls.key
export ROUTER_CONTROL_CLIENT_CA_FILE=/run/control/api-client-ca.crt
astro-router control
```

From `astro-api`, use its dedicated control client certificate to request `GET https://astro-router-control.astro-router.svc:8443/servers/factory`. Read `observed_state` and `reason` in the JSON response to distinguish a stopped server, a loading game, a checker outage, and a fresh ready observation. The [SPEC](docs/SPEC.md#registered-status) lists all states and failure responses.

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

## Enable single-controller lifecycle

Use one controller replica with the `Recreate` deployment strategy. Precreate a dedicated state ConfigMap for every registration, grant only named ConfigMap reads and updates in `astro-router`, and grant named `statefulsets/scale` updates in `astro-servers`. Set `ROUTER_LIFECYCLE_ENABLED=true` after [seeding the durable state](docs/SPEC.md#persistence-and-reconciliation). Preserve this state across controller upgrades.

The authenticated API can submit an empty `POST /servers/factory/start` or `POST /servers/factory/stop`, then poll `GET /operations/{id}`. Use the [delegated headers and idempotency contract](docs/SPEC.md#lifecycle-operations). The controller rechecks the current Pod and the game checker before confirming startup. It scales down gracefully and waits for the game Pod to disappear before confirming a stop.

To test [controller failover](docs/SPEC.md#isolated-controller-failover), use two cooperating election participants in an isolated single-node K3s fixture. Keep leader election disabled in the normal deployment. A Lease cannot fence a remote storage writer.

## Relay static UDP endpoints

Run the relay in a separate Pod with the registered servers file and no service account token. Map each public endpoint to its registry listener port. The relay forwards to `{server_id}-game.astro-servers.svc` on the registered `game_service_port`, 8777 by default, and replies through the same listener.

```sh
export ROUTER_REGISTRY_FILE=/etc/astro-router/servers.json
astro-router relay
```

For directly assigned addresses, set `ROUTER_RELAY_BIND_MODE=endpoint`. See the [relay contract](docs/SPEC.md#static-relay) for supported mappings, flow limits and Service replacement.

## Install provisioned routes

For an isolated single-node deployment, follow the [relay delivery contract](docs/SPEC.md#relay-route-delivery). Keep dynamic routes disabled until the matching inventory, private origin Services, controller permissions and relay client certificates are in place. Upgrade the relay first and keep it in `listener` mode. Set `ROUTER_DYNAMIC_ROUTES_ENABLED=true` on relay and control.

Control reads a JSON array from `ROUTER_DYNAMIC_ORIGINS_FILE`. For Direct v1, bind each slot to its separately approved public IPv4 address and private origin Service on UDP 8777. For example, the [test inventory](tests/fixtures/reservations.json) uses the following entries.

```json
[
  {"slot_id":"slot-03","service":"slot-03-relay","port":8777,"direct_ipv4":"192.0.2.3"},
  {"slot_id":"slot-04","service":"slot-04-relay","port":8777,"direct_ipv4":"192.0.2.4"}
]
```

For Playit v2, omit `direct_ipv4` and use the reserved tunnel port throughout. Verify that every eligible relay acknowledges the route revision before initial start. Check external connectivity independently.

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

## Contributing and license

See [Contributing](CONTRIBUTING.md) for local checks and the review process. This project uses the [MIT license](LICENSE).
