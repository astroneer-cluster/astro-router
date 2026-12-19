# astro-router SPEC

## Runtime modes

| Mode | Inputs and behavior |
| --- | --- |
| `control` | Accepts internal start and stop requests from `astro-api` and scales the Kubernetes StatefulSet for the registered `server_id` between `0` and `1`. The active leader also validates dynamic registry entries and distributes routes. |
| `relay` | Receives datagrams on a listener socket mapped to the assigned VIP and `8777/UDP`, and forwards them to the assigned game Service. Receives dynamic routes from `control` with no Kubernetes write permissions. |

## Control contract

### Registered status

Run `astro-router control` to expose `GET /servers/{id}` on `https://astro-router-control.astro-router.svc:8443`. Bind to the socket address in `ROUTER_CONTROL_LISTEN`. Read the PEM certificate chain, private key and dedicated client CA from `ROUTER_CONTROL_TLS_CERT_FILE`, `ROUTER_CONTROL_TLS_KEY_FILE` and `ROUTER_CONTROL_CLIENT_CA_FILE`. Only issue client certificates from this CA to `astro-api` for control. Require a valid certificate at the TLS handshake. Keep checker health and management trust separate. The API verifies the control Service DNS name and enforces its own per-user permissions. The controller accepts a single server lookup. Collection queries are deferred until a caller needs them.

Load the immutable registry from the JSON file named by `ROUTER_REGISTRY_FILE` at startup. For example:

```json
{
  "servers": [
    {"server_id":"factory","policy":"on_demand","endpoint":"192.0.2.1:8777","listener_port":18777},
    {"server_id":"second","policy":"always_on","endpoint":"192.0.2.2:8777","listener_port":18778}
  ]
}
```

IDs contain 1–40 lowercase ASCII letters, digits or internal hyphens, start with a letter and exclude `servers`. Reject duplicate IDs, IPv4 endpoint and port pairs, or relay listener ports. Reject zero ports and unexpected fields. Resolve all Kubernetes resources in `astro-servers` by the registered ID. Grant the controller ServiceAccount `get` on the named StatefulSets and Pods. Use the projected Kubernetes CA and rotating token to contact `kubernetes.default.svc`.

The response to a successful lookup is a JSON object with `Cache-Control: no-store`. For example:

```json
{"server_id":"factory","policy":"on_demand","desired_state":"running","observed_state":"ready","reason":"ready","checked_at":"2026-12-19T00:00:03Z"}
```

Project `desired_state` from the StatefulSet's requested replicas. Zero means `stopped`, one means `running`. Verify the Pod `{id}-0` belongs to that StatefulSet. Read the `game` container's running start time, check its authenticated checker, then reread the workload before accepting the sample. A replacement Pod or a restarted container invalidates the observation. Return `checked_at` from a matching checker observation as an RFC 3339 timestamp or `null` if unavailable. A checker failure is observable in the HTTP 200 result. Return 404 for an unknown registration and 503 if the Kubernetes workload cannot be read or trusted.

| Observed state | Reason |
| --- | --- |
| `stopped` | `scaled_down` when the desired replica count is zero and the Pod is absent |
| `stopping` | `terminating` when scaled down with a remaining Pod |
| `starting` | `waiting_for_game`, `instance_changed`, `waiting_for_sample` or `world_loading` |
| `unknown` | `checker_unavailable`, `checker_mismatch` or `stale_sample` |
| `degraded` | `unhealthy` when the latest observation fails a local readiness check |
| `ready` | `ready` only after the current instance passes all checker readiness criteria |

### Lifecycle operations

- Use `GET /servers/{id}`, `POST /servers/{id}/start`, `POST /servers/{id}/stop`, and `GET /operations/{id}` as the initial internal control API routes.
- Persist each server's desired state and operator intent to stop it or put it in maintenance. Return an operation ID for a new start request, coalesce matching transitions, and return a conflict when the opposite transition is in progress.
- Move from `starting` to `ready` after confirming a fresh check for the current Pod, the game UDP binding, an RCON response, and an active world. Distinguish failures that affect only the checker from game Pod failures.
- Default to graceful shutdown. Verify that the existing world shuts down cleanly and its PVC is preserved. If a failed node may still be writing to the existing volume, verify that those writes are fenced before attaching the volume to a new Pod.

## Checker readiness

The controller reads `GET https://{server_id}-checker.astro-servers.svc:8443/status` for the selected server. Use the platform-approved server ID, verify the checker CA and service hostname, and present a router health client certificate. Limit the call to three seconds and accept an HTTP 200 JSON response of at most 64 KiB. Use the cluster checker CA for trust and connect directly to the registered Service without redirects.

A startup candidate must match the expected server ID and the UID of its current Pod. Require an RFC 3339 `local.probe_started_at` strictly after the game container's current `state.running.startedAt` and at or before `local.checked_at`. Accept `local.sample_age_ms` up to 30000. Also require `local.state=ready`, `local.udp_bound=true`, `local.rcon_responded=true`, and a nonblank `world.name`. Missing or invalid observations, transport failures, and stale samples keep startup unconfirmed. Before committing the transition, the controller checks that the current Pod UID and game container start time still match those used for the request.

The first increment exposes this check through `astro-router check-readiness <server-id> <pod-uid> <game-started-at>`. The caller supplies values from the current Pod. The command exits successfully only when the returned observation qualifies. Configure it with `ROUTER_CHECKER_SERVER_CA_FILE`, `ROUTER_CHECKER_CLIENT_CERT_FILE`, and `ROUTER_CHECKER_CLIENT_KEY_FILE`. The controller's Kubernetes reconciliation will reuse the same check.

## UDP contract

The routing table uses the external `IP:port` or the unique relay listener port that the load balancer maps it to. Two DNS names pointing to the same IP and `8777/UDP` are indistinguishable to the router. With different destination IPs, both servers can use public `8777/UDP` and map it to different internal Service ports. Forward client datagrams unchanged and apply per-server and per-client flow tracking and idle limits.

### Static relay

Run `astro-router relay` with `ROUTER_REGISTRY_FILE`. In the default `listener` mode, bind each registered `listener_port` on the IPv4 wildcard address. The ingress load balancer maps each public endpoint to its dedicated listener port. Set `ROUTER_RELAY_BIND_MODE=endpoint` to bind the registered IPv4 `endpoint` directly when the relay host owns each address. Replies use the same listener socket that received the datagram. Open all configured listeners before forwarding any traffic. Reject empty registries or registries with more than 128 listeners.

Resolve each backend exclusively from `{server_id}-game.astro-servers.svc:8777`. Use a connected backend socket per client IP and port on each listener so responses reach only the originating client. Limit each relay to 1024 live flows, 128 per listener, and 32 per source IP on each listener. Expire a flow after 60 seconds without client traffic and cap its outstanding client queue at four datagrams. Bound each new backend DNS lookup to one second. Drop traffic when a flow is unavailable or full. The relay uses no Kubernetes credentials and forwards startup traffic as soon as the assigned Service has a working Pod endpoint. It does not consult world readiness or synthesize a response.

Keep static Service identities stable while forwarding. When changing a static reservation or replacing its Service, drain the old relay assignment before moving its address or listener to another server. Verify two isolated backend round trips with the same client under both address layouts before deployment. Verify the launcher, PlayFab registration and Steam client joins separately.

## Dynamically provisioned servers

`astro-api` creates the game resources in `astro-servers` and initially sets the StatefulSet to zero replicas. The controller has read access to the namespaced `AstroneerServer` registry, the `astro-route-reservations` ConfigMap, and the workload, PVC, and Service metadata it validates. It retains ownership of the `statefulsets/scale` writes. See the [dynamic server provisioning contract](../../astroneeer-cluster/docs/SPEC.md#dynamic-server-provisioning).

1. Reconcile entries after `astro-api` reports `resourcesPrepared` for the current registry revision. Verify the registry UID owns the slot in the reservation record. Check that the configured ingress IPv4 maps from `8777/UDP` to the reserved relay listener port. Validate the expected StatefulSet and Services in `astro-servers` and confirm the game Service selects only this server. Resolve the game and checker destinations from their approved Service names and ports. Reject arbitrary destination URLs, duplicate server IDs, duplicate public endpoints, and duplicate listener ports. Include existing static assignments when checking for conflicts.
2. Install the route before the initial start. Expose `route.state` as `pending`, `installed`, or `rejected` through the existing `GET /servers/{id}` endpoint. Return the applied `route.revision` with `installed` only when at least one relay serves the slot and every relay eligible to receive traffic for the slot has acknowledged that revision. `installed` confirms relay configuration and does not certify an external connection.
3. Accept the initial `POST /servers/{id}/start` from authenticated `astro-api` with `route_revision` in the JSON body. Require that it match the installed revision. Deduplicate by server, caller, operation type, and the stable `Idempotency-Key` sent by `astro-api`. Persist the lifecycle operation so retries after controller failover return the existing operation ID. Check that any existing PVC has the current registration UID before scaling to one replica. Use `GET /operations/{id}` to report the result. A successful result requires a matching server ID and a fresh checker result for the current game Pod with `local.state=ready`, `local.udp_bound=true`, `local.rcon_responded=true`, and a nonempty `world.name`. Keep external join verification separate.
4. Forward startup UDP to the assigned game Service once its Pod endpoint appears so the launcher can complete its network checks before local readiness. Configure `publishNotReadyAddresses: true` on that game Service and keep the checker health endpoint reachable internally during startup. Keep the game target port at `8777/UDP`. During startup, forward without synthesizing a game response and drop traffic when the assigned backend is missing. [Kubernetes EndpointSlice conditions](https://kubernetes.io/docs/concepts/services-networking/endpoint-slices/#conditions)

### Relay route delivery

| Internal API | Contract |
| --- | --- |
| `GET /internal/relay/routes` | The active controller returns a short-lived complete route snapshot with a snapshot ID and each entry's server ID, registry revision, listener port, and approved game Service target. |
| `POST /internal/relay/routes/{snapshot_id}/ack` | A relay acknowledges a snapshot after installing its routes and binding the required sockets. The controller verifies the relay workload identity and Pod UID and ignores acknowledgements from replaced Pods or stale snapshots. |

Apply complete valid snapshots atomically. Bind the relay's readiness to installation of a current snapshot and stop forwarding a dynamic route when its configuration expires or becomes invalid. Before marking a route installed, check the associated ingress Services' EndpointSlices and accept acknowledgements only from the Pods currently eligible to serve the route. On controller leader change, refresh route validation and relay acknowledgements before reporting installation. On relay restart, obtain and acknowledge the current snapshot before accepting traffic. The relay drops datagrams for an unbound or invalid slot.

## Source boundaries and verification

The planned `domain` handles state transitions and route validation, `application` holds start, stop, and reconciliation use cases, and `adapters` implements Kubernetes and checker clients and UDP forwarding. Verify the readiness check against matching, stale, incomplete, and replaced game instances. Test state transitions, idempotency, StatefulSet permissions, and port preservation on the UDP round trip. For dynamic routes, include concurrent registrations, stale relay acknowledgements, controller leader changes, and launcher UDP probes before checker readiness. Confirm that an invalid reservation or missing backend cannot send a datagram to another world.
