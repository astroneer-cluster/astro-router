# astro-router SPEC

## Runtime modes

| Mode | Inputs and behavior |
| --- | --- |
| `control` | Accepts internal start and stop requests from `astro-api` and scales the Kubernetes StatefulSet for the registered `server_id` between `0` and `1`. The active leader also validates dynamic registry entries and distributes routes. |
| `relay` | Receives datagrams on a listener socket mapped to the assigned UDP endpoint and forwards them to the assigned game Service. Receives dynamic routes from `control` with no Kubernetes write permissions. |
| `check-route` | Verifies a registration-owned slot offline against the static registry and the expected route revision. |
| `check-route-resources` | Checks a prepared v2 route and its Kubernetes resources using in-cluster read permissions. |
| `check-readiness` | Checks one current game instance against its checker. |
| `compose-runtime` | Reads, starts or stops one registered local Compose project. |
| `compose-readiness` | Checks the current game and checker in one registered Linux Compose project. |
| `compose-init` | Initializes durable operations for one registered project on a Linux Docker host. |
| `compose-control` | Serves local lifecycle requests on a private Unix socket and resumes active Compose operations. |

## Control contract

### Registered status

Run `astro-router control` to expose `GET /servers/{id}` on `https://astro-router-control.astro-router.svc:8443`. Bind to the socket address in `ROUTER_CONTROL_LISTEN`. Read the PEM certificate chain, private key and dedicated client CA from `ROUTER_CONTROL_TLS_CERT_FILE`, `ROUTER_CONTROL_TLS_KEY_FILE` and `ROUTER_CONTROL_CLIENT_CA_FILE`. Only issue client certificates from this CA to `astro-api` for control. Require a valid certificate at the TLS handshake. Keep checker health and management trust separate. The API verifies the control Service DNS name and enforces its own per-user permissions. The controller accepts a single server lookup. Collection queries are deferred until a caller needs them.

Load the immutable registry from the JSON file named by `ROUTER_REGISTRY_FILE` at startup. For example:

```json
{
  "servers": [
    {"server_id":"factory","policy":"on_demand","endpoint":"192.0.2.1:35769","listener_port":35769,"game_service_port":35769},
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

Enable lifecycle operations with `ROUTER_LIFECYCLE_ENABLED=true` on **one controller replica**. The default is read-only control. The router requires the dedicated API client certificate and these delegated headers on lifecycle requests.

- `X-Astro-Actor` contains a verified caller ID of 1–128 ASCII letters, digits or characters from `._:@-`.
- `X-Astro-Permission` is `view` or `operate`. The operate grant includes view.
- `X-Astro-Server-Id` selects the registered server. It must match the path on submission.

Submit an empty `POST /servers/{id}/start` or `POST /servers/{id}/stop` with operate permission and one `Idempotency-Key` of 1–128 visible ASCII characters without spaces. Response codes are 202 for newly accepted or active work and 200 for a completed replay. Use `GET /operations/{id}` with view permission and a submitting or joining actor to obtain a 200 response. The JSON shape is the same for both calls.

```json
{"server_id":"factory","operation_id":"router-12e2b724-bc04-4e14-816f-1700c6813284","action":"start","state":"queued","reason":null}
```

Return `400` for invalid body or key, `403` for missing, duplicated or invalid delegation or insufficient permission, `404` for an unknown server or missing or out-of-scope operation, `409` for opposing in-progress transitions or maintenance, and `503` for unavailable state or request capacity. Return stable reasons for completed operations. Operations move from `queued` to `running`, then `succeeded`, `failed` or `interrupted`.

### Persistence and reconciliation

Precreate one ConfigMap named `astro-router-state-{id}` in `astro-router` per registered server. Grant named `get` and `update` to router control only. Seed `data["state.json"]` with the following JSON and keep the field across redeployments.

```json
{"server_id":"factory","intent":"automatic","operations":[]}
```

Persist the intent, operation ID, deadline, request associations, retry status and result with a `resourceVersion` precondition. Fail closed on absent or invalid state. Replays match by server, actor, action and key. Matching concurrent transitions share one operation. Retain each association while active and for 24 hours after completion. At 512 associations per server reject additional requests while permitting replays. Each joining key counts toward the limit. Use a fresh key per command.

Reconcile from the latest state on restart. Only update the registered StatefulSet's `scale` subresource to zero or one, with a current version and a safe PVC retention policy. Let the platform perform graceful termination and wait for the Pod to disappear. A running StatefulSet already requesting a game needs a fresh matching probe for completion. Wait for Kubernetes during rescheduling or container recovery. Keep a checker-only outage separate from the game state. Startup has a 15-minute deadline and stopping has a five-minute deadline.

Use automatic recovery for `always_on`. Preserve explicit stop across process restarts. A stopped `on_demand` server waits for an explicit start request, including the initial request from `astro-api` after route installation during provisioning. Incoming game traffic never starts a server. An empty player list or a period without traffic never stops one.

Bound recovery attempts and back off on transient failures. To enter maintenance, quiesce the controller and update intent to `maintenance` in the named ConfigMap. Clear it with another explicit edit to `automatic` or `stopped` before resuming normal control. Preserve the operation history when editing intent. A maintenance interruption ends an outstanding operation. Keep one writer in the standard deployment.

The [cluster lifecycle tests](https://github.com/astroneer-cluster/astroneeer-cluster/issues/4) verified world saving, PVC retention and restoration on one node. The [shared operation contract](https://github.com/astroneer-cluster/astroneeer-cluster/blob/main/docs/SPEC.md#single-controller-lifecycle) covers API delegation and deployment.

### Controller upgrades and rollback

For [#64](https://github.com/astroneer-cluster/astro-router/issues/64), keep the unversioned static `state.json` layout written by [v0.3.0](../tests/fixtures/lifecycle-v0.3.0.json) and [v0.4.0](../tests/fixtures/lifecycle-v0.4.0.json). On upgrade or restart, retain explicit stop and maintenance, active and completed operations, request associations, deadlines, attempts and backoff. Ordinary expiry and maintenance interruption continue to apply. Reject unknown fields in the lifecycle state, record, operation or request before saving or scaling. An unreadable record returns 503 for lifecycle submissions and lookups on that server.

Before rollback, quiesce all writers and keep a private copy of every current lifecycle ConfigMap. Verify the registry and each current state against the target release's supported fields and policies. Older controllers can silently drop unknown fields. In particular, v0.3.0 cannot preserve protected recovery history. If the target cannot retain the current state, keep the compatible release until a supported migration is available. Never reseed the state or replace it with a previous copy. Resume a single compatible controller, replay the existing request keys and check the original operation IDs, intent and retry deadlines.

### Isolated controller failover

The default deployment uses one controller. To exercise controller handover on **one isolated K3s node**, set `ROUTER_LEADER_ELECTION=true` alongside `ROUTER_LIFECYCLE_ENABLED=true` on both participants. Supply `ROUTER_POD_UID` from `metadata.uid` and `ROUTER_SINGLE_NODE_HOSTNAME` from the common test node's hostname label. Pin both controller Pods and the game StatefulSet templates to that node with `nodeSelector["kubernetes.io/hostname"]`. Require the `saved` claim template to use `local-path`. Run only election participants with lifecycle write access during this test.

Precreate a [coordination.k8s.io/v1 Lease](https://kubernetes.io/docs/reference/kubernetes-api/coordination/lease-v1/) named `astro-router-control` in `astro-router` with an empty `spec`. Grant the controller ServiceAccount named `get` and `update` on this Lease. Give each controller process a unique identity combining its Pod UID and a random UUID. Acquire an empty Lease or observe a competing holder's unchanged version for 30 seconds on a local monotonic clock. Use a `resourceVersion` precondition to acquire and renew. Renew every three seconds and stop serving within ten seconds of the start of the last successful renewal.

Only the holder binds the control socket and runs lifecycle workers. A follower stays unready for the TCP probe. Test the elected endpoint directly or through a Service selecting the ready Pod. Expect one ready participant during this exercise. A failed renewal, changed owner or invalid Lease ends the leader session and closes its listener. A new holder rereads the existing ConfigMaps, workloads and current checker observations. Verify the holder, Lease UID and term, local deadline, and node-pinned local storage profile before lifecycle state and scale writes. Retain the existing resource version check on every update.

The Lease coordinates cooperating controllers. Kubernetes evaluates each write independently, so a Lease check cannot atomically fence an outstanding write to another resource or prevent a partitioned storage writer. Keep this opt-in exercise scoped to the single test node. Multi-node activation requires independent storage fencing and reconnection verification in [the failover plan](https://github.com/astroneer-cluster/astroneeer-cluster/blob/main/docs/design/kubernetes-multinode.md#failover-verification-checklist).

### Replicated-world recovery

The static registry can designate a protected server with `"recovery":{"authority":"storage-a","max_age_seconds":15}`. The authority is an opaque deployment identity. Use the same immutable registry for control and relay. A protected server requires a trusted pre-loss writer record in `state.json`, bound to that policy, the registered server, StatefulSet and volume. Never reconstruct a missing record from the current Pod. Persist the recovery attempt and the highest accepted generation and target alongside the lifecycle operation with the same version precondition. Re-read current evidence on every retry. A persisted target alone cannot authorize a start, a route, or readiness.

Coordinate any policy change or removal while the world is offline. Stop the game, disable automatic replacement, drain existing relay flows and quiesce all controllers and relays before changing the registry. Verify the previous writers remain excluded and the destination storage profile permits safe operation before migrating the state and restarting the participants together. The relay and ordinary status reads rely on the local registry and cannot detect policy removal from another process.

Without the opt-in provider, protected starts wait until the operation deadline, status returns 503 and the relay withholds protected listeners. Stop and maintenance remain available. A static relay with only protected listeners and no provider delivery refuses startup.

#### Isolated provider integration

Set `ROUTER_RECOVERY_ENABLED=true` on control and relay only for the [isolated storage authority](https://github.com/astroneer-cluster/astroneeer-cluster/issues/42). Use exclusively protected static registrations in this profile, with lifecycle and Lease election enabled, the controller Pod UID and the relay mTLS setup described below. Keep dynamic routing and static IP ACLs disabled. Configure control with `ROUTER_RECOVERY_AUTHORITY` matching the registry, an HTTPS origin in `ROUTER_RECOVERY_URL`, a dedicated CA in `ROUTER_RECOVERY_SERVER_CA_FILE` and the controller identity in `ROUTER_RECOVERY_CLIENT_CERT_FILE` and `ROUTER_RECOVERY_CLIENT_KEY_FILE`. Grant control read access to the registered Pods, StatefulSets, saved claims, PVs, Nodes and relay Pods. The provider must enforce exclusive write access independently for the entire volume lifetime.

Read `GET /v1/recovery/{server_id}` over mTLS. Require a fresh `observed_at` in Unix seconds and explicit nullable `evidence` and `mount`. For pre-loss enrollment require the authority's first mounted generation, no recovery decision, and a matching running game. Persist the provider's writer and volume with a fresh attempt UUID before considering a replacement. Verify the bound retained claim and reciprocal PV reference, CSI identity, live Pod owner, writable saved mount, game UDP port and Node UID. Hold an unrecorded or mismatched replacement.

With recovery enabled, the default `lab` profile accepts only StorageClass `astro-worlds-lab` and CSI driver `lab.astro.invalid`. For the isolated QEMU test in [cluster #42](https://github.com/astroneer-cluster/astroneeer-cluster/issues/42), set `ROUTER_RECOVERY_PROFILE=longhorn-qemu` on control. This profile requires StorageClass `astro-worlds`, CSI driver `driver.longhorn.io` and the external host fence and admission controls. Require the same class on the saved claim template, PVC and PV. Reject unknown profiles and explicit profiles with recovery disabled.

The QEMU authority can report both fields null after it has quarantined the first writer and before the replacement attaches. A fresh authenticated response in this state permits only a proposal for a scheduled Pending Pod with a new UID on a different node. It requires a previously enrolled generation 1 writer, the same volume and no admitted replacement. Recheck the target, operation, deadline and Lease before requesting a grant. Keep readiness and relay delivery closed until a fresh grant and matching mount are observed. The profile remains opt-in and requires independent enforcement during the entire recovery.

Only in the Longhorn/QEMU exercise, allow up to two fresh-connection retries for a Lease GET and one for another Kubernetes GET interrupted by a transport failure, timeout or HTTP 502, 503 or 504. Bound all attempts together by the original three-second request timeout and the existing leader deadline. A missing, malformed, unauthorized or changed Lease immediately fails the check. Never extend leadership or UDP delivery on a failed read. An unready follower can continue its campaign in process after a transient read failure, a conflicting acquisition or an ambiguous acquisition response. Always read the Lease again before another acquisition and after a successful write. Preserve the 30-second local observation interval only for an unchanged UID and resource version. Do not retry a renewal write or reuse an earlier permission.

Keep Lease renewal connections separate from workload polling. On loss of leadership, revoke the old term, drop both listeners and all their workers, then campaign as a new candidate without waiting for a container restart. Reread the durable operation, recovery attempt and intent. Respect stop and maintenance on handover. Test ambiguous operations and the full takeover delay again after a changed Lease version.

When an enrolled Longhorn world has no active operation or retry, its periodic worker can compare the live Pod UID to the current recorded writer. An unchanged Pod needs no further work on that tick. This check grants no permission. Run full recovery checks on enrollment and replacement, on active operations, and for every status and relay authorization. Never use the idle check to complete an operation, return readiness or forward traffic.

The active controller may propose a scheduled replacement with `PUT /v1/recovery/{server_id}` carrying `attempt`, `target` and `expected_generation` after checking the current operation, Lease and storage state. The storage authority fences every prior generation and validates the exact target at attachment and write time. Re-read the decision after a lost response. Require the original attempt, authority, matching observation time, a monotonic grant and a current independent mount before using the writer. This profile covers recovery with one desired replica. A zero-replica set lacks an assigned replacement Pod UID, so protected scale-up stays held.

Each attempt keeps the original writer's node name and UID excluded for its lifetime, including when the old node rejoins. A new generation may authorize a new Pod on the replacement node or a third node. Returning the world to the original node requires a separate offline migration and a new trusted enrollment.

The relay obtains `GET /internal/relay/recovery/{server_id}` over the existing relay-only mTLS listener. Control validates the caller Pod, current Lease, intent, provider and mounted game. A positive response pins a private Pod IPv4 address, Pod UID, generation and registered endpoint for at most two seconds from request start, capped by evidence expiry. Allow launcher UDP while the checker is loading. End flows on a changed target, denied refresh or expiry. Verify both directions including retries. A game Pod IP must remain reserved until all leases for it have expired. Production failover requires independent storage enforcement, address quarantine and integrated fault verification.

Use a TCP readiness probe on control port 8443 so that only the Lease holder serves ports 8443 and 8445. After a 503 the relay withdraws its route and retries through the Service on a new connection. Verify that only a fresh response for the same or a higher authorized generation can restore delivery after handover.

Spread protected relay requests evenly by registered server ID over a monotonic 600 ms interval. For shorter grants, reduce the interval to 30% of the granted lifetime. Keep at most one request in flight per world. Skip missed intervals and retry promptly if a reply took longer than one interval. Count the two-second maximum grant lifetime from the request start, including time spent refreshing. A failure immediately withdraws the route. A stalled request cannot delay expiry of the existing grant or the refresh of another world. Verify prompt withdrawal on denial, discard expired responses and drain active flows on expiry or a target change. Log route availability changes and same-writer renewal acknowledgments that arrive after the old deadline. Include only the registered server ID and elapsed times. A late acknowledgment alone does not establish packet loss.

The [isolated recovery tests](../src/application/lifecycle/tests/recovery.rs) use a pre-seeded `recovery` field containing the registry policy and an attempt UUID associated with the previous writer, volume and generation. The lifecycle worker persists `admitted` before acting. It contains one target, the provider generation and the effective time in Unix seconds. The adapter obtains a separate current observation and rechecks the actual writable mount. A replacement game started before the effective time fails this check. The tests simulate the provider and controller handover.

[Router #26](https://github.com/astroneer-cluster/astro-router/issues/26) depends on [cluster #42](https://github.com/astroneer-cluster/astroneeer-cluster/issues/42) for the [storage authority and attachment interlock](https://github.com/astroneer-cluster/astroneeer-cluster/blob/main/docs/SPEC.md#previous-writer-exclusion-for-replicated-worlds). Kubernetes can recreate a StatefulSet Pod while the desired replica count stays at one. A Router scale check therefore covers only Router requests. Support for replicated claims requires the independent interlock on both manual and autonomous attachment paths before enabling relocation.

Persist the active writer identity before loss and keep the original operation and recovery attempt with the registered server and StatefulSet UID, previous Pod UID and node name and UID, PVC and PV UIDs, CSI driver and volume handle. The authority binds its observation to this attempt and identity and reports the current exclusion generation, its effective time and a separate timestamp for the observation of continued exclusion. Keep recovery pending on unknown writer history or absent, stale, future-dated, mismatched, conflicting or unavailable evidence. Suppress relay traffic for the affected world while the recovery authorization is uncertain. Holder and Lease checks remain independent of the storage evidence. An unavailable observation does not spend a recovery attempt. Respect explicit stop, maintenance and the operation deadline throughout the hold.

The provider must enforce the current generation at attachment and write enablement for a single target node UID and Pod UID. A new target requires a new generation and exclusion of any earlier or ambiguously admitted writer. Timeout or restart cannot release exclusion. After the authority permits attachment, resume the original operation under one leader. Once the authorized replacement Pod has mounted the claim, allow the launcher's UDP checks while checker readiness is still pending. Require the same PVC UID, PV UID and CSI volume handle, a new Pod UID on a different node, and a fresh checker result after the current game container started. After the checker probe, recheck the authority observation, generation, target and current lifecycle intent before reporting readiness. Exercise operation replay after controller loss, node return, stale and mismatched observations, and an automatically recreated StatefulSet Pod without an authorization. The existing single-node Lease exercise and the replicated-claim provisioning restriction remain the implemented boundaries until the authority and interlock are verified.

## Local Compose runtime

On a Linux Docker host, run `astro-router compose-runtime <server-id> <status|start|stop>` to operate an already installed project. The local operator needs the Docker CLI, a system-wide Compose plugin, access to `/var/run/docker.sock` and GNU `/usr/bin/timeout`. The adapter passes only `PATH` from its environment to Docker. Keep these privileges confined to the host adapter. Set `ROUTER_COMPOSE_REGISTRY_FILE` to an operator-owned JSON file like this one.

```json
{"projects":[{"server_id":"factory","directory":"/srv/astroneer/factory"}]}
```

Use the registered server ID as the Compose project name and the checker ID. Require unique server IDs and canonical absolute directories. The selected directory must contain regular `compose.yml` and `compose.checker.yml` files from a trusted installation. Install and update projects separately. Use a fixed argument list with the registered project, directory and both files. Refuse arbitrary command arguments, simultaneous mutations in one directory and foreign projects with the same name.

Before changing state, resolve the full service list with `docker compose --profile '*' config --services`. Require exactly `astroneer` and `checker` because Compose can also start their dependencies. Inspect all Compose-managed containers in the project with `docker compose ps --all`. Require one regular container for each service, both with the registered project name and working directory. Reject extra Compose-managed containers, including orphans and one-off jobs. Compose filters its inventory by configuration-hash metadata. Manually labeled Docker containers fall outside this trusted installation contract.

Return JSON with `server_id`, `astroneer` and `checker` Docker states. Running containers describe the runtime only. World readiness depends on the checker.

Use Compose `start` to bring up both services and `stop` to shut them down with their configured grace periods. Skip mutations when the target already holds. Defer startup during Docker recovery. Report paused, dead, removing or ambiguous instances without mutating them. Allow ten seconds per inspection and five minutes per start or stop command, followed by a two-second kill grace period. Reinspect after a successful change and require both services running for start, or created/exited for stop. Return a nonzero exit on failure, timeout or a pending transition. After an ambiguous result, inspect again before retrying. Preserve the installed containers, port mappings and world mounts.

After an independent game restart, a running checker can retain the previous network namespace with `network_mode: service:astroneer`. If the game serves UDP but the checker reports `udp_port_not_bound`, compare both network namespaces. When they differ, stop just the checker in that project and run `compose-runtime <server-id> start` to rejoin the running game's network. Verify the new sample through `run/checker.sock`.

Check two isolated direct-publish projects with simulated game processes and real checkers, including both stopped, checker-only stop, replay and cross-project isolation. Exercise invalid registrations, mismatched runtime identities, Docker recovery and timeouts with fixtures. Verify the [local Compose HTTP socket](#local-compose-http-socket), [durable operation state](#durable-compose-operation-state) and [readiness](#compose-readiness) through `run/checker.sock`.

### Compose readiness

Run `astro-router compose-readiness <server-id>` as root on the local Linux Docker host under the same project lock and registration rules. The caller needs permission to inspect both containers' network namespaces through Linux procfs and connect to the checker socket. Membership in the Docker group alone can leave those namespaces unreadable. Use a local Docker daemon in the host PID namespace and the trusted Compose template with `./run` bound at `/run/astroneer-checker`. The command returns JSON such as `{"server_id":"factory","ready":true,"reason":"ready"}` and succeeds only when ready. Keep the `compose-runtime` output stable.

Resolve the full container IDs with Compose and inspect the running game and checker before and after the Unix request. Require the same IDs, Docker start times, network namespace device/inode and socket device/inode throughout. The checker must share the game's namespace. Only call `GET /status` through the registered project's `run/checker.sock` with a three-second timeout, no redirects, HTTP 200 and a 64 KiB response limit. Keep the socket path within Linux's Unix socket path limit.

Follow the [integrated timing contract](https://github.com/astroneer-cluster/astroneeer-cluster/blob/main/docs/SPEC.md#compose-readiness-for-the-local-router) from [checker #20](https://github.com/astroneer-cluster/astro-checker/issues/20). Require the registered server ID, `game.StartedAt < local.probe_started_at <= local.checked_at`, `local.sample_age_ms` between 0 and 30000, state `ready`, a bound UDP port, an RCON response and a nonblank world. Reject probes starting at or before the current checker's start and future completion times. Missing timing data from an older checker cannot complete startup.

Report `game_stopped` for an exited or created game, `checker_unavailable` for a stopped or unreachable checker and `rcon_unavailable` for a fresh RCON failure with a bound UDP port. An incomplete Compose project returns `runtime_unavailable`. Unreadable or different namespaces yield `namespace_unavailable` or `namespace_mismatch`. A changed pair returns `runtime_changed`. Stale probes, a different server and other negative game observations yield `stale_sample`, `checker_mismatch` and `game_unready`. An invalid registration, busy project or invalid service list fails before the readiness check.

Verify a probe spanning a game restart, an instance changing during the request, different namespaces, stale and malformed samples, and separate results for a stopped game, an unavailable checker and RCON-only failure. Exercise two isolated projects with real checkers and confirm the other project's sockets and direct mappings survive.

### Durable Compose operation state

Follow [the integrated contract](https://github.com/astroneer-cluster/astroneeer-cluster/issues/205). On the local Docker host, use root and `astro-router compose-init <server-id>` to opt a registered project into local control. Create a missing record only on explicit initialization. Preserve valid records, reject damaged state and bind each record to the canonical project directory and ID. Use automatic intent with on-demand policy and empty history for a new record.

Run one `astro-router compose-control` process. Require root-owned private state in `/var/lib/astro-router/compose` (0700) and `<server-id>.json` (0600), with trusted ancestors and no links. Acquire the controller lock before starting workers. Use one worker per registered project and the same directory lock as `compose-runtime`. Persist operation history, intent, attempt and retry time by writing and syncing a private temporary file, atomic replacement and directory sync. Missing or invalid state cannot trigger Docker commands.

Only an active operation can change the containers. Fail expired work before issuing a command. Inspect the registered containers again before every decision, including after a controller replacement or uncertain command result. Write each attempt before invoking Compose and keep the project lock with the bounded child command. A failed inspection or a busy project leaves the retry budget intact. Start waits for Docker recovery, checks both services and requires current checker readiness. A running pair with a missing checker response or RCON failure stays pending. Stop waits for both services to stop and keeps stopped intent across controller replacement. Allow up to five mutation attempts with waits of 2, 4, 8, 16 and 32 seconds and absolute deadlines of 15 minutes for start and five minutes for stop. Verify missing or corrupted records, replacement after checkpoint, retry exhaustion, duplicate associations, stopped intent and isolation.

### Local Compose HTTP socket

Serve the [local control API](https://github.com/astroneer-cluster/astroneeer-cluster/blob/main/docs/SPEC.md#durable-compose-operations-and-local-control) only on `/run/astro-router/compose.sock`. Require root ownership and mode 0700 on the directory and 0600 on the socket. Take both writer and runtime directory locks first. Replace only a stale root socket with the expected permissions and remove only the bound inode on graceful shutdown. Check peer UID 0 on every accepted connection. Use one HTTP/1 request per connection with at most 64 concurrent connections and a 60-second deadline. Expose no TCP listener.

- Submit an empty `POST /servers/{id}/start` or `POST /servers/{id}/stop` with exactly one `Idempotency-Key` containing 1–128 visible ASCII characters without spaces. Return 202 for new and active work and 200 for completed replays. Match keys by project, local root actor and action. Join concurrent matching requests. Refuse new keys after 512 associations per project. Keep active associations and retain completed ones for 24 hours.
- Read `GET /servers/{id}/operations/{operation_id}` for the operation with HTTP 200. Use the [lifecycle operation JSON](#lifecycle-operations) on submission and lookup. Serialize updates per project and keep submissions and lookups available during Docker work. Save acceptance before replying.
- Read `GET /servers/{id}/status` for the `compose-readiness` JSON, including negative observations, with HTTP 200. Reuse its registration checks, Docker project lock and Unix checker limits.
- Require empty bodies and no query. Set `Cache-Control: no-store`. Return 400 for malformed requests, 404 for missing registrations or operations, 409 for new opposing operations or maintenance and 503 for unavailable state or capacity. A busy Docker project or an unavailable runtime also returns 503 on status.

Verify root-only access, safe stale socket handling, replay, competing requests, replacement during an active command, recovery after a timeout and independent progress on a second project.

After a failed directory sync, require a successful sync before confirming a visible operation by replay or lookup. Retry a busy status request later. A shutdown signal during inspection prevents a fresh mutation. Allow in-flight commands to finish under the existing deadline before starting a replacement controller.

## Checker readiness

The controller reads `GET https://{server_id}-checker.astro-servers.svc:8443/status` for the selected server. Use the platform-approved server ID, verify the checker CA and service hostname, and present a router health client certificate. Limit the call to three seconds and accept an HTTP 200 JSON response of at most 64 KiB. Use the cluster checker CA for trust and connect directly to the registered Service without redirects.

A startup candidate must match the expected server ID and the UID of its current Pod. Require an RFC 3339 `local.probe_started_at` strictly after the game container's current `state.running.startedAt` and at or before `local.checked_at`. Accept `local.sample_age_ms` up to 30000. Also require `local.state=ready`, `local.udp_bound=true`, `local.rcon_responded=true`, and a nonblank `world.name`. Missing or invalid observations, transport failures, and stale samples keep startup unconfirmed. Before committing the transition, the controller checks that the current Pod UID and game container start time still match those used for the request.

For [#63](https://github.com/astroneer-cluster/astro-router/issues/63), include elapsed monotonic time during the final Kubernetes workload read in the sample age. If another request holds the server lock when the controller is ready to record success, discard that observation. Require a fresh check of the current game on a later tick, even when an idempotent replay left the ConfigMap version unchanged. Preserve the original operation, deadline and scale history.

Run this check by hand with `astro-router check-readiness <server-id> <pod-uid> <game-started-at>`. The caller supplies values from the current Pod. The command exits successfully only when the returned observation qualifies. Configure it with `ROUTER_CHECKER_SERVER_CA_FILE`, `ROUTER_CHECKER_CLIENT_CERT_FILE`, and `ROUTER_CHECKER_CLIENT_KEY_FILE`. The controller uses the same check for status and reconciliation.

## UDP contract

The routing table uses the external `IP:port` or the unique relay listener port that the load balancer maps it to. Two DNS names pointing to the same IP and `8777/UDP` are indistinguishable to the router. With different destination IPs, both servers can use public `8777/UDP` and map it to different internal Service ports. Forward client datagrams unchanged and apply per-server and per-client flow tracking and idle limits. An idle timeout closes only the affected UDP flow.

### Planned replacement experiment

For [#29](https://github.com/astroneer-cluster/astro-router/issues/29), reproduce a change of serving replica on loopback with two worlds and two replicas of the static relay. Use the same client sockets against both worlds. Keep one group on the surviving replica, move another during live traffic and probe both worlds with a new client after retirement.

Record each request at the client and game and each reply at the game and client on a single monotonic clock. Correlate by world, client and sequence. Include the selected listener, actual game-facing peer, reply source, duplicates and the longest per-flow gap between deliveries. Hold one set of game replies across retirement and send one set of requests to the stale endpoint. Check both directions independently. Reject any cross-world delivery, wrong reply source or loss on the unaffected replica. Compare with keeping established flows on the original listener until they finish.

Run `cargo test --locked planned_replacement -- --nocapture` to compare both cases. Set `ROUTER_TEST_TRACE=1` to print the 12 established flows over 40 exchanges each. Sequence 18 waits for the destinations of sequence 19 to open. In the replacement case, retire replica 0 before releasing those replies and direct sequence 20 to the old listener for the six moved flows. In the drain case the original listeners serve all established flows through sequence 39. Probe both surviving listeners from a new socket after retirement.

After retirement, passive sockets reserve the old listener addresses and count stale requests. Reply intervals include test pacing and synchronization. The fixture controls endpoint selection and the retirement boundary. Measure Kubernetes Service convergence and Steam continuity separately. Keep the [empty-world rollout policy](https://github.com/astroneer-cluster/astroneeer-cluster/blob/main/docs/guides/provisioning.md#empty-world-playit-relay-rollout) until isolated replacement, rollback and socket owner loss have been verified.

### Isolated socket owner

Run `python3 tests/relay_socket_lab.py` on Linux for the single-host comparison. Add `--trace <new-file>` for per-packet JSON lines. The driver controls two frontend assignments and uses two owner processes in one network namespace. It keeps six flows on the surviving worker and varies the six on the retiring side. It compares retaining the original assignments, transferring connected sockets over Unix IPC, and retaining the original owners while updating their logical return paths. Negative controls send replies to a retired frontend or kill one owner while six replies are pending. Timings include IPC, process startup and test pacing. Reusing a retired UDP tuple invalidates the owner crash trial.

Unix descriptor transfer requires a common kernel and leaves the socket in its original network namespace. A live game may indefinitely delay a drain. Exercise the persistent-owner candidate with actual frontend replacement on Kubernetes before deciding on deployment.

The [integrated experiment](https://github.com/astroneer-cluster/astroneeer-cluster/issues/202) uses two replaceable frontends and **one** owner of the connected game sockets in a disposable cluster. The deployment decision remains open. The static relay, dynamic route delivery, ACLs and empty-world maintenance procedure remain the deployed contracts.

Authenticate both sides of the internal link and bind each frontend to a live Pod UID. The controller authorizes a unique owner generation for up to ten seconds from the start of a successful request. Renew every three seconds. Both frontend and owner fail closed at the monotonic deadline. Fence the previous generation before activating a successor. After lost grant state the controller waits out a full ten seconds and allocates a fresh generation. The successor must acquire current routes before sending.

The owner derives the destination from controller authority. Key the flow by server ID, registration UID where present, listener, route revision and client IP and port. The owner grants one current frontend an increasing return-path epoch on authenticated handoff. Reject old generations, retired epochs, repeated or regressing sequence numbers in each direction and unauthorized senders. The original game datagram stays unchanged. Send replies through the active frontend's original listener only.

Revalidate ownership, frontend authorization, route and source policy at each send in both directions, including dequeued messages. Use the earliest existing monotonic deadline. Failure to refresh cannot extend authorization. Revoke a flow and discard queued packets on expiry, withdrawal or destination change. Apply the static relay's 1024 total, 128 per listener, 32 per source per listener, 60 seconds idle, 128 KiB and 128 queued datagram limits at the owner.

Replace a frontend and reverse the change under load. For each controlled run, require 480/480 exchanges across two worlds, no duplicates, stable game peers, correct reply sources and zero cross-world delivery. Test replay, expired routes, queue bounds and isolation past grant expiry. Separately measure owner failure and any reconnect requirement. On K3s, record actual loss and longest gaps. Confirm both Steam clients remain playable with fresh rosters and unchanged worlds without a manual reconnect. To restore the deployed topology, close public ingress, verify empty worlds, revoke the experimental grants and wait for expiry. Restore both standalone relays and check current routes and two-way traffic before reopening public ingress.

### Optional relay diagnostics

Set `ROUTER_RELAY_STATS_ENABLED=true` on control and relay to enable authenticated reporting. The default is off. Static sites opting in need the same relay mTLS credentials, port 8445 connectivity, downward API identity, Pod IP preservation and control Pod read permission described under dynamic delivery. Counter collection is independent of route distribution and ACKs. The relay retains its existing UDP limits and has no Kubernetes token.

Every ten seconds the relay sends a bounded `POST /internal/relay/stats` to the existing relay mTLS listener. Verify the live Pod identity before accepting reports. Replace the previous sample from that Pod, expire samples after 30 seconds and keep at most 16 reporting Pods. Exclude client addresses and datagram contents. Each listener tracks rejected datagrams by listener, source and global capacity, active flows and up to four recently closed flows. Each flow has an opaque local ID, datagram counts in both directions, queue drops, unsent datagrams at close and an optional termination reason. Successful sends measure local socket acceptance. A difference between received and sent counts can include queued traffic while a flow is open.

Use `GET /servers/{id}/relay` on the API-only mTLS control listener with the same delegated identity headers required by lifecycle operations. Accept view or operate for exactly the selected server. Return only matching listener reports under `relays` with the relay Pod UID and sample age. Require the current installed route, revision and target Pod for dynamic reads. Return 403 for invalid delegation, 404 for an unknown server or disabled route, 503 for unavailable evidence and 200 for a fresh sample. This read does not change lifecycle state, readiness or the normal status body.

The POST body is a JSON array of listener objects with a 768 KiB cap. A valid report receives 204. An oversized, malformed or over-capacity report receives 400. Control returns a per-server projection like this one.

```json
{"server_id":"factory","relays":[{"relay_pod_uid":"pod-1","age_ms":32,"listener":{"server_id":"factory","listener_port":18777,"route_revision":null,"limit_drops":{"listener":0,"source":0,"global":0},"flows":[{"id":1,"from_client":24,"to_game":22,"from_game":10,"to_client":10,"queue_full":1,"unsent":1,"closed":"send_game"}]}}]}
```

`closed` is null while active. On termination it records `idle`, `disconnected`, `resolve`, `connect`, `send_game`, `receive_game` or `send_client`. Add `queue_full` and `unsent` to count drops within the flow. Limit drops happen before a flow opens. IDs restart with a new listener. `age_ms` measures elapsed time since control accepted the report. Reporting delays or high session turnover can leave gaps between samples.

Verify isolated UDP request and response attribution, capacity and failure counts, expiry, retention, malformed inputs, authorization, cross-world isolation and unchanged routing. Test both native image architectures in CI.

### Static relay

Run `astro-router relay` with `ROUTER_REGISTRY_FILE`. In the default `listener` mode, bind each registered `listener_port` on the IPv4 wildcard address. The ingress load balancer maps each public endpoint to its dedicated listener port. Set `ROUTER_RELAY_BIND_MODE=endpoint` to bind the registered IPv4 `endpoint` directly when the relay host owns each address. Replies use the same listener socket that received the datagram. Open all configured listeners before forwarding any traffic. Reject empty registries or registries with more than 128 listeners.

Resolve each backend exclusively from `{server_id}-game.astro-servers.svc` and its registered `game_service_port`. This optional integer defaults to 8777 when omitted. Reject zero, null, invalid and out-of-range ports. Existing direct registries continue to map listeners such as 18777 and 18778 to UDP 8777 on distinct Services.

For the [Playit pilot](https://github.com/astroneer-cluster/astro-router/issues/18), the installer sets the same UDP port on the public endpoint, origin Service, relay listener, game Service, Pod and advertised address. Verify a nondefault port through the relay and the legacy default on a second world. Keep the two listeners unique.

Use a connected backend socket per client IP and port on each listener so responses reach only the originating client. Limit each relay to 1024 live flows, 128 per listener, and 32 per source IP on each listener. Reject new flows over these limits. Expire a flow after 60 seconds without traffic in either direction.

Resolve each game Service per listener before forwarding. Refresh independently of client traffic every 30 seconds, with a one-second timeout per lookup. Retry failures after one second. Suspend new admissions on the first failed refresh. Keep existing flows for two consecutive failures. A third failure or a changed backend invalidates old flows. Without a resolved address, reject traffic until resolution succeeds. The relay uses no Kubernetes credentials and forwards startup traffic as soon as the assigned Service has a working Pod endpoint. It does not consult world readiness or synthesize a response.

Send client datagrams immediately on the connected socket. Only socket backpressure may defer a send. Preserve order with a per-client retry budget of 128 KiB and at most 128 datagrams, charging at least 1 KiB per datagram until sending completes. Count overflow as `queue_full`. Keep other clients and replies to the same client moving during retries. A successful send means the local socket accepted the datagram.

Verify bursts on new and existing flows for exact count, order and payload in both directions. Check independent progress during a stalled send or refresh, expiry after bidirectional inactivity, recovery after failed resolution and isolation across static and dynamic routes. Compare loopback latency with a direct path and verify live flight separately before rollout.

Keep static Service identities stable while forwarding. When changing a static reservation or replacing its Service, drain the old relay assignment before moving its address or listener to another server. Verify two isolated backend round trips with the same client under both address layouts before deployment. Verify the launcher, PlayFab registration and Steam client joins separately.

### Static IP ACL contract

[Cluster #152](https://github.com/astroneer-cluster/astroneeer-cluster/issues/152) coordinates this design with [API #30](https://github.com/astroneer-cluster/astro-api/issues/30) and [installer #155](https://github.com/astroneer-cluster/astroneeer-cluster/issues/155). [Router #42](https://github.com/astroneer-cluster/astro-router/issues/42) owns control and delivery. [Router #43](https://github.com/astroneer-cluster/astro-router/issues/43) owns UDP enforcement. Both are prerequisites for activating the feature. It is separate from the game's player whitelist.

#### Static bindings

The control implementation accepts the [annotated registry](../tests/fixtures/static-acl-registry.json) and [initial factory state](../tests/fixtures/static-acl.json). Before enabling managed listeners, verify both binaries report `static-ip-acl/v1` on its own line in `astro-router capabilities`.

Keep existing unannotated registries open by default. Set `ROUTER_STATIC_IP_ACL_ENABLED=true` on both control and relay for a managed installation. Use one controller and one `Recreate` relay in listener mode on the designated node. Keep dynamic delivery and leader election disabled. With the flag, require an explicit `ip_acl_path` on every static server. Reject annotated registries with the flag off.

| Path | Meaning |
| --- | --- |
| `managed` | Direct UDP with verified source preservation. Require a unique `ip_acl_binding_id` (canonical lowercase UUID) for this assignment. Only a valid leased policy can permit traffic. |
| `upstream` | Playit, SNAT or other rewritten sources. Filter at the source-preserving gateway. |
| `legacy` | Explicitly retain the existing open listener during migration. |

Only managed paths may have a binding ID. Drain traffic before changing an assignment. On server recreation or endpoint, listener or backend reassignment, allocate a fresh binding and seed a new policy. Keep the same binding and state through ordinary upgrades. Never reuse grants by port. Prevent ingress during any transition back to a version without enforcement.

#### Operator requests

Use the existing API-only mTLS socket on 8443 and the three lifecycle delegation headers. Require `operate` for reads and writes, with exactly the registered server ID. Handle these requests independently of lifecycle workers, desired replicas and checker readiness. A stopped world remains editable. Never start it to apply an ACL.

| Request under `/servers/{id}/ip-acl` | Body |
| --- | --- |
| `GET` | Empty |
| `POST /entries` | `{"cidr":"192.0.2.45","expires_at":null}` |
| `DELETE /entries/{entry_id}` | Empty |
| `PUT /mode` | `{"mode":"allowlist"}` or `{"mode":"open"}` |

Reject queries, unexpected fields, duplicate fields and bodies over 4096 bytes. POST and PUT use `application/json` with optional UTF-8 charset. Mutations require a single lifecycle-format `Idempotency-Key` and one `If-Match` of the form `"<binding_id>:<desired_revision>"` constructed from the last read. Reject wildcards and lists. Send `Cache-Control: no-store` on all responses. Omit ETag because acknowledgement state changes independently.

Normalize strict dotted-decimal IPv4 to `/32` or mask host bits for a decimal prefix of 1–32. Reject leading zeroes, IPv6 and `/0`. Allow overlapping networks but only one entry per normalized CIDR. Limit each binding to 256 entries. Assign stable canonical lowercase UUIDs. Omitted or null expiry means no expiry. Otherwise require a future UTC whole second in `YYYY-MM-DDTHH:MM:SSZ` form. Keep expired entries visible and counted until removed. Retain entries across mode changes.

Return the full current view on success. For example, after a change awaiting a relay:

```json
{"server_id":"factory","binding_id":"8f001a53-296c-40fe-aee0-227c95a536c9","listener_port":8777,"mode":"allowlist","entries":[{"entry_id":"c723b144-b90c-40b6-8b67-04c3d175b698","cidr":"192.0.2.45/32","expires_at":null}],"desired_revision":2,"applied_revision":null,"status":"pending"}
```

GET returns 200. For an unmanaged registration return `status: "unsupported"`, its server ID and listener, empty entries and null binding, mode and revisions. A successful mutation returns 200 for `applied` or 202 for `pending` or `failed`. Only `applied` has a non-null applied revision, equal to the desired revision. A failed propagation leaves the committed state available for subsequent delivery.

Return JSON errors with one `code` field. Never include addresses, headers, storage contents or internal errors.

| HTTP | Code |
| --- | --- |
| 400 | `invalid_acl_request` (including malformed entry ID or precondition), `invalid_idempotency_key` |
| 403 | `forbidden` for invalid delegation or insufficient permission |
| 404 | `not_found` for an unknown static server or missing entry |
| 405 | `method_not_allowed` with the route's allowed method |
| 409 | `acl_unsupported` for unmanaged writes, `acl_conflict` for duplicate CIDR or entry capacity, `idempotency_conflict` for divergent reuse |
| 412 | `stale_revision` for stale binding or revision |
| 413 | `payload_too_large` |
| 428 | `precondition_required` for absent If-Match |
| 503 | `upstream_unavailable` for invalid or unavailable storage, exhausted replay space or ambiguous persistence |

#### Durable state

Precreate `astro-router-acl-{id}` in `astro-router` for each managed server. Grant only control named ConfigMap `get` and `update` using `resourceNames`. Seed `data["acl.json"]` once, for example:

```json
{"server_id":"factory","binding_id":"8f001a53-296c-40fe-aee0-227c95a536c9","listener_port":8777,"mode":"allowlist","entries":[],"desired_revision":1,"replays":[]}
```

Validate the complete record against the static binding on every read. Never recreate missing data or default to open on error. Commit edits and replay records together with a `resourceVersion` precondition. Reevaluate conflicts from fresh state. Each change increments the desired revision once within 1–9007199254740991. A same-mode PUT records a replay without incrementing the revision.

Retain up to 512 accepted requests per binding for 24 hours. Match the delegated actor and key before rejecting stale preconditions or elapsed expiry. Compare the normalized target, body and If-Match with the accepted request. An identical retry reads the current view without another write if its resulting revision is current. Return 412 if superseded. Reject divergent reuse with 409. Keep serving replays at capacity.

#### Relay delivery and evidence

Reuse the private relay mTLS identity, headers and trust roots on 8445 described in [single-node route delivery](#single-node-route-delivery). No public port or relay Kubernetes token is needed. Grant control Pod `get` in `astro-router` without list or writes. Require the live, non-terminating relay Pod's name, UID, label, ServiceAccount and direct peer IP. Verify its designated node selector against `ROUTER_SINGLE_NODE_HOSTNAME`, its running relay container identity and the UDP hostPort and containerPort for each managed listener. Only the pinned singleton may serve these hostPorts. A Service's ready EndpointSlices alone cannot prove hostPort coverage.

1. `GET /internal/relay/ip-acls` returns `snapshot_id`, a one-use `receipt`, `ttl_ms: 15000` and a complete `policies` array. Each item contains `server_id`, `binding_id`, `endpoint`, `listener_port`, `game_service_port`, `mode`, `entries` and `desired_revision`. Verify all route fields against the immutable local registry. Omit unavailable policies to withdraw their listeners. Reject malformed, duplicate, foreign or regressing data.
2. Apply the snapshot and finish revocations before sending `POST /internal/relay/ip-acls/{snapshot_id}/ack` with `{"receipt":"<receipt>"}`. Return 204 for a fresh receipt bound to the same live relay instance and current snapshot. Reject stale, reused, expired or foreign receipts. Use monotonic lease time from before the GET and deduct the five-second GET timeout from the controller's evidence lifetime. A failed refresh cannot extend the lease.
3. Require at least one ready relay and fresh coverage of the exact current binding and policy from every eligible serving relay. Revalidate the live instance for status. Withhold applied status for 15 seconds after control restart or relay replacement to outlive any previous lease. Missing, partial or stale coverage yields pending, then failed after 15 seconds from the first pending observation for that revision. Reset on fresh full coverage, a new revision or control restart.

#### UDP enforcement and verification

Check the observed IPv4 source immediately after each receive and before flow lookup, allocation or forwarding. Open mode admits all sources on the assigned route. Allowlist mode requires at least one unexpired match. An empty list denies all. For managed paths reject traffic in both directions on cold start, missing or invalid policy, binding mismatch or lease expiry, including while waiting for control recovery.

Recheck queued sends and replies. On revocation, expiry or withdrawal, discard affected packets, stop the corresponding workers and release permits before acknowledging application. Keep other worlds and still-authorized flows active. Preserve flow caps, ordering and startup traffic for admitted clients. Expose aggregate admitted, denied and expiry counters and applied revision without source addresses or payloads.

Refresh every two seconds on the dedicated 8445 connection. Limit a full response to 8 MiB to accommodate 128 policies with 256 entries each. A transport outage can retain an existing lease only to its original deadline. Withdraw untrusted snapshots and refuse their acknowledgements. Never restore a lower revision or different content under the same revision. Keep host clocks synchronized for UTC expiry. Guard local expiry against a backward wall-clock step during process lifetime. Report bounded cumulative counts and the currently leased revision per managed server in relay logs every ten seconds.

Test two independent worlds, concurrent edits, stale requests and receipts, ambiguous writes and retries after restart, changed Pod and container identities, entry and lease deadlines, unavailable state, reassigned listeners, CIDR boundaries and overlapping entries. Require zero denied backend datagrams and zero post-revocation replies, including queued work. Verify admitted traffic on the other world during failures. Record isolated UDP, actual K3s, source preservation and Steam verification separately in [orchestrator #38](https://github.com/astroneer-cluster/orchestrator/issues/38).

### Offline reservation check

Before migrating an inventory or enabling a new ingress profile, run the following check with the registration name, Kubernetes UID and expected `status.routeRevision`. Supply the decoded `reservations.json` value of the reservations ConfigMap. Use the same static registry as the running relay.

```sh
ROUTER_REGISTRY_FILE=tests/fixtures/registry.json \
ROUTER_RESERVATIONS_FILE=tests/fixtures/reservations-v2.json \
astro-router check-route contract-test 84c0d959-a65d-40cd-bbc1-947991ebc532 \
  sha256:58996174fa49988129b2eea84abb7183d2a5d6d31a5da8612d04ed2473145c8a
```

This command checks the entire inventory offline. It returns exit code 2 for invalid inputs, conflicting legacy bindings, an absent registration or a stale revision. On success it prints the candidate slot, public endpoint, listener, derived game Service destination and Pod port as JSON. It reads no credentials, contacts no workloads and changes no sockets, resources or route status. Live validation and relay acknowledgements remain prerequisites for `installed`.

Use the [shared reservations contract](https://github.com/astroneer-cluster/astroneeer-cluster/issues/25), [Playit port rule](https://github.com/astroneer-cluster/astroneeer-cluster/issues/28) and synthetic inventories in `tests/fixtures/`. Require a one-to-one match between static servers and legacy slots on ID, endpoint, listener and game Service port. Legacy direct game Services use port 8777. Validate all slots including free ones. Reject unknown versions, unknown fields, nulls, invalid identifiers, zero ports and duplicate slots, owners, UIDs, public tuples or listeners.

* Version 1 keeps its unique IPv4 addresses, public and Pod UDP 8777 and original revision. Infrastructure maps each slot ID to its approved ingress Service.
* Version 2 uses `ingress` of `direct` or `playit` and a unique `originService` and `originServicePort` pair in `astro-router`. Use a lowercase DNS label starting with a letter for the origin Service. Reject unspecified, multicast and broadcast IPv4 addresses. Require `advertisedIpv4` and `advertisedPort` to match the public tuple and `gamePodPort` to equal its port. Direct uses public UDP 8777 and omits `tunnelId`. A shared public IPv4 is valid only with distinct ports.
* Playit requires a unique canonical non-nil lowercase tunnel UUID. Each Playit slot, including a legacy or unassigned slot, uses exactly the same UDP port for `port`, `originServicePort`, `listenerPort`, `gameServicePort`, `gamePodPort` and `advertisedPort`.

Compute `sha256:` followed by the lowercase SHA-256 hex digest of the UTF-8 fields joined by LF without a trailing LF. Use canonical decimal ports. The version 1 fields are `v1, uid, serverId, id, ipv4, port, listenerPort, gameServicePort, advertisedIpv4`. Version 2 uses `v2, uid, serverId, id, ingress, tunnelId, originService, originServicePort, ipv4, port, listenerPort, gameServicePort, gamePodPort, advertisedIpv4, advertisedPort`. Keep the empty line for the omitted direct tunnel ID.

## Dynamically provisioned servers

`astro-api` creates the game resources in `astro-servers` and initially sets the StatefulSet to zero replicas. The controller has read access to the namespaced `AstroneerServer` registry, the `astro-route-reservations` ConfigMap, and the workload, PVC, and Service metadata it validates. It retains ownership of the `statefulsets/scale` writes. See the [dynamic server provisioning contract](https://github.com/astroneer-cluster/astroneeer-cluster/blob/main/docs/SPEC.md#dynamic-server-provisioning).

1. Reconcile entries after `astro-api` reports `resourcesPrepared` for the current registry revision. Verify the registry UID owns the slot in the reservation record. Check the approved ingress Service and its mapping to the reserved listener. Validate the expected StatefulSet and Services in `astro-servers` and confirm the game Service selects only this server. Resolve the game and checker destinations from their approved Service names and ports. Reject arbitrary destination URLs, duplicate server IDs, duplicate public endpoints, and duplicate listener ports. Include existing static assignments when checking for conflicts.
2. Install the route before the initial start. Expose `route.state` as `pending`, `installed`, or `rejected` through the existing `GET /servers/{id}` endpoint. Return the applied `route.revision` with `installed` only when at least one relay serves the slot and every relay eligible to receive traffic for the slot has acknowledged that revision. `installed` confirms relay configuration and does not certify an external connection.
3. Accept the initial `POST /servers/{id}/start` from authenticated `astro-api` with `route_revision` in the JSON body. Require that it match the installed revision. Deduplicate by server, caller, operation type, and the stable `Idempotency-Key` sent by `astro-api`. Persist the lifecycle operation so retries after controller failover return the existing operation ID. Check that any existing PVC has the current registration UID before scaling to one replica. Use `GET /operations/{id}` to report the result. A successful result requires a matching server ID and a fresh checker result for the current game Pod with `local.state=ready`, `local.udp_bound=true`, `local.rcon_responded=true`, and a nonempty `world.name`. Keep external join verification separate.
4. Forward startup UDP to the assigned game Service once its Pod endpoint appears so the launcher can complete its network checks before local readiness. Configure `publishNotReadyAddresses: true` on that game Service and keep the checker health endpoint reachable internally during startup. Verify the named game target resolves to the reserved Pod UDP port. During startup, forward without synthesizing a game response and drop traffic when the assigned backend is missing. [Kubernetes EndpointSlice conditions](https://kubernetes.io/docs/concepts/services-networking/endpoint-slices/#conditions)

### Read-only Kubernetes route preflight

Run `astro-router check-route-resources <server-id> <origin-service> <origin-port>` in a restricted in-cluster inspection Pod with the same `ROUTER_REGISTRY_FILE` as the relay. Supply the approved private origin Service name in `astro-router` and its UDP port from the installation record. This optional check covers v2 slots with an explicit origin. Use `check-route` for offline inventory checks including v1.

Use the projected ServiceAccount token and CA. In `astro-servers`, permit GET of the matching registration, reservations ConfigMap, StatefulSet and game and checker Services. In `astro-router`, permit GET of the approved origin Service and LIST of EndpointSlices. The client filters the list by Service name. No writes, scale permission, credentials for Playit or additional listeners are needed. The default static deployment grants no new permissions.

1. Require `resourcesPrepared=true`, the registration UID, slot owner, endpoint and revision to agree and the supplied origin to match that slot. Accept running `install_route` or `start_server`, and succeeded `start_server`.
2. Require the exact selectors `games.astroneer-cluster.github.io/registration-uid=<uid>`, `app.kubernetes.io/name=astroneer-game` and `app.kubernetes.io/instance=<server-id>` on the StatefulSet and both game and checker Services. Their metadata and the Pod template must carry those labels. The Pod must declare the assigned named UDP game port and the same server identity for the checker. Verify private health and management TCP ports 8443 and 8444. The game Service must publish unready endpoints. An initially stopped game needs no game endpoint.
3. Require a private ClusterIP origin selecting `app.kubernetes.io/name=astro-router-relay`. A [shared origin Service](https://github.com/astroneer-cluster/astro-router/issues/21) can use distinct names and UDP ports for multiple slots. Select exactly one UDP mapping by the reserved origin port. Require its numeric `targetPort` to equal the listener and its port name to be nonempty and unique. Match that name, protocol and listener in every IPv4 EndpointSlice managed by the Kubernetes EndpointSlice controller and owned by the current Service. Require at least one ready relay Pod UID, reject ambiguous or terminating ready endpoints and reject incomplete lists.
4. Read twice within 15 seconds. Reject changes to the resources or eligible relay set between observations. On success, print the registered server ID, route revision and observed relay Pod UIDs as JSON. On failure, exit with code 2 and withhold raw API responses.

The [shared preflight fixture](../tests/fixtures/route-preflight.json) models the seven Kubernetes responses. It includes one game UDP port and only the two checker TCP ports, avoiding ambiguous named target resolution. The observation is for diagnostics. It grants no authorization to start a server or install a route. Full template admission, authenticated per-Pod snapshot acknowledgements, PVC ownership and external verification remain separate gates.

### Retiring registrations

An operator may retain a terminating registration and its occupied reservation after removing the workload. A registration with a deletion timestamp is absent from route discovery. Do not load its removed workload or Services, install a route or start it. Reject it again during validation if deletion began during a read. Keep healthy sibling routes available. Missing resources for an active registration remain an error. The read-only `astro-router capabilities` command reports `skip-terminating-registrations/v1` on its own line. Verify the behavior with a terminating registration beside an active one and with missing resources for an active registration.

### Relay route delivery

| Internal API | Contract |
| --- | --- |
| `GET /internal/relay/routes` | The active controller returns a short-lived complete route snapshot with a snapshot ID. Each entry has `server_id`, `registration_uid`, `route_revision`, `listener_port` and `game_service_port`. Direct routes add `direct_ipv4`. |
| `POST /internal/relay/routes/{snapshot_id}/ack` | A relay acknowledges a snapshot after installing its routes and binding the required sockets. The controller verifies the relay workload identity and Pod UID and ignores acknowledgements from replaced Pods or stale snapshots. |

Apply complete valid snapshots atomically. Bind the relay's readiness to installation of a current snapshot and stop forwarding a dynamic route when its configuration expires or becomes invalid. Before marking a route installed, check the associated ingress Services' EndpointSlices and accept acknowledgements only from the Pods currently eligible to serve the route. On controller leader change, refresh route validation and relay acknowledgements before reporting installation. On relay restart, obtain and acknowledge the current snapshot before accepting traffic. The relay drops datagrams for an unbound or invalid slot.

### Single-node route delivery

Set `ROUTER_DYNAMIC_ROUTES_ENABLED=true` on control and relay only for the isolated profile. The default is off. Use one controller and the relay's `listener` mode. Keep the static registry and all legacy reservations. In control, mount an independently approved `ROUTER_DYNAMIC_ORIGINS_FILE` JSON array. Require unique slot IDs and Service/port pairs. Read the named inventory and the registrations it owns. Deliver only prepared assignments matching the approved profile and preflight checks. Allow at most 128 listeners across static and dynamic routes.

After validating the full inventory, skip slots absent from the current approval list before reading registrations for snapshot refresh and lifecycle reconciliation. A retained assignment outside the approved pool must never delay other routes. Keep explicit lookups unchanged so a prepared registration without an approved slot still reports `rejected`.

* **Playit v2** uses entries such as `{"slot_id":"slot-03","service":"slot-03-relay","port":35769}`. Omit `direct_ipv4`. Require the same port on all hops and the origin name and port from the inventory. Keep v2 direct slots outside dynamic delivery.
* **Direct v1** uses entries such as `{"slot_id":"slot-03","service":"slot-03-relay","port":8777,"direct_ipv4":"192.0.2.3"}`. Require a unique unicast IPv4 address matching both the reserved and registered public address. Reject missing or mismatched approval, nulls, loopback addresses and origin ports other than 8777. Infrastructure maps each public address on UDP 8777 to its own private ClusterIP origin on UDP 8777. Verify its numeric UDP target and each populated EndpointSlice against the unique `listenerPort`. Use the reserved `gameServicePort` to reach the game's private Service, whose named target resolves to Pod UDP 8777. Keep these ports independent. The [v1 fixture](../tests/fixtures/reservations.json) uses 18779 on the relay and 8778 on the game Service for slot-03. The route revision remains the v1 digest. The external forwarding rule requires separate operator verification.

Direct snapshots add `direct_ipv4` to each Direct route. Playit route JSON stays unchanged. Upgrade relays before enabling Direct on control. Older relays reject the new field and cannot acknowledge a Direct snapshot. Require unique public addresses and listeners across Direct and static routes, nonzero backend and listener ports and the existing equal-port rule on Playit. Exercise two distinct public IPv4 addresses on UDP 8777, translated ports, rejected ownership or approval, partial and expired acknowledgements, relay replacement and isolated UDP replies. Keep both profiles on the single-node retained `local-path` / `ReadWriteOnce` scale path. Multiple relay acknowledgements cannot establish previous-writer storage fencing. Replicated-volume startup and multi-node failover remain disabled until independent fencing and recovery are verified.

Expose the internal relay paths for routes, acknowledgements and statistics on a separate `ROUTER_RELAY_CONTROL_LISTEN` socket at `0.0.0.0:8445`, using the control server certificate and a dedicated `ROUTER_RELAY_CLIENT_CA_FILE`. The relay calls `https://astro-router-control.astro-router.svc:8445` with `ROUTER_RELAY_SERVER_CA_FILE`, `ROUTER_RELAY_CLIENT_CERT_FILE`, and `ROUTER_RELAY_CLIENT_KEY_FILE`. Use the downward API to populate `ROUTER_POD_NAME` and `ROUTER_POD_UID`. For each request compare the authenticated relay's `X-Astro-Relay-Pod-Name` and `X-Astro-Relay-Pod-Uid` with a live Pod read in `astro-router`, the relay ServiceAccount, label and direct peer IP. Require Pod IP preservation. Keep Kubernetes credentials on control.

The GET response contains `snapshot_id`, a one-use `receipt`, `ttl_ms` (15000) and the complete dynamic `routes` list. Each entry carries `server_id`, `registration_uid`, `route_revision`, `listener_port` and `game_service_port`. Derive the only allowed destination from the server ID. Validate the complete table and bind all new listeners before activation. Send `{"receipt":"<receipt>"}` to the ACK path after application. A successful ACK returns 204. Reject stale, duplicate, expired or foreign receipts. Expire delivery and ACKs using monotonic deadlines, withdraw invalid listeners and their sessions, and gate the relay TCP readiness probe on port 8446 on a current application. Permit authenticated bootstrap before ready endpoints exist.

Start the relay expiry clock before the GET. Deduct the full five-second request timeout from the controller's acknowledgement window. Retry a stale ACK once against a refreshed snapshot. On invalidation or expiry remove all dynamic listeners and sessions. When the same Pod serves legacy listeners, retain its TCP readiness after the first successful application to preserve legacy Service endpoints during control outages. A relay serving only dynamic routes withdraws readiness on expiry.

While a relay Deployment has zero Pods, K3s can publish an IPv4 EndpointSlice with empty or null `ports` and `endpoints`. Verify its Service owner UID, namespace, labels and controller before treating this placeholder as zero eligible targets. Keep the route pending during bootstrap and require the named UDP mapping on every populated slice. The diagnostic still requires at least one ready relay.

Expose `registration_uid` and `route.state` for dynamic `GET /servers/{id}`. Recheck the live preflight and an unexpired ACK for every eligible relay on the same snapshot after the checker probe. Return `installed` with `route.revision`, `route.snapshot_id` and the full acknowledged `route.relay_pod_uids`. No eligible Pod, changed coverage, controller replacement or incomplete acknowledgement yields `pending`. Reject invalid mappings. A new controller starts with empty acknowledgements. The stable route revision is independent of a controller's snapshot IDs.

### Provisioned start

Enable `ROUTER_LIFECYCLE_ENABLED=true` alongside dynamic routes. The installer precreates one `astro-router-slot-state-{slot_id}` ConfigMap per approved slot in `astro-router` with `data["state.json"]` set to the string `{}`. Grant control named get and update. Bind the first versioned write to registration UID, server, revision and provisioning operation. Persist the first router operation across restarts, including after ordinary lifecycle replay expiry. A conflict or ambiguous write requires a fresh read. Never recycle this state automatically.

Require an authenticated API caller with delegated actor `astro-provisioner`, permission `operate`, target server and `Idempotency-Key: provision-start:<api-UUID>` matching the registration. Require exactly `{"route_revision":"<installed revision>"}` at `POST /servers/{id}/start` during `running/start_server`. Keep static requests empty. Add `registration_uid` and `route_revision` to initial operation submissions and lookups. Return 400 for an invalid body, 409 with `reason` of `resource_conflict` or `route_rejected` for invalid ownership or revision, and 503 for temporary unavailability. Use the existing 202/200 replay and polling contract.

Verify the registration, installed route, StatefulSet identity, retained `saved` template and any existing `saved-{id}-0` claim before scaling. The first scale may create the claim. Pin its UID once present. On restart revalidate before retrying, observing the original registration deadline. Require the bound claim mounted by the current game Pod, a matching fresh checker sample and continued installation. Add `pod_uid`, `game_started_at` and `pvc_uid` to ready server status so the API can confirm current readiness and installation together. Keep public Steam verification independent.

The API stores the first operation ID in `status.startupOperationId`. Compare the recorded ID to the slot state whenever present. Keep the first operation even after the normal 24-hour expiry. Permit subsequent empty-body start and stop submissions from ordinary delegated actors only after the registration and first start have both succeeded. Continue to use the slot's persisted lifecycle, claim UID, registered workload and the route gate for every subsequent scale-up.

## Source boundaries and verification

The `domain` handles state transitions, route validation and relay delivery. The `application` holds the start, stop and reconciliation use cases. The `adapters` implement the Kubernetes and checker clients, the control API, Compose and UDP forwarding. Verify the readiness check against matching, stale, incomplete, and replaced game instances. Test state transitions, idempotency, StatefulSet permissions, and port preservation on the UDP round trip. For dynamic routes, include concurrent registrations, stale relay acknowledgements, controller leader changes, and launcher UDP probes before checker readiness. Confirm that an invalid reservation or missing backend cannot send a datagram to another world.

## Image publication

Publish `ghcr.io/astroneer-cluster/astro-router` through GitHub Actions from this repository. Pull requests to main and pushes to main run Rust checks and native Linux amd64 and arm64 image builds without publishing. Run the container's `--help` entry point and check the service identity.

A version tag such as `v0.1.0` on reviewed main history publishes that tag after both smoke tests and Rust checks pass. A manual build on main may publish `sha-<full commit>` for an image-only request. Verify the index digest, both platforms and their source revisions. Preserve existing version tags on retry and fail on conflicts or indeterminate registry errors. Report anonymous pull access separately.

For a release, publish English GitHub Release notes after image verification. Include operator-facing changes, tagged and digest-pinned pulls, source and verification links, and remaining limitations. Resume partial releases without duplicating or overwriting published artifacts. Publication does not deploy workloads.
