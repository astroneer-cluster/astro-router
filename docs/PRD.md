# astro-router PRD

## Goal

Automate server startup, shutdown, and recovery, and connect game clients to the UDP endpoint for the intended world. Track the desired and actual states separately so a server stopped by an operator stays stopped.

| ID | Requirement | Acceptance criteria |
| --- | --- | --- |
| R-1 | Start or stop a registered server's StatefulSet. | Concurrent start requests share one operation, and each server has at most one game Pod. |
| R-2 | Determine readiness from each server's checker status. | Only a fresh check from the current Pod can complete startup. |
| R-3 | Route distinct destination IPs on the same public port to their assigned games. | Both addresses can use `8777/UDP` and receive a response from the correct upstream game Service, with the reply source address and port preserved. |
| R-4 | Recover across multiple nodes. | Control leadership changes preserve a single game instance. If the game node fails, restore the same world before resuming connections. |
| R-5 | Register a route for a server provisioned by `astro-api` and start its game after route installation. | A new registry entry with a matching endpoint reservation becomes routable without a relay restart. Conflicting entries are rejected. Repeated initial start requests share one lifecycle operation, and only a fresh checker result completes startup. |

R-1, R-2, R-3 and R-5 are implemented.

- Steam clients joined through the relay over Playit. Two public IPv4 addresses on `8777/UDP` remain to be verified in [cluster #5](https://github.com/astroneer-cluster/astroneeer-cluster/issues/5).
- R-4 covers controller handover on one node. Recovery on another node depends on [router #26](https://github.com/astroneer-cluster/astro-router/issues/26).
- R-5 uses the shared [dynamic server provisioning contract](https://github.com/astroneer-cluster/astroneeer-cluster/blob/main/docs/SPEC.md#dynamic-server-provisioning). It is optional and off in the shipped deployments.
- Starting on connect ([#10](https://github.com/astroneer-cluster/astro-router/issues/10)) and idle shutdown ([#11](https://github.com/astroneer-cluster/astro-router/issues/11)) are not implemented.
