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

Start with R-1 and R-2, then verify R-3 with simulated UDP traffic and an actual Steam connection. Enable on-connect startup and idle shutdown once each transition has been verified with the actual game.

R-5 follows route and lifecycle verification and uses the shared [dynamic server provisioning contract](../../astroneeer-cluster/docs/SPEC.md#dynamic-server-provisioning).
