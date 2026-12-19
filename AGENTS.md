# astro-router Development Guidelines

The Git remote is `git@github.com:astroneer-cluster/astro-router.git`. Manage issues, commits, and pushes for this crate in this repository.

## Trunk-Based Development

Trunk-Based Development is the default workflow for this repository.

- Use `main` as the trunk. Integrate small, independently verifiable changes frequently and aim to integrate at least daily during active work.
- Base each short-lived branch on the current `main` and target `main` in its pull request. Aim to merge within two days, including review, and retire the branch after integration.
- Run the applicable repository checks before integrating and follow the repository's branch protection and CI requirements.
- For cross-repository changes, coordinate the integration order with the orchestrator and keep each intermediate state compatible.

[Trunk-Based Development guide](https://trunkbaseddevelopment.com/)

## Delivery Workflow

Use these steps for every repository change.

1. **Brainstorm.** Agree on the goal, scope, approach, and acceptance criteria.
2. **Record the SPEC.** Document expected behavior, deliverables, acceptance criteria, and dependencies before implementation.
3. **Track the work in GitHub.** Open or update an issue in the owning repository. Link the SPEC and, when applicable, the parent orchestrator issue. Record the GitHub issue number before starting implementation.
4. **Implement and verify.** Work on a short-lived branch based on the current `main`. Follow the repository's TDD and Tidy First practices and run the applicable checks.
5. **Open a pull request.** Target `main`, link the tracking issue, and include verification steps and results.
6. **Obtain code review.** Have someone other than the author review the pull request. Address blocking findings and rerun the applicable checks.
7. **Merge.** Merge into `main` once the required review, CI checks, and branch protection conditions are satisfied.

## Repository Work and Verification

See `docs/PRD.md` for service requirements and `docs/SPEC.md` for contracts. When working in the parent workspace, also consult its `AGENTS.md` and `../astroneeer-cluster/docs/SPEC.md`.

For assignments from the orchestrator involving server lifecycle or UDP routing, update this directory's source, tests, and documentation. Tell the orchestrator about any changes needed to checker readiness, the management API, Kubernetes ports, or RBAC. Report changed files, control and UDP behavior, and the failure and startup scenarios you verified.

- Use TDD. Start with tests for state transitions, duplicate starts, recovery after restart, and UDP destination and response socket selection.
- Apply Tidy First to separate cleanup at the state management and network forwarding boundaries from behavior changes.
- In DDD, distinguish server ID, operator intent, startup operation, readiness, and registered UDP route. Follow Clean Architecture by keeping control rules independent of the Kubernetes client and Tokio sockets.
- Use design patterns suited to the problem. For example, use the Adapter pattern to isolate Kubernetes and UDP sockets, and consider the State pattern when the allowed operations depend on the current state. Apply a pattern where the design needs it and test the behavior it preserves.
- Apply Clean Code to make failure deadlines, recovery limits, and idempotency conditions explicit. Keep control and relay independently executable, and grant Kubernetes `scale` permission to control mode only.
- Start only registered servers. Reject duplicate routes with the same destination IP and UDP port, and prevent traffic from reaching another world in case of failure.
- Run `cargo fmt --check`, `cargo test --locked`, and `cargo clippy --all-targets --locked -- -D warnings`.
