# Contributing to astro-router

## Plan the change

Read the [requirements](docs/PRD.md) and [router contract](docs/SPEC.md). Agree on the scope and acceptance criteria, then open or update an [issue](https://github.com/astroneer-cluster/astro-router/issues) with a reproduction or example. For shared contract changes, link the parent orchestrator issue and update the relevant specifications first.

Create a short-lived branch from the latest `main`. Keep cleanup separate from behavior changes. Start with a failing test that demonstrates the expected behavior.

## Verify locally

Use mock services and loopback sockets. Keep cluster credentials, private keys and world saves out of commits, logs and issue reports.

- For lifecycle changes, test concurrent starts and recovery after a controller restart. Only `control` may scale StatefulSets.
- For readiness changes, test a fresh sample from the current Pod and reject stale samples and samples from a replaced Pod. See the [readiness tests](src/domain/mod.rs).
- For UDP changes, use two isolated backends. Check that replies use the receiving listener and that losing one backend never sends packets to the other world.

Run these checks from the repository root on Linux with the Rust version in the [Dockerfile](Dockerfile), rustfmt and Clippy installed.

```sh
cargo fmt --check
cargo test --locked
cargo clippy --all-targets --locked -- -D warnings
```

For documentation changes, verify links and examples against the contract.

## Submit a pull request

Target `main`, link the issue and specification and summarize the results. Distinguish local tests from cluster checks and live game connections. Request an independent review, address blocking feedback and rerun affected checks before merging. See the [delivery workflow](AGENTS.md#delivery-workflow).

Submit only work you can share under the [MIT license](LICENSE). Preserve third-party notices.
