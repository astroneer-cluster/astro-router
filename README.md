# astro-router

K3s와 Kubernetes에서 아스트로니어 서버의 기동과 복구를 제어하고 게임 UDP 트래픽을 전달하는 Rust 프로젝트입니다. 현재 빌드할 수 있는 CLI 초기 구조가 마련됐으며, [PRD](docs/PRD.md)와 [SPEC](docs/SPEC.md)에 두 실행 모드의 구현 계획을 정리했습니다.

## 계획된 실행 모드

| 모드 | 역할 |
| --- | --- |
| `control` | `astro-api`의 기동·정지 요청을 받아 등록된 서버의 StatefulSet을 `0 ↔ 1`로 조정합니다. `astro-checker`의 최신 검사로 준비 상태를 확인하고, 운영자의 정지 의도와 기존 월드의 PVC를 보존합니다. |
| `relay` | 등록된 수신 IP와 UDP 포트에 맞춰 데이터그램을 게임 Service로 전달합니다. 수신 IP가 서로 다르면 같은 공개 `8777/UDP` 포트를 사용할 수 있습니다. |

Kubernetes의 스케일 조정 권한은 `control`에 부여합니다. `relay`는 로드밸런서가 배정한 수신 포트와 클라이언트별 흐름을 관리하며 동일한 수신 엔드포인트의 중복 등록을 거부하도록 설계했습니다.

## 로컬 빌드 및 검증

`astro-router/`에서 현재 CLI를 빌드하고 도움말을 확인합니다.

```sh
cargo run --locked -- --help
cargo fmt --check
cargo test --locked
cargo clippy --all-targets --locked -- -D warnings
```

Docker 이미지에서도 동일한 도움말이 표시됩니다.

```sh
docker build -t astro-router:local .
docker run --rm astro-router:local --help
```

개발할 때는 [AGENTS.md](AGENTS.md)의 테스트와 설계 지침을 따릅니다. 여러 서비스가 공유하는 계약과 K3s 배포 구성은 `astroneeer-cluster` 레포에서 관리합니다.
