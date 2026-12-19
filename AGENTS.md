# astro-router 개발 지침

Git 원격은 `git@github.com:astroneer-cluster/astro-router.git`입니다. 이 크레이트의 이슈, 커밋, 푸시는 이 레포에서 관리합니다.

서비스 요구사항은 `docs/PRD.md`, 계약은 `docs/SPEC.md`에 있습니다. 상위 워크스페이스가 있으면 상위 `AGENTS.md`와 `../astroneeer-cluster/docs/SPEC.md`도 참고합니다.

루트로부터 서버 수명주기 또는 UDP 라우팅 작업을 배정받으면 이 폴더의 소스, 테스트, 문서를 수정합니다. 체커 준비 판정, 관리 API, Kubernetes 포트나 RBAC 변경이 필요하면 루트에 전달합니다. 회신에는 변경 파일, 제어·UDP 동작, 검증한 장애 및 기동 시나리오를 포함합니다.

- TDD는 상태 전이, 중복 기동, 재시작 후 복구, UDP 대상과 응답 소켓 선택을 검증하는 테스트부터 시작합니다.
- Tidy First로 상태 관리와 네트워크 전달 경계의 정리를 동작 변경과 분리합니다.
- DDD에서는 서버 ID, 운영 의도, 기동 작업, 준비 상태, 등록된 UDP 경로를 구분합니다. Clean Architecture에서는 제어 규칙이 Kubernetes 클라이언트나 Tokio 소켓에 직접 의존하지 않게 합니다.
- 코드를 설계할 때 해결하려는 문제에 맞는 디자인 패턴을 활용합니다. 예를 들어 Kubernetes와 UDP 소켓을 외부 경계로 분리할 때 Adapter 패턴을 사용하고, 상태마다 허용되는 동작이 달라지면 State 패턴을 검토합니다. 변경이 필요한 지점에만 적용하고, 패턴이 지키는 동작을 테스트합니다.
- Clean Code를 적용해 실패 기한, 복구 한도와 멱등성 조건을 명시합니다. 제어와 릴레이를 독립 실행 경계로 유지하고 Kubernetes `scale` 권한은 제어 모드에만 줍니다.
- 등록된 서버만 기동합니다. 동일한 수신 IP와 UDP 포트의 중복 라우트를 거부하고, 오류 상태에서 다른 월드로 트래픽을 넘기지 않습니다.
- `cargo fmt --check`, `cargo test --locked`, `cargo clippy --all-targets --locked -- -D warnings`를 실행합니다.
