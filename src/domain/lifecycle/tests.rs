use super::*;

fn state() -> State {
    serde_json::from_str(r#"{"server_id":"factory","intent":"automatic","operations":[]}"#).unwrap()
}

fn restart(state: &State) -> State {
    serde_json::from_slice(&serde_json::to_vec(state).unwrap()).unwrap()
}

#[test]
fn refuses_persisted_operations_that_conflict_with_intent_or_claim_invalid_identity() {
    let mut state = state();
    state.submit("operator", "key", Action::Stop, 10).unwrap();
    assert!(state.valid_for("factory"));
    state.intent = Intent::Automatic;
    assert!(!state.valid_for("factory"));
    state.intent = Intent::Maintenance;
    assert!(state.valid_for("factory"));
    state.interrupt(11);
    assert!(state.valid_for("factory"));
    state.operations[0].operation.operation_id = "router-123e4567e89b12d3a456426614174000".into();
    assert!(!state.valid_for("factory"));
}

#[test]
fn repeated_start_coalesces_and_opposite_transition_conflicts_even_after_restart() {
    let mut state = state();
    let first = state.submit("operator", "a", Action::Start, 10).unwrap();
    assert_eq!(first.state, Phase::Queued);
    let mut state = restart(&state);
    for (actor, key) in [("operator", "a"), ("operator", "b"), ("operator2", "a")] {
        let joined = state.submit(actor, key, Action::Start, 11).unwrap();
        assert_eq!(joined.operation_id, first.operation_id);
        assert!(state.lookup(actor, &joined.operation_id).is_some());
    }
    assert_eq!(state.operations.len(), 1);
    assert!(state.lookup("other", &first.operation_id).is_none());
    assert!(matches!(
        state.submit("operator", "c", Action::Stop, 12),
        Err(Reject::Conflict)
    ));
}

#[test]
fn replays_a_completed_start_without_undoing_subsequent_explicit_stop() {
    let mut state = state();
    let start = state.submit("operator", "a", Action::Start, 10).unwrap();
    state.complete(Phase::Succeeded, "ready", 11);
    state.submit("operator", "b", Action::Stop, 12).unwrap();
    state.complete(Phase::Succeeded, "stopped", 13);
    let mut state = restart(&state);
    let replay = state.submit("operator", "a", Action::Start, 14).unwrap();
    assert_eq!(replay.operation_id, start.operation_id);
    assert_eq!(replay.state, Phase::Succeeded);
    assert!(state.active().is_none());
    assert_eq!(state.intent, Intent::Stopped);
}

#[test]
fn maintenance_survives_restart_and_blocks_an_explicit_start() {
    let mut state = state();
    state.intent = Intent::Maintenance;
    let mut state = restart(&state);
    assert!(matches!(
        state.submit("operator", "a", Action::Start, 10),
        Err(Reject::Conflict)
    ));
    assert_eq!(state.intent, Intent::Maintenance);
    assert!(state.operations.is_empty());
}

#[test]
fn counts_joins_and_retains_replays_at_capacity() {
    let mut state = state();
    for i in 0..MAX_ASSOCIATIONS {
        state
            .submit("actor", &i.to_string(), Action::Start, 2)
            .unwrap();
    }
    assert!(matches!(
        state.submit("actor", "extra", Action::Start, 3),
        Err(Reject::Capacity)
    ));
    let replay = state.submit("actor", "0", Action::Start, 4).unwrap();
    assert_eq!(replay.state, Phase::Queued);
    state.complete(Phase::Succeeded, "ready", 5);
    state.expire(5 + RETENTION - 1);
    assert_eq!(state.operations.len(), 1);
    state.expire(5 + RETENTION);
    assert!(state.operations.is_empty());
}

#[test]
fn attempts_recovery_only_for_the_intended_policy_and_stops_after_retry_limit() {
    let mut state = state();
    assert_eq!(state.target(Policy::OnDemand), None);
    assert_eq!(state.target(Policy::AlwaysOn), Some(Action::Start));
    for attempt in 0..MAX_ATTEMPTS {
        let now = 60 * i64::from(attempt);
        assert_eq!(
            state.advance(Action::Start, Actual::Stopped, now),
            Some(Action::Start)
        );
        assert_eq!(state.advance(Action::Start, Actual::Stopped, now + 1), None);
    }
    assert_eq!(state.advance(Action::Start, Actual::Stopped, 3600), None);
    assert!(state.exhausted());
    let operation = state
        .submit("operator", "stop", Action::Stop, 4000)
        .unwrap();
    assert_eq!(state.advance(Action::Stop, Actual::Stopped, 4001), None);
    let state = restart(&state);
    assert_eq!(
        state
            .lookup("operator", &operation.operation_id)
            .unwrap()
            .state,
        Phase::Succeeded
    );
    assert_eq!(state.target(Policy::AlwaysOn), Some(Action::Stop));
}

#[test]
fn start_waits_for_platform_and_checker_without_rescaling_until_deadline() {
    let mut state = state();
    let op = state.submit("actor", "key", Action::Start, 10).unwrap();
    assert_eq!(
        state.advance(Action::Start, Actual::Stopped, 11),
        Some(Action::Start)
    );
    for observation in [Actual::Starting, Actual::Stopping, Actual::Unready] {
        assert_eq!(state.advance(Action::Start, observation, 20), None);
    }
    let mut state = restart(&state);
    assert_eq!(state.advance(Action::Start, Actual::Unready, 910), None);
    let failure = state.lookup("actor", &op.operation_id).unwrap();
    assert_eq!(failure.state, Phase::Failed);
    assert_eq!(failure.reason.as_deref(), Some("startup_timeout"));
}
