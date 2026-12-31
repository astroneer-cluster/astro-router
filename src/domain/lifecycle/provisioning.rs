use super::*;

pub const PROVISIONER: &str = "astro-provisioner";

#[derive(Deserialize, Serialize, Clone, PartialEq, Eq)]
pub struct Binding {
    pub registration_uid: String,
    pub route_revision: String,
    pub api_operation_id: String,
    pub statefulset_uid: String,
}

impl Binding {
    pub fn key(&self) -> String {
        format!("provision-start:{}", self.api_operation_id)
    }
}

#[derive(Deserialize, Serialize, Clone, PartialEq, Eq)]
pub struct Slot {
    pub binding: Binding,
    pub pvc_uid: Option<String>,
    pub lifecycle: State,
}

impl Slot {
    pub fn initial(
        id: &str,
        binding: Binding,
        pvc_uid: Option<String>,
        now: i64,
        deadline: i64,
    ) -> Result<Self, Reject> {
        if now >= deadline {
            return Err(Reject::Conflict);
        }
        let mut lifecycle = State {
            server_id: id.into(),
            intent: Intent::Automatic,
            operations: Vec::new(),
            attempts: 0,
            retry_at: 0,
            recovery: None,
        };
        lifecycle.submit(PROVISIONER, &binding.key(), Action::Start, now)?;
        let first = &mut lifecycle.operations[0];
        first.deadline = first.deadline.min(deadline);
        first.initial = true;
        Ok(Self {
            binding,
            pvc_uid,
            lifecycle,
        })
    }

    pub fn matches(&self, id: &str, binding: &Binding, recorded: Option<&str>) -> bool {
        self.lifecycle.valid_for(id)
            && self.lifecycle.recovery.is_none()
            && &self.binding == binding
            && self.lifecycle.operations.iter().skip(1).all(|r| !r.initial)
            && self
                .initial_operation()
                .is_some_and(|op| recorded.is_none_or(|saved| op.operation_id == saved))
    }

    pub fn initial_operation(&self) -> Option<&Operation> {
        let first = self.lifecycle.operations.first()?;
        let request = Request {
            actor: PROVISIONER.into(),
            key_digest: Sha256::digest(self.binding.key().as_bytes()).into(),
        };
        (first.initial && first.operation.action == Action::Start && first.requests == [request])
            .then_some(&first.operation)
    }

    pub fn pin_claim(&mut self, uid: Option<&str>) -> bool {
        if let Some(previous) = &self.pvc_uid {
            return Some(previous.as_str()) == uid;
        }
        self.pvc_uid = uid.map(str::to_owned);
        true
    }

    pub fn fail(&mut self, reason: &str, now: i64) {
        self.lifecycle.complete(Phase::Failed, reason, now);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binding() -> Binding {
        Binding {
            registration_uid: "uid".into(),
            route_revision: "rev".into(),
            api_operation_id: "api-1".into(),
            statefulset_uid: "set".into(),
        }
    }

    #[test]
    fn retry_after_restart_pins_first_operation_and_claim_across_ordinary_command_expiry() {
        let mut slot = Slot::initial("world", binding(), None, 10, 800).unwrap();
        let first = slot.initial_operation().unwrap().operation_id.clone();
        assert_eq!(
            slot.lifecycle.advance(Action::Start, Actual::Stopped, 11),
            Some(Action::Start)
        );
        let mut slot: Slot = serde_json::from_slice(&serde_json::to_vec(&slot).unwrap()).unwrap();
        assert!(slot.matches("world", &binding(), Some(&first)));
        assert!(!slot.matches("world", &binding(), Some("router-other")));
        let mut replacement = binding();
        replacement.registration_uid = "another".into();
        assert!(!slot.matches("world", &replacement, None));
        assert!(slot.pin_claim(Some("first")));
        assert!(!slot.pin_claim(Some("replacement")));
        assert!(!slot.pin_claim(None));
        assert_eq!(
            slot.lifecycle.advance(Action::Start, Actual::Ready, 12),
            None
        );
        slot.lifecycle
            .submit("operator", "stop", Action::Stop, 13)
            .unwrap();
        slot.lifecycle.advance(Action::Stop, Actual::Stopped, 14);
        slot.lifecycle.expire(14 + RETENTION);
        assert_eq!(slot.initial_operation().unwrap().operation_id, first);
        assert_eq!(slot.lifecycle.intent, Intent::Stopped);
        assert_eq!(slot.lifecycle.operations.len(), 1);
    }

    #[test]
    fn initial_start_respects_an_earlier_registration_deadline() {
        let mut slot = Slot::initial("world", binding(), None, 10, 12).unwrap();
        assert_eq!(
            slot.lifecycle.advance(Action::Start, Actual::Stopped, 12),
            None
        );
        assert_eq!(slot.initial_operation().unwrap().state, Phase::Failed);
        assert!(Slot::initial("world", binding(), None, 12, 12).is_err());
    }
}
