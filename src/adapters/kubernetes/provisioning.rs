use super::{
    API, Kubernetes, Unavailable, Workload, assess, lifecycle::scale_body, routes::View, set_url,
    token, version,
};
use crate::domain::{
    GameInstance,
    lifecycle::{Action, provisioning::Slot},
};
use serde_json::{Value, json};

const SERVERS: &str = "astro-servers";
const ROUTER: &str = "astro-router";

#[derive(Debug, PartialEq, Eq)]
pub enum StorageError {
    Conflict,
    Unavailable,
}

impl From<Unavailable> for StorageError {
    fn from(_: Unavailable) -> Self {
        Self::Unavailable
    }
}

pub struct Claim {
    pub uid: Option<String>,
    pub bound: bool,
}

fn owned(resource: &Value, id: &str, uid: &str) -> bool {
    let labels = &resource["metadata"]["labels"];
    labels["app.kubernetes.io/name"] == "astroneer-game"
        && labels["app.kubernetes.io/instance"] == id
        && labels["games.astroneer-cluster.github.io/registration-uid"] == uid
}

fn claim_identity(
    id: &str,
    uid: &str,
    set: &Value,
    pvc: Option<&Value>,
) -> Result<Claim, StorageError> {
    let conflict = StorageError::Conflict;
    let policy = &set["spec"]["persistentVolumeClaimRetentionPolicy"];
    let claims = &set["spec"]["volumeClaimTemplates"];
    let template = &claims[0];
    if !owned(set, id, uid)
        || !owned(template, id, uid)
        || policy["whenDeleted"] != "Retain"
        || policy["whenScaled"] != "Retain"
        || claims.as_array().is_none_or(|c| c.len() != 1)
        || template["metadata"]["name"] != "saved"
        || template["spec"]["storageClassName"] != "local-path"
        || template["spec"]["accessModes"] != json!(["ReadWriteOnce"])
    {
        return Err(conflict);
    }
    let Some(pvc) = pvc else {
        return Ok(Claim {
            uid: None,
            bound: false,
        });
    };
    if version(pvc, SERVERS, &format!("saved-{id}-0")).is_err()
        || pvc["kind"] != "PersistentVolumeClaim"
        || pvc["apiVersion"] != "v1"
        || !owned(pvc, id, uid)
        || pvc["status"]["phase"] == "Lost"
        || pvc["spec"]["storageClassName"] != template["spec"]["storageClassName"]
        || pvc["spec"]["accessModes"] != template["spec"]["accessModes"]
        || pvc["spec"]["resources"]["requests"]["storage"]
            != template["spec"]["resources"]["requests"]["storage"]
    {
        return Err(conflict);
    }
    let claim_uid = pvc["metadata"]["uid"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or(conflict)?;
    Ok(Claim {
        uid: Some(claim_uid.into()),
        bound: pvc["status"]["phase"] == "Bound"
            && pvc["spec"]["volumeName"]
                .as_str()
                .is_some_and(|s| !s.is_empty()),
    })
}

fn slot_url(slot: &str) -> String {
    format!("{API}/api/v1/namespaces/{ROUTER}/configmaps/astro-router-slot-state-{slot}")
}

impl Kubernetes {
    pub async fn load_slot(&self, view: &View) -> Result<(Option<Slot>, Value), StorageError> {
        let cm = self
            .get::<Value>(slot_url(&view.slot), &token().await?)
            .await?
            .ok_or(Unavailable)?;
        version(
            &cm,
            ROUTER,
            &format!("astro-router-slot-state-{}", view.slot),
        )?;
        let encoded = cm["data"]["state.json"].as_str().ok_or(Unavailable)?;
        let recorded = view.registration["status"]["startupOperationId"].as_str();
        let state = if encoded.trim() == "{}" {
            if recorded.is_some() {
                return Err(StorageError::Conflict);
            }
            None
        } else {
            let slot: Slot = serde_json::from_str(encoded).map_err(|_| Unavailable)?;
            if !slot.matches(&view.server.server_id, &view.binding, recorded) {
                return Err(StorageError::Conflict);
            }
            Some(slot)
        };
        Ok((state, cm))
    }

    pub async fn save_slot(
        &self,
        view: &View,
        state: &Slot,
        mut cm: Value,
    ) -> Result<(), Unavailable> {
        cm["data"]["state.json"] =
            Value::String(serde_json::to_string(state).map_err(|_| Unavailable)?);
        let token = token().await?;
        self.authorize_mutation(&view.server.server_id, &token, Some(&view.workload))
            .await?;
        self.put(slot_url(&view.slot), &cm, &token).await
    }

    pub async fn claim(&self, view: &View) -> Result<Claim, StorageError> {
        let id = &view.server.server_id;
        let url = format!("{API}/api/v1/namespaces/{SERVERS}/persistentvolumeclaims/saved-{id}-0");
        let pvc = self.get::<Value>(url, &token().await?).await?;
        claim_identity(
            id,
            &view.binding.registration_uid,
            &view.workload,
            pvc.as_ref(),
        )
    }

    pub async fn mounted(&self, view: &View, game: &GameInstance) -> Result<bool, Unavailable> {
        let id = &view.server.server_id;
        let url = format!("{API}/api/v1/namespaces/{SERVERS}/pods/{id}-0");
        let Some(pod) = self.get::<Value>(url, &token().await?).await? else {
            return Ok(false);
        };
        if !owns_mount(&pod, id, &view.binding.registration_uid) {
            return Ok(false);
        }
        let set = serde_json::from_value(view.workload.clone()).map_err(|_| Unavailable)?;
        let pod = serde_json::from_value(pod).map_err(|_| Unavailable)?;
        Ok(matches!(assess(id,set,Some(pod))?,Workload::Running(current) if current==*game))
    }

    // Use the verified StatefulSet resourceVersion itself as the write fence.
    pub async fn scale_slot(&self, view: &View, action: Action) -> Result<(), Unavailable> {
        let id = &view.server.server_id;
        if let Some(body) = scale_body(id, &view.workload, action)? {
            let token = token().await?;
            self.authorize_mutation(id, &token, Some(&view.workload))
                .await?;
            self.put(format!("{}/scale", set_url(id)), &body, &token)
                .await?;
        }
        Ok(())
    }
}

fn owns_mount(pod: &Value, id: &str, uid: &str) -> bool {
    let spec = &pod["spec"];
    owned(pod, id, uid)
        && spec["volumes"].as_array().is_some_and(|volumes| {
            volumes.iter().any(|volume| {
                volume["name"] == "saved"
                    && volume["persistentVolumeClaim"]["claimName"] == format!("saved-{id}-0")
            })
        })
        && spec["containers"].as_array().is_some_and(|containers| {
            containers.iter().any(|container| {
                container["name"] == "game"
                    && container["volumeMounts"].as_array().is_some_and(|mounts| {
                        mounts
                            .iter()
                            .any(|mount| mount["name"] == "saved" && mount["readOnly"] != true)
                    })
            })
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replicated_or_shared_storage_never_authorizes_dynamic_scale() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/route-preflight.json"))
                .unwrap();
        let uid = fixture["registration"]["metadata"]["uid"].as_str().unwrap();
        for (class, mode) in [
            ("replicated-csi", "ReadWriteOnce"),
            ("replicated-csi", "ReadWriteOncePod"),
            ("local-path", "ReadWriteMany"),
        ] {
            let mut set = fixture["workload"].clone();
            let spec = &mut set["spec"]["volumeClaimTemplates"][0]["spec"];
            spec["storageClassName"] = json!(class);
            spec["accessModes"] = json!([mode]);
            assert!(matches!(
                claim_identity("contract-test", uid, &set, None),
                Err(StorageError::Conflict)
            ));
        }
    }

    #[test]
    fn first_scale_allows_absent_claim_then_requires_current_retained_owned_claim_and_mount() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/route-preflight.json"))
                .unwrap();
        let set = &fixture["workload"];
        let uid = fixture["registration"]["metadata"]["uid"].as_str().unwrap();
        let id = "contract-test";
        assert!(claim_identity(id, uid, set, None).unwrap().uid.is_none());
        let mut pvc = set["spec"]["volumeClaimTemplates"][0].clone();
        pvc["kind"] = json!("PersistentVolumeClaim");
        pvc["apiVersion"] = json!("v1");
        pvc["metadata"]["namespace"] = json!(SERVERS);
        pvc["metadata"]["name"] = json!("saved-contract-test-0");
        pvc["metadata"]["uid"] = json!("claim-1");
        pvc["metadata"]["resourceVersion"] = json!("2");
        assert!(!claim_identity(id, uid, set, Some(&pvc)).unwrap().bound);
        pvc["status"] = json!({"phase":"Bound"});
        pvc["spec"]["volumeName"] = json!("test-volume");
        assert!(claim_identity(id, uid, set, Some(&pvc)).unwrap().bound);
        let mut pod = set["spec"]["template"].clone();
        pod["spec"]["volumes"] =
            json!([{"name":"saved","persistentVolumeClaim":{"claimName":"saved-contract-test-0"}}]);
        pod["spec"]["containers"][0]["volumeMounts"] = json!([{"name":"saved"}]);
        assert!(owns_mount(&pod, id, uid));
        pod["spec"]["volumes"][0]["persistentVolumeClaim"]["claimName"] = json!("different-world");
        assert!(!owns_mount(&pod, id, uid));
        pvc["metadata"]["labels"]["games.astroneer-cluster.github.io/registration-uid"] =
            json!("old");
        assert!(matches!(
            claim_identity(id, uid, set, Some(&pvc)),
            Err(StorageError::Conflict)
        ));
        let mut unsafe_set = set.clone();
        unsafe_set["spec"]["persistentVolumeClaimRetentionPolicy"]["whenScaled"] = json!("Delete");
        assert!(claim_identity(id, uid, &unsafe_set, None).is_err());
    }
}
