use super::{
    API, GameInstance, Kubernetes, RecoveryProfile, Server, Unavailable, Volume, Writer, set_url,
    version,
};
use serde_json::{Value, json};
use std::net::Ipv4Addr;

const NAMESPACE: &str = "astro-servers";

pub(in crate::adapters::kubernetes) struct World {
    pub volume: Volume,
    pub writer: Writer,
    pub game: Option<GameInstance>,
    pub ip: Option<Ipv4Addr>,
}

fn value(field: &Value) -> Result<&str, Unavailable> {
    field
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or(Unavailable)
}

fn name(field: &Value) -> Result<&str, Unavailable> {
    let name = value(field)?;
    if name.len() > 253
        || matches!(name, "." | "..")
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'.'))
    {
        return Err(Unavailable);
    }
    Ok(name)
}

fn uid(resource: &Value, kind: &str, name: &str) -> Result<String, Unavailable> {
    let meta = &resource["metadata"];
    let api = if kind == "StatefulSet" {
        "apps/v1"
    } else {
        "v1"
    };
    if resource["apiVersion"] != api
        || resource["kind"] != kind
        || meta["name"] != name
        || !meta["deletionTimestamp"].is_null()
    {
        return Err(Unavailable);
    }
    if matches!(kind, "PersistentVolume" | "Node") {
        value(&meta["resourceVersion"])?;
        if !meta["namespace"].is_null() {
            return Err(Unavailable);
        }
    } else {
        version(resource, NAMESPACE, name)?;
    }
    Ok(value(&meta["uid"])?.to_owned())
}

fn saved_volume(
    profile: RecoveryProfile,
    id: &str,
    set: &Value,
    claim: &Value,
    pv: &Value,
) -> Result<Volume, Unavailable> {
    let (class, driver) = match profile {
        RecoveryProfile::Lab => ("astro-worlds-lab", "lab.astro.invalid"),
        RecoveryProfile::LonghornQemu => ("astro-worlds", "driver.longhorn.io"),
    };
    let claim_name = format!("saved-{id}-0");
    let statefulset_uid = uid(set, "StatefulSet", id)?;
    let pvc_uid = uid(claim, "PersistentVolumeClaim", &claim_name)?;
    let pv_uid = uid(pv, "PersistentVolume", name(&claim["spec"]["volumeName"])?)?;
    let spec = &set["spec"];
    let retention = &spec["persistentVolumeClaimRetentionPolicy"];
    let templates = spec["volumeClaimTemplates"].as_array().ok_or(Unavailable)?;
    let reference = &pv["spec"]["claimRef"];
    let csi = &pv["spec"]["csi"];
    if spec["replicas"] != 1
        || templates.len() != 1
        || templates[0]["metadata"]["name"] != "saved"
        || templates[0]["spec"]["storageClassName"] != class
        || retention["whenDeleted"] != "Retain"
        || retention["whenScaled"] != "Retain"
        || [claim, pv].iter().any(|r| {
            r["status"]["phase"] != "Bound"
                || r["spec"]["storageClassName"] != class
                || r["spec"]["accessModes"] != json!(["ReadWriteOnce"])
        })
        || pv["spec"]["persistentVolumeReclaimPolicy"] != "Retain"
        || reference["uid"] != pvc_uid
        || reference["name"] != claim_name
        || reference["namespace"] != NAMESPACE
        || csi["driver"] != driver
        || csi["readOnly"] == true
    {
        return Err(Unavailable);
    }
    Ok(Volume {
        statefulset_uid,
        pvc_uid,
        pv_uid,
        driver: driver.into(),
        handle: value(&csi["volumeHandle"])?.into(),
    })
}

fn world(server: &Server, volume: Volume, pod: &Value, node: &Value) -> Result<World, Unavailable> {
    let id = &server.server_id;
    let pod_uid = uid(pod, "Pod", &format!("{id}-0"))?;
    let spec = &pod["spec"];
    let node_name = name(&spec["nodeName"])?;
    let node_uid = uid(node, "Node", node_name)?;
    let owner = pod["metadata"]["ownerReferences"]
        .as_array()
        .ok_or(Unavailable)?;
    let game = spec["containers"]
        .as_array()
        .and_then(|list| list.iter().find(|c| c["name"] == "game"))
        .ok_or(Unavailable)?;
    if spec["hostNetwork"] == true
        || !owner.iter().any(|o| {
            o["kind"] == "StatefulSet"
                && o["name"] == *id
                && o["controller"] == true
                && o["uid"] == volume.statefulset_uid
        })
        || !spec["volumes"].as_array().is_some_and(|v| {
            v.iter().any(|v| {
                v["name"] == "saved"
                    && v["persistentVolumeClaim"]["claimName"] == format!("saved-{id}-0")
                    && v["persistentVolumeClaim"]["readOnly"] != true
            })
        })
        || !game["volumeMounts"].as_array().is_some_and(|v| {
            v.iter()
                .any(|m| m["name"] == "saved" && m["readOnly"] != true)
        })
        || !game["ports"].as_array().is_some_and(|v| {
            v.iter().any(|p| {
                p["name"] == "game"
                    && p["protocol"] == "UDP"
                    && p["containerPort"] == server.game_service_port
            })
        })
    {
        return Err(Unavailable);
    }
    let status = &pod["status"];
    let game_status = status["containerStatuses"]
        .as_array()
        .and_then(|cs| cs.iter().find(|c| c["name"] == "game"));
    let (game, ip) = match status["phase"].as_str() {
        Some("Pending") if game_status.is_none_or(|g| g["state"]["running"].is_null()) => {
            (None, None)
        }
        Some("Running") => {
            let start = value(&game_status.ok_or(Unavailable)?["state"]["running"]["startedAt"])?;
            let game = GameInstance::new(id, &pod_uid, start).map_err(|_| Unavailable)?;
            let ip = value(&status["podIP"])?
                .parse::<Ipv4Addr>()
                .map_err(|_| Unavailable)?;
            if !ip.is_private() {
                return Err(Unavailable);
            }
            (Some(game), Some(ip))
        }
        _ => return Err(Unavailable),
    };
    let writer = Writer {
        node_name: node_name.into(),
        node_uid,
        pod_uid,
    };
    Ok(World {
        volume,
        writer,
        game,
        ip,
    })
}

impl Kubernetes {
    pub(super) async fn world(&self, server: &Server, token: &str) -> Result<World, Unavailable> {
        let id = &server.server_id;
        let ns = format!("{API}/api/v1/namespaces/{NAMESPACE}");
        let (set, claim, pod) = tokio::try_join!(
            self.get::<Value>(set_url(id), token),
            self.get::<Value>(format!("{ns}/persistentvolumeclaims/saved-{id}-0"), token),
            self.get::<Value>(format!("{ns}/pods/{id}-0"), token),
        )?;
        let claim = claim.ok_or(Unavailable)?;
        let pod = pod.ok_or(Unavailable)?;
        let pv = name(&claim["spec"]["volumeName"])?;
        let node = name(&pod["spec"]["nodeName"])?;
        let (pv, node) = tokio::try_join!(
            self.get::<Value>(format!("{API}/api/v1/persistentvolumes/{pv}"), token),
            self.get::<Value>(format!("{API}/api/v1/nodes/{node}"), token)
        )?;
        let volume = saved_volume(
            self.provider.as_ref().ok_or(Unavailable)?.profile,
            id,
            &set.ok_or(Unavailable)?,
            &claim,
            &pv.ok_or(Unavailable)?,
        )?;
        world(server, volume, &pod, &node.ok_or(Unavailable)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::registry::Registry;

    const CLASS: &str = "astro-worlds-lab";
    const DRIVER: &str = "lab.astro.invalid";

    fn objects() -> [Value; 5] {
        let set = json!({"apiVersion":"apps/v1","kind":"StatefulSet",
            "metadata":{"namespace":NAMESPACE,"name":"factory","uid":"set","resourceVersion":"2"},
            "spec":{"replicas":1,"persistentVolumeClaimRetentionPolicy":{"whenDeleted":"Retain","whenScaled":"Retain"},
               "volumeClaimTemplates":[{"metadata":{"name":"saved"},"spec":{"storageClassName":CLASS}}]}});
        let claim = json!({"apiVersion":"v1","kind":"PersistentVolumeClaim",
            "metadata":{"namespace":NAMESPACE,"name":"saved-factory-0","uid":"pvc","resourceVersion":"3"},
            "spec":{"volumeName":"disk","storageClassName":CLASS,"accessModes":["ReadWriteOnce"]},
            "status":{"phase":"Bound"}});
        let pv = json!({"apiVersion":"v1","kind":"PersistentVolume",
            "metadata":{"name":"disk","uid":"pv","resourceVersion":"4"},
            "spec":{"persistentVolumeReclaimPolicy":"Retain","storageClassName":CLASS,"accessModes":["ReadWriteOnce"],
                "claimRef":{"name":"saved-factory-0","namespace":NAMESPACE,"uid":"pvc"},
                "csi":{"driver":DRIVER,"volumeHandle":"volume"}},
            "status":{"phase":"Bound"}});
        let pod = json!({"apiVersion":"v1","kind":"Pod",
            "metadata":{"name":"factory-0","namespace":NAMESPACE,"uid":"pod","resourceVersion":"5",
                "ownerReferences":[{"name":"factory","controller":true,"uid":"set","kind":"StatefulSet"}]},
            "spec":{"nodeName":"node-1","volumes":[{"name":"saved","persistentVolumeClaim":{"claimName":"saved-factory-0"}}],
                "containers":[{"name":"game","volumeMounts":[{"name":"saved"}],
                    "ports":[{"name":"game","protocol":"UDP","containerPort":8777}]}]},
            "status":{"phase":"Running","podIP":"10.42.0.21","containerStatuses":[{"name":"game",
                "state":{"running":{"startedAt":"2026-12-19T00:00:00Z"}}}]}});
        let node = json!({"apiVersion":"v1","kind":"Node",
            "metadata":{"name":"node-1","uid":"node","resourceVersion":"6"}});
        [set, claim, pv, pod, node]
    }

    #[test]
    fn longhorn_requires_a_matching_class_on_every_resource_and_a_specific_driver() {
        let [mut set, mut claim, mut pv, _, _] = objects();
        set["spec"]["volumeClaimTemplates"][0]["spec"]["storageClassName"] = json!("astro-worlds");
        claim["spec"]["storageClassName"] = json!("astro-worlds");
        pv["spec"]["storageClassName"] = json!("astro-worlds");
        pv["spec"]["csi"]["driver"] = json!("driver.longhorn.io");
        let inspect = |set: &Value, claim: &Value, pv: &Value| {
            saved_volume(RecoveryProfile::LonghornQemu, "factory", set, claim, pv)
        };
        let volume = inspect(&set, &claim, &pv).unwrap();
        assert_eq!(volume.driver, "driver.longhorn.io");
        assert!(saved_volume(RecoveryProfile::Lab, "factory", &set, &claim, &pv).is_err());
        let [lab_set, lab_claim, lab_pv, _, _] = objects();
        assert!(inspect(&lab_set, &claim, &pv).is_err());
        assert!(inspect(&set, &lab_claim, &pv).is_err());
        assert!(inspect(&set, &claim, &lab_pv).is_err());
        for driver in [DRIVER, "other"] {
            pv["spec"]["csi"]["driver"] = json!(driver);
            assert!(inspect(&set, &claim, &pv).is_err());
        }
    }

    #[test]
    fn validates_the_registered_volume_and_scheduled_or_running_game() {
        let registry =
            Registry::parse(include_str!("../../../../tests/fixtures/registry.json")).unwrap();
        let server = registry.get("factory").unwrap();
        let inspect = |[set, claim, pv, pod, node]: [Value; 5]| {
            let volume = saved_volume(RecoveryProfile::Lab, "factory", &set, &claim, &pv)?;
            world(server, volume, &pod, &node)
        };
        let running = inspect(objects()).unwrap();
        assert_eq!(running.volume.handle, "volume");
        assert_eq!(running.writer.node_uid, "node");
        assert!(running.game.is_some());
        let mut pending = objects();
        pending[3]["status"] = json!({"phase":"Pending"});
        assert!(inspect(pending).unwrap().game.is_none());
        for (index, path, value) in [
            (0, "/spec/replicas", json!(0)),
            (
                0,
                "/spec/persistentVolumeClaimRetentionPolicy/whenDeleted",
                json!("Delete"),
            ),
            (1, "/spec/volumeName", json!("../another")),
            (1, "/status/phase", json!("Pending")),
            (2, "/spec/claimRef/uid", json!("other")),
            (2, "/spec/csi/driver", json!("other")),
            (3, "/metadata/ownerReferences/0/uid", json!("other")),
            (
                3,
                "/spec/volumes/0/persistentVolumeClaim/claimName",
                json!("other"),
            ),
            (3, "/spec/containers/0/ports/0/protocol", json!("TCP")),
            (3, "/status/podIP", json!("127.0.0.1")),
            (3, "/status/phase", json!("Pending")),
            (4, "/metadata/name", json!("other")),
        ] {
            let mut invalid = objects();
            *invalid[index].pointer_mut(path).unwrap() = value;
            assert!(inspect(invalid).is_err(), "{path}");
        }
    }
}
