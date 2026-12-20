use std::{
    collections::HashSet,
    fmt,
    marker::PhantomData,
    net::{Ipv4Addr, SocketAddrV4},
};

use serde::{
    Deserialize, Deserializer, Serialize,
    de::{MapAccess, Visitor, value::MapAccessDeserializer},
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{registry::Registry, valid_server_id};

const INVALID: &str = "invalid reservation inventory";

#[cfg(test)]
mod tests;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inventory {
    version: u8,
    slots: Vec<Object<Slot>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Slot {
    id: String,
    ipv4: Ipv4Addr,
    port: u16,
    listener_port: u16,
    game_service_port: u16,
    advertised_ipv4: Ipv4Addr,
    #[serde(default, deserialize_with = "present")]
    owner: Option<Object<Owner>>,
    #[serde(default, deserialize_with = "present")]
    ingress: Option<String>,
    #[serde(default, deserialize_with = "present")]
    tunnel_id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    origin_service: Option<String>,
    #[serde(default, deserialize_with = "present")]
    origin_service_port: Option<u16>,
    #[serde(default, deserialize_with = "present")]
    game_pod_port: Option<u16>,
    #[serde(default, deserialize_with = "present")]
    advertised_port: Option<u16>,
}

#[derive(Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "lowercase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Owner {
    Legacy { server_id: String },
    Registration { server_id: String, uid: String },
}

// Optional fields may be omitted, but a present field must never be null.
fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

// Only accept objects, preserving Serde's duplicate-key checks on the wire.
struct Object<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Map<T>(PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for Map<T> {
            type Value = Object<T>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(Object)
            }
        }

        d.deserialize_map(Map(PhantomData))
    }
}

#[derive(Serialize)]
pub struct Candidate<'a> {
    slot_id: &'a str,
    pub(crate) endpoint: SocketAddrV4,
    pub(crate) listener_port: u16,
    game_service: String,
    pub(crate) game_service_port: u16,
    pub(crate) game_pod_port: u16,
    #[serde(skip)]
    pub(crate) origin: Option<(&'a str, u16)>,
}

impl Inventory {
    pub fn assignments(&self) -> impl Iterator<Item = (&str, &str)> {
        self.slots
            .iter()
            .filter_map(|Object(slot)| match &slot.owner {
                Some(Object(Owner::Registration { server_id, .. }))
                    if slot.ingress.as_deref() == Some("playit") =>
                {
                    Some((server_id.as_str(), slot.id.as_str()))
                }
                _ => None,
            })
    }

    pub fn parse(bytes: &[u8], registry: &Registry) -> Result<Self, &'static str> {
        let Object(inventory): Object<Self> = serde_json::from_slice(bytes).map_err(|_| INVALID)?;
        inventory.validate(registry)?;
        Ok(inventory)
    }

    fn validate(&self, registry: &Registry) -> Result<(), &'static str> {
        if !matches!(self.version, 1 | 2) {
            return Err(INVALID);
        }
        let mut ids = HashSet::new();
        let mut endpoints = HashSet::new();
        let mut listeners = HashSet::new();
        let mut origins = HashSet::new();
        let mut tunnels = HashSet::new();
        let mut servers = HashSet::new();
        let mut uids = HashSet::new();
        let mut legacy_count = 0;
        for Object(slot) in &self.slots {
            if !valid_server_id(&slot.id)
                || !ids.insert(&slot.id)
                || !endpoints.insert(slot.endpoint())
                || !listeners.insert(slot.listener_port)
                || slot.port == 0
                || slot.listener_port == 0
                || slot.game_service_port == 0
                || slot.ipv4 != slot.advertised_ipv4
                || !slot.valid_ingress(self.version)
            {
                return Err(INVALID);
            }
            if let Some(origin) = &slot.origin_service
                && !origins.insert((origin, slot.origin_service_port))
            {
                return Err(INVALID);
            }
            if let Some(tunnel) = &slot.tunnel_id
                && !tunnels.insert(tunnel)
            {
                return Err(INVALID);
            }
            let owner_id = match &slot.owner {
                Some(Object(Owner::Legacy { server_id })) => {
                    let server = registry.get(server_id).ok_or("unknown legacy server")?;
                    if slot.endpoint() != server.endpoint
                        || slot.listener_port != server.listener_port
                        || slot.game_service_port != server.game_service_port
                        || (slot.ingress.as_deref() != Some("playit")
                            && slot.game_service_port != 8777)
                    {
                        return Err("legacy route mismatch");
                    }
                    legacy_count += 1;
                    server_id
                }
                Some(Object(Owner::Registration { server_id, uid })) => {
                    if uid.is_empty() || uid.contains(['\r', '\n']) || !uids.insert(uid) {
                        return Err(INVALID);
                    }
                    server_id
                }
                None => continue,
            };
            if !valid_server_id(owner_id) || !servers.insert(owner_id) {
                return Err(INVALID);
            }
        }
        if legacy_count != registry.servers().len() {
            return Err("missing legacy reservation");
        }
        Ok(())
    }

    pub fn candidate(
        &self,
        server_id: &str,
        uid: &str,
        revision: &str,
    ) -> Result<Candidate<'_>, &'static str> {
        for Object(slot) in &self.slots {
            let Some(Object(Owner::Registration {
                server_id: owner,
                uid: owner_uid,
            })) = &slot.owner
            else {
                continue;
            };
            if owner != server_id || owner_uid != uid {
                continue;
            }
            if slot.revision(self.version, server_id, uid)? != revision {
                return Err("route revision mismatch");
            }
            return Ok(Candidate {
                slot_id: &slot.id,
                endpoint: slot.endpoint(),
                listener_port: slot.listener_port,
                game_service: format!("{server_id}-game.astro-servers.svc"),
                game_service_port: slot.game_service_port,
                game_pod_port: slot.game_pod_port.unwrap_or(8777),
                origin: slot.origin_service.as_deref().zip(slot.origin_service_port),
            });
        }
        Err("missing reservation owner")
    }
}

pub(crate) fn valid_origin_name(origin: &str) -> bool {
    origin.len() <= 63
        && origin.starts_with(|c: char| c.is_ascii_lowercase())
        && !origin.ends_with('-')
        && origin
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

impl Slot {
    fn valid_ingress(&self, version: u8) -> bool {
        if version == 1 {
            return self.port == 8777
                && self.ingress.is_none()
                && self.origin_service.is_none()
                && self.origin_service_port.is_none()
                && self.game_pod_port.is_none()
                && self.advertised_port.is_none()
                && self.tunnel_id.is_none();
        }
        let Some(origin) = &self.origin_service else {
            return false;
        };
        if self.ipv4.is_unspecified()
            || self.ipv4.is_multicast()
            || self.ipv4.is_broadcast()
            || self.advertised_port != Some(self.port)
            || self.game_pod_port != Some(self.port)
            || self.origin_service_port.is_none_or(|p| p == 0)
            || !valid_origin_name(origin)
        {
            return false;
        }
        match (self.ingress.as_deref(), self.tunnel_id.as_deref()) {
            (Some("direct"), None) => self.port == 8777,
            (Some("playit"), Some(id)) => {
                self.origin_service_port == Some(self.port)
                    && self.listener_port == self.port
                    && self.game_service_port == self.port
                    && Uuid::parse_str(id)
                        .is_ok_and(|uuid| !uuid.is_nil() && uuid.to_string() == id)
            }
            _ => false,
        }
    }

    fn endpoint(&self) -> SocketAddrV4 {
        SocketAddrV4::new(self.ipv4, self.port)
    }

    fn revision(&self, version: u8, server_id: &str, uid: &str) -> Result<String, &'static str> {
        let input = match version {
            1 => [
                "v1",
                uid,
                server_id,
                &self.id,
                &self.ipv4.to_string(),
                &self.port.to_string(),
                &self.listener_port.to_string(),
                &self.game_service_port.to_string(),
                &self.advertised_ipv4.to_string(),
            ]
            .join("\n"),
            2 => [
                "v2",
                uid,
                server_id,
                &self.id,
                self.ingress.as_deref().ok_or(INVALID)?,
                self.tunnel_id.as_deref().unwrap_or_default(),
                self.origin_service.as_deref().ok_or(INVALID)?,
                &self.origin_service_port.ok_or(INVALID)?.to_string(),
                &self.ipv4.to_string(),
                &self.port.to_string(),
                &self.listener_port.to_string(),
                &self.game_service_port.to_string(),
                &self.game_pod_port.ok_or(INVALID)?.to_string(),
                &self.advertised_ipv4.to_string(),
                &self.advertised_port.ok_or(INVALID)?.to_string(),
            ]
            .join("\n"),
            _ => return Err(INVALID),
        };
        let hex: String = Sha256::digest(input.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        Ok(format!("sha256:{hex}"))
    }
}
