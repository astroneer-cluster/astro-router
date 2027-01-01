use std::{
    collections::{HashMap, HashSet},
    net::SocketAddrV4,
};

use serde::{Deserialize, Serialize};

use super::valid_server_id;

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RecoveryPolicy {
    pub authority: String,
    pub max_age_seconds: u32,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AclPath {
    Managed,
    Legacy,
    Upstream,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Policy {
    AlwaysOn,
    OnDemand,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Server {
    pub server_id: String,
    pub policy: Policy,
    pub(crate) endpoint: SocketAddrV4,
    pub(crate) listener_port: u16,
    #[serde(default = "default_game_service_port")]
    pub(crate) game_service_port: u16,
    #[serde(default, deserialize_with = "super::present")]
    pub(crate) ip_acl_path: Option<AclPath>,
    #[serde(default, deserialize_with = "super::present")]
    pub(crate) ip_acl_binding_id: Option<String>,
    #[serde(default, deserialize_with = "super::present")]
    pub(crate) recovery: Option<RecoveryPolicy>,
}

fn default_game_service_port() -> u16 {
    8777
}

#[derive(Clone)]
pub struct Registry(HashMap<String, Server>);

impl Registry {
    pub fn parse(json: &str) -> Result<Self, &'static str> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Config {
            servers: Vec<Server>,
        }

        let config: Config = serde_json::from_str(json).map_err(|_| "invalid server registry")?;
        let mut servers = HashMap::new();
        let mut endpoints = HashSet::new();
        let mut listeners = HashSet::new();
        let mut bindings = HashSet::new();
        let annotated = config
            .servers
            .iter()
            .any(|server| server.ip_acl_path.is_some());
        for server in config.servers {
            if server.recovery.as_ref().is_some_and(|policy| {
                !super::valid_key(&policy.authority) || policy.max_age_seconds == 0
            }) {
                return Err("invalid recovery policy");
            }
            if server.ip_acl_path.is_some() != annotated
                || (server.ip_acl_path == Some(AclPath::Managed))
                    != server.ip_acl_binding_id.is_some()
                || server
                    .ip_acl_binding_id
                    .as_ref()
                    .is_some_and(|id| !super::acl::valid_uuid(id) || !bindings.insert(id.clone()))
            {
                return Err("invalid static ACL binding");
            }
            if !valid_server_id(&server.server_id) {
                return Err("invalid registered server ID");
            }
            let ip = server.endpoint.ip();
            if ip.is_unspecified()
                || ip.is_multicast()
                || ip.is_broadcast()
                || server.endpoint.port() == 0
                || server.listener_port == 0
                || server.game_service_port == 0
            {
                return Err("invalid endpoint, listener or game Service port");
            }
            if !endpoints.insert(server.endpoint) || !listeners.insert(server.listener_port) {
                return Err("duplicate endpoint or listener port");
            }
            if servers.insert(server.server_id.clone(), server).is_some() {
                return Err("duplicate registered server ID");
            }
        }
        Ok(Self(servers))
    }

    pub fn get(&self, id: &str) -> Option<&Server> {
        self.0.get(id)
    }

    pub fn servers(&self) -> impl ExactSizeIterator<Item = &Server> {
        self.0.values()
    }

    pub fn check_acl(&self, enabled: bool) -> Result<(), &'static str> {
        if self.servers().any(|s| s.ip_acl_path.is_some()) != enabled {
            return Err("registry must match ROUTER_STATIC_IP_ACL_ENABLED");
        }
        Ok(())
    }

    pub fn check_recovery(&self, dynamic: bool) -> Result<(), &'static str> {
        if dynamic
            || self.0.is_empty()
            || self.0.len() > super::delivery::MAX_LISTENERS
            || self
                .servers()
                .any(|s| s.recovery.is_none() || s.ip_acl_path.is_some())
        {
            return Err("recovery requires an isolated registry of protected static servers");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn acl_bindings_must_be_explicit_unique_and_managed() {
        let raw = include_str!("../../tests/fixtures/static-acl-registry.json");
        assert!(Registry::parse(raw).is_ok());
        let mut config: serde_json::Value = serde_json::from_str(raw).unwrap();
        let mut bad = config.clone();
        bad["servers"][1]["ip_acl_binding_id"] = config["servers"][0]["ip_acl_binding_id"].clone();
        assert!(Registry::parse(&bad.to_string()).is_err());
        for invalid in [
            json!(null),
            json!(""),
            json!("foo"),
            json!("CAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA"),
        ] {
            bad["servers"][1]["ip_acl_binding_id"] = invalid;
            assert!(Registry::parse(&bad.to_string()).is_err());
        }
        config["servers"][1]["ip_acl_path"] = json!("upstream");
        assert!(Registry::parse(&config.to_string()).is_err());
        config["servers"][1]
            .as_object_mut()
            .unwrap()
            .remove("ip_acl_binding_id");
        assert!(Registry::parse(&config.to_string()).is_ok());
        config["servers"][1]
            .as_object_mut()
            .unwrap()
            .remove("ip_acl_path");
        assert!(Registry::parse(&config.to_string()).is_err());
    }

    #[test]
    fn only_accepts_explicit_nonzero_integer_game_service_ports() {
        let registry = |port| {
            json!({"servers":[{
                "server_id":"factory", "policy":"on_demand",
                "endpoint":"192.0.2.1:35769", "listener_port":35769,
                "game_service_port":port
            }]})
            .to_string()
        };
        for port in [1, 35769, 65535] {
            assert!(Registry::parse(&registry(json!(port))).is_ok());
        }
        for invalid in [
            json!(null),
            json!(0),
            json!(-1),
            json!(65536),
            json!("8777"),
            json!(1.5),
        ] {
            assert!(Registry::parse(&registry(invalid)).is_err());
        }
    }

    #[test]
    fn validates_registered_ids_endpoints_and_listener_assignments() {
        let first = json!({
            "server_id":"factory", "policy":"on_demand",
            "endpoint":"192.0.2.1:8777", "listener_port":18777
        });
        let second = json!({
            "server_id":"second", "policy":"always_on",
            "endpoint":"192.0.2.2:8777", "listener_port":18778
        });
        let config = |other| json!({"servers":[first, other]}).to_string();
        let registry = Registry::parse(&config(second.clone())).unwrap();
        assert_eq!(registry.get("factory").unwrap().policy, Policy::OnDemand);
        assert_eq!(registry.get("second").unwrap().policy, Policy::AlwaysOn);
        assert!(registry.get("unknown").is_none());
        for (field, value) in [
            ("server_id", json!("factory")),
            ("server_id", json!("servers")),
            ("server_id", json!("../another")),
            ("endpoint", json!("192.0.2.1:8777")),
            ("endpoint", json!("0.0.0.0:8777")),
            ("endpoint", json!("192.0.2.2:0")),
            ("listener_port", json!(18777)),
            ("listener_port", json!(0)),
            ("checker_url", json!("https://other")),
            ("policy", json!("invalid")),
        ] {
            let mut bad = second.clone();
            bad[field] = value;
            assert!(Registry::parse(&config(bad)).is_err(), "{field}");
        }
    }
}
