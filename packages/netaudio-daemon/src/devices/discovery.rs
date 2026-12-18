#[cfg(target_os = "ios")]
mod bonjour;
#[cfg(not(target_os = "ios"))]
mod multicast;

#[cfg(target_os = "ios")]
pub use bonjour::run;
#[cfg(not(target_os = "ios"))]
pub use multicast::run;

use anyhow::{bail, Context, Result};
use netaudio_core::protocol::{SERVICE_ARC, SERVICE_CHAN, SERVICE_CMC, SERVICE_DBC, SERVICE_VIDEO};
use serde::Serialize;
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};

const SERVICE_TYPES: [&str; 5] = [
    SERVICE_ARC,
    SERVICE_CHAN,
    SERVICE_CMC,
    SERVICE_DBC,
    SERVICE_VIDEO,
];

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DiscoveredService {
    pub ipv4: Ipv4Addr,
    pub name: String,
    pub port: u16,
    pub properties: BTreeMap<String, Option<String>>,
    pub server_name: String,
    #[serde(rename = "type")]
    pub service_type: String,
}

struct Resolution<'a, Addresses> {
    service_type: &'a str,
    name: &'a str,
    port: u16,
    server_name: &'a str,
    addresses: Addresses,
    properties: BTreeMap<String, Option<String>>,
}

impl DiscoveredService {
    pub fn device_key(&self) -> Result<String> {
        let suffix = format!(".{}", self.service_type);

        if !self.name.to_lowercase().ends_with(&suffix.to_lowercase()) {
            bail!("service name does not end in its service type");
        }

        Ok(format!(
            "{}.local.",
            &self.name[..self.name.len() - suffix.len()]
        ))
    }

    pub fn property(&self, key: &str) -> Option<&str> {
        self.properties.get(key).and_then(Option::as_deref)
    }

    pub fn is_media(&self) -> bool {
        matches!(self.service_type.as_str(), SERVICE_CHAN | SERVICE_VIDEO)
    }

    fn from_resolution<Addresses>(
        resolution: Resolution<'_, Addresses>,
        networks: &[ipnet::IpNet],
    ) -> Result<Self>
    where
        Addresses: IntoIterator<Item = Ipv4Addr>,
    {
        let ipv4 = resolution
            .addresses
            .into_iter()
            .filter(|address| {
                !address.is_unspecified() && !address.is_multicast() && !address.is_broadcast()
            })
            .min_by_key(|address| {
                let prefix = networks
                    .iter()
                    .filter(|network| network.contains(&IpAddr::V4(*address)))
                    .map(ipnet::IpNet::prefix_len)
                    .max();
                let secondary = address.octets()[..2] == [172, 31];
                (
                    prefix.is_none(),
                    secondary,
                    std::cmp::Reverse(prefix),
                    address.is_link_local(),
                    *address,
                )
            })
            .context("resolved service has no usable IPv4 address")?;

        Ok(Self {
            ipv4,
            name: resolution.name.to_owned(),
            port: resolution.port,
            properties: resolution.properties,
            server_name: resolution.server_name.to_owned(),
            service_type: resolution.service_type.to_owned(),
        })
    }
}

#[derive(Debug)]
pub enum DiscoveryEvent {
    Resolved(DiscoveredService),
    Removed { service_type: String, name: String },
    NetworkChanged,
}
