use std::net::{IpAddr, Ipv4Addr};

use anyhow::{Context, Result, bail};
use if_addrs::IfAddr;
use netaudio_core::native_audio::endpoint_control::monitoring::{Interface, Statistics};
use tokio::task::JoinHandle;

pub fn spawn_background<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> JoinHandle<Result<T>> {
    tokio::task::spawn_blocking(work)
}

pub fn interface(
    name: &str,
    address: Ipv4Addr,
    hardware_address: Option<[u8; 6]>,
) -> Result<Interface> {
    let interfaces = if_addrs::get_if_addrs()?;
    let selected = interfaces
        .iter()
        .find(|interface| interface.name == name && interface.ip() == IpAddr::V4(address))
        .context("selected IPv4 address is not assigned to the selected interface")?;
    let IfAddr::V4(ipv4) = &selected.addr else {
        bail!("selected interface is not IPv4");
    };
    let hardware_address = match hardware_address {
        Some(hardware_address) => hardware_address,
        None => netaudio_core::netif::host_mac_for_ipv4(address)
            .context("selected interface hardware address is unavailable")?,
    };

    Ok(Interface {
        index: selected.index.unwrap_or(0),
        hardware_address,
        address,
        netmask: ipv4.netmask,
        gateway: Ipv4Addr::UNSPECIFIED,
        name_server: Ipv4Addr::UNSPECIFIED,
        link_up: true,
        speed_megabits_per_second: None,
    })
}

pub struct CounterProvider;

impl CounterProvider {
    pub fn new(_name: String) -> Self {
        Self
    }

    pub fn measure(&mut self, _now: u64) -> Result<Option<Statistics>> {
        Ok(None)
    }
}

pub struct InterfaceObserver {
    pub initial: Interface,
}

impl InterfaceObserver {
    pub async fn start(
        name: String,
        address: Ipv4Addr,
        hardware_address: Option<[u8; 6]>,
    ) -> Result<Self> {
        Ok(Self {
            initial: interface(&name, address, hardware_address)?,
        })
    }

    pub async fn changed(&mut self) -> Result<Interface> {
        std::future::pending().await
    }
}
