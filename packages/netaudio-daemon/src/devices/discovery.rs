use crate::network::NetworkSnapshot;
use crate::relay::Advertisement;
use anyhow::{bail, Context, Result};
use futures_util::stream::{BoxStream, SelectAll};
use futures_util::{stream, StreamExt};
use mdns_sd::{DaemonEvent, DaemonStatus, IfKind, ResolvedService, ServiceDaemon, ServiceEvent};
use netaudio_core::protocol::{SERVICE_ARC, SERVICE_CHAN, SERVICE_CMC, SERVICE_DBC, SERVICE_VIDEO};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

const SERVICE_TYPES: [&str; 5] = [
    SERVICE_ARC,
    SERVICE_CHAN,
    SERVICE_CMC,
    SERVICE_DBC,
    SERVICE_VIDEO,
];
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(5);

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

    fn resolved(
        service_type: &str,
        service: &ResolvedService,
        networks: &[ipnet::IpNet],
    ) -> Result<Self> {
        let ipv4 = service
            .get_addresses_v4()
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
        let properties = service
            .get_properties()
            .iter()
            .map(|property| {
                let value = property
                    .val()
                    .map(|value| std::str::from_utf8(value).map(str::to_owned))
                    .transpose()
                    .with_context(|| format!("service property {} is not UTF-8", property.key()))?;
                Ok((property.key().to_owned(), value))
            })
            .collect::<Result<_>>()?;

        Ok(Self {
            ipv4,
            name: service.get_fullname().to_owned(),
            port: service.get_port(),
            properties,
            server_name: service.get_hostname().to_owned(),
            service_type: service_type.to_owned(),
        })
    }
}

#[derive(Debug)]
pub enum DiscoveryEvent {
    Resolved(DiscoveredService),
    Removed { service_type: String, name: String },
    NetworkChanged,
}

type Observation = (usize, &'static str, ServiceEvent);

struct Browser {
    daemons: Vec<ServiceDaemon>,
    monitors: SelectAll<BoxStream<'static, Result<DaemonEvent>>>,
    resolved: BTreeMap<(String, String), BTreeSet<usize>>,
    streams: SelectAll<BoxStream<'static, Result<Observation>>>,
}

impl Browser {
    fn start(network: &NetworkSnapshot, peers: bool) -> Result<Self> {
        let (shared, alone) = network.ipv4_query_addresses();

        if shared.is_empty() && alone.is_empty() {
            tracing::warn!("no running IPv4 network interface; device discovery is not listening");
        }

        let mut browser = Self {
            daemons: Vec::new(),
            monitors: SelectAll::new(),
            resolved: BTreeMap::new(),
            streams: SelectAll::new(),
        };

        for addresses in
            std::iter::once(shared).chain(alone.into_iter().map(|address| vec![address]))
        {
            browser.listen(&addresses, peers)?;
        }

        Ok(browser)
    }

    fn listen(&mut self, addresses: &[Ipv4Addr], peers: bool) -> Result<()> {
        let daemon = ServiceDaemon::new().context("start multicast discovery")?;
        let index = self.daemons.len();
        self.daemons.push(daemon);
        let daemon = &self.daemons[index];
        daemon.set_ip_check_interval(0)?;
        daemon.disable_interface(IfKind::All)?;

        for address in addresses {
            daemon.enable_interface(IfKind::Addr(IpAddr::V4(*address)))?;
        }

        for service_type in SERVICE_TYPES
            .into_iter()
            .chain(peers.then_some(crate::relay::SERVICE_TYPE))
        {
            let receiver = daemon.browse(service_type)?;
            let events = stream::unfold(receiver, move |receiver| async move {
                let event = receiver
                    .recv_async()
                    .await
                    .map(|event| (index, service_type, event))
                    .context("multicast discovery stream closed");
                Some((event, receiver))
            });
            self.streams.push(events.boxed());
        }

        let monitor = daemon.monitor()?;
        let events = stream::unfold(monitor, |monitor| async move {
            let event = monitor
                .recv_async()
                .await
                .context("multicast discovery monitor stopped");
            Some((event, monitor))
        });
        self.monitors.push(events.boxed());
        Ok(())
    }

    fn observed(&mut self, index: usize, service_type: &str, name: &str) {
        self.resolved
            .entry((service_type.to_owned(), name.to_owned()))
            .or_default()
            .insert(index);
    }

    fn lost(&mut self, index: usize, service_type: &str, name: &str) -> bool {
        let key = (service_type.to_owned(), name.to_owned());
        let Some(observers) = self.resolved.get_mut(&key) else {
            return false;
        };

        if !observers.remove(&index) || !observers.is_empty() {
            return false;
        }

        self.resolved.remove(&key);
        true
    }

    async fn stop(&mut self) -> Result<()> {
        for daemon in self.daemons.drain(..) {
            let stopped = daemon.shutdown()?;
            let status = tokio::time::timeout(SHUTDOWN_DEADLINE, stopped.recv_async())
                .await
                .context("multicast discovery shutdown timed out")??;

            if status != DaemonStatus::Shutdown {
                bail!("multicast discovery did not shut down");
            }
        }

        Ok(())
    }
}

impl Drop for Browser {
    fn drop(&mut self) {
        for daemon in &self.daemons {
            if let Err(error) = daemon.shutdown() {
                tracing::debug!(%error, "multicast discovery already stopped");
            }
        }
    }
}

pub async fn run(
    sender: mpsc::Sender<DiscoveryEvent>,
    cancellation: CancellationToken,
    mut network: watch::Receiver<NetworkSnapshot>,
    mut relay: Option<Advertisement>,
    peers: Option<Arc<crate::host_audio::peers::Peers>>,
) -> Result<()> {
    let mut networks = network.borrow_and_update().networks();
    let mut browser = Browser::start(&network.borrow(), peers.is_some())?;
    publish_relay(&browser, &mut relay, &network)?;
    let result = loop {
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => break Ok(()),
            changed = network.changed() => {
                changed.context("network monitor stopped")?;
                let updated = network.borrow_and_update().networks();

                if updated != networks {
                    networks = updated;
                    browser.stop().await?;
                    sender.send(DiscoveryEvent::NetworkChanged).await
                        .context("device registry stopped")?;
                    if let Some(peers) = &peers { peers.clear(); }
                    browser = Browser::start(&network.borrow(), peers.is_some())?;
                    publish_relay(&browser, &mut relay, &network)?;
                }
            }
            changed = relay_changed(&mut relay) => {
                changed?;
                publish_relay(&browser, &mut relay, &network)?;
            }
            event = browser.monitors.next() => {
                match event.context("multicast discovery monitors stopped")?? {
                    DaemonEvent::Error(error) => break Err(error.into()),
                    DaemonEvent::NameChange(change) => {
                        tracing::info!(
                            original = change.original,
                            observed = change.new_name,
                            interface = change.intf_name,
                            "DNS-SD name conflict resolved"
                        );
                    }
                    _ => {}
                }
            }
            event = browser.streams.next() => {
                let (index, service_type, event) = event.context("multicast browsers stopped")??;
                let event = match event {
                    ServiceEvent::ServiceResolved(service) => {
                        match DiscoveredService::resolved(service_type, &service, &networks) {
                            Ok(discovered) => {
                                browser.observed(index, service_type, service.get_fullname());

                                if service_type == crate::relay::SERVICE_TYPE {
                                    if let Some(peers) = &peers { peers.observe(discovered); }
                                    None
                                } else {
                                    Some(DiscoveryEvent::Resolved(discovered))
                                }
                            }
                            Err(error) if index == 0 => {
                                tracing::warn!(name = service.get_fullname(), %error, "invalid discovered service");
                                None
                            }
                            Err(error) => {
                                tracing::debug!(name = service.get_fullname(), %error, "invalid discovered service");
                                None
                            }
                        }
                    }
                    ServiceEvent::ServiceRemoved(service_type, name) => {
                        if !browser.lost(index, &service_type, &name) {
                            None
                        } else if service_type == crate::relay::SERVICE_TYPE {
                            if let Some(peers) = &peers { peers.remove(&name); }
                            None
                        } else {
                            Some(DiscoveryEvent::Removed { service_type, name })
                        }
                    }
                    ServiceEvent::SearchStopped(service_type) => {
                        break Err(anyhow::anyhow!("multicast browser stopped for {service_type}"));
                    }
                    _ => None,
                };

                if let Some(event) = event {
                    sender.send(event).await.context("device registry stopped")?;
                }
            }
        }
    };
    if let Some(peers) = &peers {
        peers.clear();
    }
    browser.stop().await?;
    result
}

fn publish_relay(
    browser: &Browser,
    advertisement: &mut Option<Advertisement>,
    network: &watch::Receiver<NetworkSnapshot>,
) -> Result<()> {
    if let (Some(advertisement), Some(daemon)) = (advertisement, browser.daemons.first()) {
        let (addresses, _) = network.borrow().ipv4_query_addresses();

        if let Some(service) = advertisement.service(&addresses)? {
            daemon.register(service)?;
        }
    }

    Ok(())
}

async fn relay_changed(advertisement: &mut Option<Advertisement>) -> Result<()> {
    match advertisement {
        Some(advertisement) => advertisement.changed().await,
        None => std::future::pending().await,
    }
}
