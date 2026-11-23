use std::collections::VecDeque;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use anyhow::{Context, Result, bail};
use netaudio_core::native_audio::clock::discipline::Snapshot;
use netaudio_core::native_audio::clock::version_one::{ETHERNET_TECHNOLOGY, PortIdentity};
use netaudio_core::native_audio::endpoint_control::Endpoint;
use netaudio_core::native_audio::endpoint_control::monitoring::{
    self, Interface, Manager, Statistics, StatusContext,
};
use netaudio_core::native_audio::endpoint_control::source::{self, Action};
use serde::Serialize;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};

pub use super::configuration::{AudioConfiguration, Configuration, StatusPublicationMode};
use super::deadline::Deadline;
use super::discovery::Publication;
use super::media::{self, Media};
use super::platform::{CounterProvider, InterfaceObserver};
use super::service::Service;
use super::sockets::{self, Channel, Datagram, Monotonic, reply};
use crate::advertisement::Advertisement;

const MEDIA_OFF_INCARNATION: u64 = 1;
const MEDIA_OFF_STATUS: &str = "Control service ready; media off";
const RECEIVE_QUEUE_DATAGRAMS: usize = 256;
const SOFTWARE_VERSION: u32 = 0x0001_0000;
const STATUS_QUEUE_REQUESTS: usize = 64;

#[derive(Default, Serialize)]
pub struct Summary {
    pub final_endpoint: Option<Endpoint>,
    pub initialization_canceled: bool,
    pub maximum_datagram_dispatch_delay_nanoseconds: u64,
    pub maximum_datagram_processing_nanoseconds: u64,
    pub maximum_observed_datagram_queue: usize,
    #[serde(flatten)]
    pub media: Option<media::Summary>,
    pub monitoring_replies: u64,
    pub multicast_status_sends: u64,
    pub rejected_datagrams: u64,
    pub routing_replies: u64,
    pub scheduling: super::scheduling::Measurements,
    pub scheduling_thread_observations: bool,
    pub source_replies: u64,
    pub status_send_failures: u64,
    pub unicast_status_sends: u64,
}

pub struct Description {
    pub hardware_address: [u8; 6],
    pub name: String,
    pub ports: [u16; 4],
}

struct PendingStatus {
    request: Vec<u8>,
    due: u64,
}

struct StatusObservation {
    request: Vec<u8>,
    provider: CounterProvider,
    statistics: Result<Option<Statistics>>,
}

struct ControlSockets {
    routing: Arc<UdpSocket>,
    monitoring: Arc<UdpSocket>,
    control: Arc<UdpSocket>,
    source: Arc<UdpSocket>,
}

impl ControlSockets {
    async fn bind(address: Ipv4Addr, mode: StatusPublicationMode) -> Result<Self> {
        let monitoring = sockets::bind(address).await?;

        if mode.multicast_destination().is_some() {
            sockets::enable_multicast_publication(&monitoring, address)?;
        }

        Ok(Self {
            routing: sockets::bind(address).await?,
            monitoring,
            control: sockets::bind(address).await?,
            source: sockets::bind(address).await?,
        })
    }
}

fn address(socket: &UdpSocket) -> Result<SocketAddrV4> {
    match socket.local_addr()? {
        std::net::SocketAddr::V4(address) => Ok(address),
        _ => bail!("endpoint control socket does not own an IPv4 address"),
    }
}

fn refuse(endpoint: &Endpoint, request: &[u8]) -> Result<Option<Vec<u8>>> {
    Ok(match source::admit(endpoint, request)? {
        Some(Action::Reply(bytes)) => Some(bytes),
        Some(
            Action::Allocate {
                header,
                ..
            }
            | Action::Remap {
                header,
                ..
            }
            | Action::Stop {
                header,
                ..
            },
        ) => Some(source::unavailable(header)?),
        None => None,
    })
}

fn unfollowed_clock() -> Snapshot {
    Snapshot {
        complete_observations: 0,
        estimated_error_nanoseconds: None,
        fitted_rate_parts_per_billion: None,
        generation: 0,
        last_dataset: None,
        last_fit_rejection: None,
        network_time: None,
        parent_identity: PortIdentity {
            communication_technology: ETHERNET_TECHNOLOGY,
            identifier: [0; 6],
            port: 0,
        },
        reason: "an endpoint without media follows no clock".to_owned(),
        usable: false,
    }
}

pub struct Server {
    clock_identity: PortIdentity,
    configuration: Configuration,
    counters: Option<CounterProvider>,
    datagrams: mpsc::Receiver<Datagram>,
    endpoint: Endpoint,
    interface: Interface,
    interface_observer: InterfaceObserver,
    media: Option<Media>,
    monitoring: Manager,
    pending_status: VecDeque<PendingStatus>,
    publication: Publication,
    readers: JoinSet<(Channel, Result<()>)>,
    service: Service,
    sockets: ControlSockets,
    status_job: Option<JoinHandle<Result<StatusObservation>>>,
    summary: Summary,
    time: Monotonic,
}

impl Server {
    pub async fn start(configuration: Configuration) -> Result<Self> {
        configuration.validate()?;
        let settings = configuration.media()?;
        let service = Service::open()?;
        let endpoint = Endpoint::with_profile(configuration.name.clone(), configuration.profile)?;
        let mut interface_observer = InterfaceObserver::start(
            configuration.interface.clone(),
            configuration.address,
            configuration.hardware_address,
        )
        .await?;
        let interface = interface_observer.initial.clone();

        if !interface.link_up {
            bail!("selected endpoint interface is down");
        }

        let (mut media, time) = match settings {
            Some(settings) => {
                let (media, time) = Media::open(settings, &configuration, interface.index).await?;
                (Some(media), time)
            }
            None => (None, Monotonic::new(MEDIA_OFF_INCARNATION)),
        };
        let sockets =
            ControlSockets::bind(configuration.address, configuration.status_publication).await?;
        let monitoring = Manager::new(
            configuration.identity,
            configuration.name.clone(),
            address(&sockets.control)?,
        )?;
        let (sender, datagrams) = mpsc::channel(RECEIVE_QUEUE_DATAGRAMS);
        let mut readers = JoinSet::new();

        for (channel, socket) in [
            (Channel::Routing, sockets.routing.clone()),
            (Channel::Monitoring, sockets.monitoring.clone()),
            (Channel::Control, sockets.control.clone()),
            (Channel::Source, sockets.source.clone()),
        ] {
            let owner = Arc::new(AtomicU64::new(time.incarnation()));
            let time = time.clone();
            let sender = sender.clone();
            readers.spawn(async move {
                (channel, sockets::receive(socket, channel, owner, time, sender).await)
            });
        }

        if let Some(media) = &media {
            media.spawn_readers(&mut readers, &time, &sender);
        }

        drop(sender);

        if let Some(media) = &mut media {
            media.settle(&service, &time, &mut interface_observer).await?;
        }

        let publication = Publication::start(Advertisement {
            address: configuration.address,
            endpoint: &endpoint,
            identity: configuration.identity,
            manufacturer: &configuration.manufacturer,
            model: &configuration.model,
            monitoring_port: address(&sockets.monitoring)?.port(),
            routing_port: address(&sockets.routing)?.port(),
            source_port: address(&sockets.source)?.port(),
        })
        .await?;
        let mut counters = CounterProvider::new(configuration.interface.clone());
        counters.measure(time.now())?;
        let summary = Summary {
            scheduling: super::scheduling::Measurements::new(
                configuration.scheduling_thread_observations,
            ),
            scheduling_thread_observations: configuration.scheduling_thread_observations,
            ..Summary::default()
        };

        Ok(Self {
            clock_identity: configuration.clock_identity(interface.hardware_address),
            configuration,
            counters: Some(counters),
            datagrams,
            endpoint,
            interface,
            interface_observer,
            media,
            monitoring,
            pending_status: VecDeque::new(),
            publication,
            readers,
            service,
            sockets,
            status_job: None,
            summary,
            time,
        })
    }

    pub fn canceled() -> Result<Summary> {
        Service::open()?.send(
            "STOPPING=1\nSTATUS=Endpoint initialization canceled before discovery publication",
        )?;
        Ok(Summary {
            initialization_canceled: true,
            ..Summary::default()
        })
    }

    pub fn description(&self) -> Result<Description> {
        Ok(Description {
            hardware_address: self.interface.hardware_address,
            name: self.endpoint.name.clone(),
            ports: [
                address(&self.sockets.routing)?.port(),
                address(&self.sockets.monitoring)?.port(),
                address(&self.sockets.control)?.port(),
                address(&self.sockets.source)?.port(),
            ],
        })
    }

    fn datagram(&mut self, datagram: Datagram) -> Result<()> {
        match datagram.channel {
            Channel::Routing => {
                if let Some(answer) = self.endpoint.answer(&datagram.bytes)? {
                    reply(&self.sockets.routing, datagram.peer, &answer.bytes)?;
                    self.summary.routing_replies += 1;

                    if answer.routes_changed
                        && let Some(media) = &mut self.media
                    {
                        media.routes_changed(&self.endpoint)?;
                    }
                }
            }
            Channel::Monitoring => {
                if let Some(bytes) = self.monitoring.answer(&datagram.bytes, self.time.now())? {
                    reply(&self.sockets.monitoring, datagram.peer, &bytes)?;
                    self.summary.monitoring_replies += 1;
                }
            }
            Channel::Control => {
                let Some(query) = monitoring::StatusQuery::decode(&datagram.bytes)? else {
                    return Ok(());
                };

                if self.pending_status.len() >= STATUS_QUEUE_REQUESTS {
                    bail!("monitoring publication request queue is full");
                }

                let pending = PendingStatus {
                    request: datagram.bytes,
                    due: self
                        .time
                        .now()
                        .checked_add(query.delay_nanoseconds())
                        .context("status deadline overflow")?,
                };
                let position =
                    self.pending_status.partition_point(|request| request.due <= pending.due);
                self.pending_status.insert(position, pending);
            }
            Channel::Source => {
                let response = match &mut self.media {
                    Some(media) => media.request(&mut self.endpoint, &datagram, self.time.now())?,
                    None => {
                        refuse(&self.endpoint, &datagram.bytes)?.map(|bytes| (datagram.peer, bytes))
                    }
                };

                if let Some((peer, bytes)) = response {
                    reply(&self.sockets.source, peer, &bytes)?;
                    self.summary.source_replies += 1;
                }
            }
            Channel::SourceMedia(_) | Channel::ReceiveMedia(_) => {
                if let Some(media) = &mut self.media {
                    media.packet(&mut self.endpoint, &datagram, self.time.now())?;
                }
            }
        }

        Ok(())
    }

    fn prepare_status(&mut self) -> Result<()> {
        let pending = self.pending_status.pop_front().context("status request has retired")?;
        let mut provider = self.counters.take().context("statistics provider is busy")?;
        let time = self.time.clone();
        self.status_job = Some(super::platform::spawn_background(move || {
            let statistics = provider.measure(time.now());
            Ok(StatusObservation {
                request: pending.request,
                provider,
                statistics,
            })
        }));
        Ok(())
    }

    fn status_ready(&mut self, observation: StatusObservation) -> Result<()> {
        self.status_job.take();
        self.counters = Some(observation.provider);
        let statistics = observation.statistics?;
        let snapshot = match &self.media {
            Some(media) => media.clock(self.time.now())?,
            None => unfollowed_clock(),
        };
        let context = StatusContext {
            interface: &self.interface,
            clock: &snapshot,
            local_clock_identity: self.clock_identity,
            manufacturer: &self.configuration.manufacturer,
            model: &self.configuration.model,
            statistics: statistics.as_ref(),
            software_version: SOFTWARE_VERSION,
        };

        if let Some(body) = monitoring::answer_status_query(&observation.request, &context)? {
            let packet = self.monitoring.publication(&body)?;
            let multicast = self.configuration.status_publication.multicast_destination();
            let subscriptions = self.monitoring.destinations(self.time.now());

            for destination in multicast.into_iter().chain(subscriptions) {
                match reply(&self.sockets.monitoring, destination, &packet) {
                    Ok(()) => {
                        if Some(destination) == multicast {
                            self.summary.multicast_status_sends += 1;
                        } else {
                            self.summary.unicast_status_sends += 1;
                        }
                    }
                    Err(error) => {
                        self.summary.status_send_failures += 1;
                        eprintln!("status publication to {destination} failed: {error:#}");
                    }
                }
            }
        }

        Ok(())
    }

    async fn serve(&mut self, stopped: impl std::future::Future<Output = ()>) -> Result<()> {
        let monitor = self.publication.daemon.monitor()?;
        let mut status_deadline = Deadline::new(self.time.clone())?;
        tokio::pin!(stopped);
        let status = match &self.media {
            Some(media) => media.status(self.time.now())?,
            None => MEDIA_OFF_STATUS.to_owned(),
        };
        self.service.ready(status)?;

        loop {
            if let Some(media) = &mut self.media
                && media.interrupted(&mut self.endpoint)?
            {
                continue;
            }

            let preparation_started = self.summary.scheduling.start(&self.time)?;
            let next_deadline = match &mut self.media {
                Some(media) => media.prepare(&mut self.endpoint, &self.time)?,
                None => None,
            };
            let status_due = self
                .pending_status
                .front()
                .filter(|_| self.status_job.is_none())
                .map(|pending| pending.due);
            status_deadline.arm(status_due)?;
            self.summary.scheduling.finish(
                "preparation",
                preparation_started,
                &self.time,
                next_deadline,
            )?;

            let observations = self.summary.scheduling.clone();
            let observation_time = self.time.clone();
            let continuing = observations.task("selection_poll", &observation_time, next_deadline, async {
            let operation;
            let handler_started;
            tokio::select! {
                biased;
                _ = &mut stopped => return Ok(false),
                turn = async {
                    match &mut self.media {
                        Some(media) => media.turn(
                            &mut self.endpoint,
                            &observation_time,
                            &observations,
                            next_deadline,
                            &mut self.service,
                            &self.sockets.source,
                            &mut self.summary.source_replies,
                        ).await,
                        None => std::future::pending().await,
                    }
                } => {
                    (operation, handler_started) = turn?;
                }
                datagram = observations.poll("datagram_poll", &observation_time, next_deadline, self.datagrams.recv()) => {
                    let datagram = datagram?;
                    handler_started = super::scheduling::Started::wall(&observation_time);
                    operation = "datagram_handler";
                    let datagram = datagram.context("endpoint receive provider stopped")?;
                    let started = self.time.now();
                    self.summary.maximum_observed_datagram_queue =
                        self.summary.maximum_observed_datagram_queue.max(self.datagrams.len() + 1);
                    self.summary.maximum_datagram_dispatch_delay_nanoseconds =
                        self.summary.maximum_datagram_dispatch_delay_nanoseconds.max(
                            started.saturating_sub(datagram.timestamp.nanoseconds)
                        );
                    let channel = datagram.channel;
                    let result = self.datagram(datagram);
                    self.summary.maximum_datagram_processing_nanoseconds =
                        self.summary.maximum_datagram_processing_nanoseconds.max(
                            self.time.now().saturating_sub(started)
                        );
                    if let Err(error) = result {
                        self.summary.rejected_datagrams += 1;
                        eprintln!("endpoint {channel:?} datagram rejected: {error:#}");
                    }
                }
                event = observations.poll("publication_poll", &observation_time, next_deadline, monitor.recv_async()) => {
                    let event = event?;
                    handler_started = super::scheduling::Started::wall(&observation_time);
                    operation = "publication_handler";
                    self.publication.check_event(event?)?;
                }
                result = observations.poll("status_deadline_poll", &observation_time, status_due, status_deadline.expired()), if status_due.is_some() => {
                    let result = result?;
                    handler_started = super::scheduling::Started::wall(&observation_time);
                    operation = "status_dispatch_handler";
                    result?;
                    self.prepare_status()?;
                }
                observation = observations.poll("status_observation_poll", &observation_time, next_deadline, async {
                    match &mut self.status_job {
                        Some(job) => job.await,
                        None => std::future::pending().await,
                    }
                }) => {
                    let observation = observation?;
                    handler_started = super::scheduling::Started::wall(&observation_time);
                    operation = "status_observation_handler";
                    let observation = observation??;

                    if let Err(error) = self.status_ready(observation) {
                        self.summary.rejected_datagrams += 1;
                        eprintln!("status preparation failed: {error:#}");
                    }
                }
                result = observations.poll("interface_poll", &observation_time, next_deadline, self.interface_observer.changed()) => {
                    let observed = result??;

                    if let Some(media) = &mut self.media {
                        media.suspend_source(&mut self.endpoint)?;
                    }

                    bail!("selected network interface changed from {:?} to {observed:?}; endpoint identity must be re-established", self.interface);
                }
                reader = observations.poll("reader_poll", &observation_time, next_deadline, self.readers.join_next()) => {
                    let reader = reader?;
                    handler_started = super::scheduling::Started::wall(&observation_time);
                    operation = "reader_completion_handler";
                    let (channel, result) = reader.context("endpoint socket readers stopped")??;
                    let reason = result.err().map_or_else(|| "reader stopped".to_owned(), |error| format!("{error:#}"));

                    match &mut self.media {
                        Some(media) => media.reader_failed(&mut self.endpoint, channel, &reason)?,
                        None => bail!("endpoint {channel:?} provider failed: {reason}"),
                    }
                }
            }
            self.summary.scheduling.finish(
                operation,
                handler_started,
                &self.time,
                next_deadline,
            )?;
            Ok::<_, anyhow::Error>(true)
            }).await??;
            if !continuing {
                return Ok(());
            }
        }
    }

    async fn close(mut self) -> Result<Summary> {
        self.readers.abort_all();

        while let Some(result) = self.readers.join_next().await {
            if let Err(error) = result
                && !error.is_cancelled()
            {
                eprintln!("socket reader failed during shutdown: {error}");
            }
        }

        if let Some(job) = self.status_job.take() {
            job.await??;
        }

        let media = match self.media.take() {
            Some(media) => Some(media.close(&mut self.endpoint, &self.time).await),
            None => None,
        };
        let publication = self.publication.stop().await;
        self.summary.final_endpoint = Some(self.endpoint);
        self.summary.media = media.transpose()?;
        publication?;
        Ok(self.summary)
    }

    pub async fn run(mut self, stopped: impl std::future::Future<Output = ()>) -> Result<Summary> {
        let result = self.serve(stopped).await;
        let notification = self.service.stopping(result.as_ref().err());
        let summary = self.close().await;
        result?;
        notification?;
        summary
    }
}
