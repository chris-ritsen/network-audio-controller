use std::net::SocketAddrV4;

use anyhow::{Context, Result, bail};
use netaudio_core::native_audio::clock::discipline::{
    Configuration as ClockConfiguration, Snapshot,
};
use netaudio_core::native_audio::clock::version_one::DEFAULT_DOMAIN;
use netaudio_core::native_audio::endpoint_control::Endpoint;
use serde::Serialize;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use super::clock_driver::Worker;
use super::configuration::{self, AudioConfiguration, Configuration};
use super::deadline::Deadline;
use super::platform::{GenerationIssuer, Generations, InterfaceObserver};
use super::receive_runtime;
use super::receiver;
use super::scheduling::{Measurements, Started};
use super::selection::Candidate;
use super::service::Service;
use super::sockets::{self, Channel, Datagram, MediaPool, Monotonic};
use super::source;

#[derive(Serialize)]
pub struct Summary {
    pub audio: Option<crate::audio::Statistics>,
    pub clock_mapping: super::clock_socket::MappingSummary,
    pub final_clock: Option<Snapshot>,
    pub maximum_clock_observation_nanoseconds: u64,
    pub maximum_receive_deadline_lateness_nanoseconds: u64,
    pub maximum_submission_lateness_nanoseconds: u64,
    pub media_failures: u64,
    pub receive: receive_runtime::Summary,
    pub receiver_candidates: Vec<Candidate>,
    pub receiver_unavailable: Vec<String>,
    pub source: source::Summary,
    pub submitted_packets: u64,
}

pub struct Media {
    audio: Option<crate::audio::Engine>,
    clock: Worker,
    failures: u64,
    maximum_receive_deadline_lateness_nanoseconds: u64,
    receive: receive_runtime::Runtime,
    receive_deadline: Deadline,
    receive_due: Option<u64>,
    receiver_discovery: receiver::Discovery,
    source: source::Runtime,
    source_deadline: Deadline,
    source_due: Option<u64>,
}

impl Media {
    pub async fn open(
        settings: configuration::Media<'_>,
        configuration: &Configuration,
        interface_index: u32,
    ) -> Result<(Self, Monotonic)> {
        let profile = configuration.profile;
        let (audio, capture, playback) = match settings.audio {
            AudioConfiguration::Wave {
                input,
                output,
            } => (
                None,
                super::pcm::CaptureFactory::Wave {
                    path: input.clone(),
                    format: profile.format(profile.transmit_channels)?,
                },
                output
                    .as_deref()
                    .map(|path| {
                        super::playback::Playback::open(
                            path,
                            profile.format(profile.receive_channels)?,
                        )
                    })
                    .transpose()?,
            ),
            AudioConfiguration::Native(native) => {
                let (engine, capture, playback) = crate::audio::Engine::open(
                    native,
                    profile.format(profile.transmit_channels)?.samples(),
                )?;
                (
                    Some(engine),
                    super::pcm::CaptureFactory::Native(capture),
                    Some(super::playback::Playback::Native(Box::new(playback))),
                )
            }
        };
        let mut issuer = GenerationIssuer::open(
            settings.state_directory,
            &configuration.name,
            configuration.identity,
        )?;
        let incarnation = u64::from(issuer.reserve()?);
        let time = Monotonic::new(incarnation);
        let clock = Worker::start(
            configuration.address,
            ClockConfiguration {
                domain: DEFAULT_DOMAIN,
                local_identity: settings.local_clock_identity,
                parent_identity: settings.parent_clock_identity,
                interface_index,
                provider_incarnation: incarnation,
                receive_calibration_nanoseconds: 0,
                transmit_calibration_nanoseconds: 0,
            },
            time.clone(),
            settings.clock_transport.clone(),
        )
        .await?;
        let pool =
            MediaPool::reserve(configuration.address, time.now(), profile.transmit_flows * 2)
                .await?;
        let generations = Generations::start(issuer);
        let source =
            source::Runtime::new(pool, generations, capture, profile.transmit_flows).await?;
        let receiver_discovery =
            receiver::Discovery::new(configuration.address, interface_index, time.clone());
        let receive = receive_runtime::Runtime::new(
            configuration.address,
            playback,
            time.clone(),
            incarnation,
            profile,
        )
        .await?;

        Ok((
            Self {
                audio,
                clock,
                failures: 0,
                maximum_receive_deadline_lateness_nanoseconds: 0,
                receive,
                receive_deadline: Deadline::new(time.clone())?,
                receive_due: None,
                receiver_discovery,
                source,
                source_deadline: Deadline::new(time.clone())?,
                source_due: None,
            },
            time,
        ))
    }

    pub fn spawn_readers(
        &self,
        readers: &mut JoinSet<(Channel, Result<()>)>,
        time: &Monotonic,
        sender: &mpsc::Sender<Datagram>,
    ) {
        let source = self
            .source
            .pool
            .slots
            .iter()
            .enumerate()
            .map(|(index, slot)| (Channel::SourceMedia(index), slot));
        let receive = self
            .receive
            .media_slots()
            .enumerate()
            .map(|(index, slot)| (Channel::ReceiveMedia(index), slot));

        for (channel, slot) in source.chain(receive) {
            let socket = slot.socket.clone();
            let owner = slot.owner.clone();
            let time = time.clone();
            let sender = sender.clone();
            readers.spawn(async move {
                (channel, sockets::receive(socket, channel, owner, time, sender).await)
            });
        }
    }

    pub async fn settle(
        &mut self,
        service: &Service,
        time: &Monotonic,
        interface: &mut InterfaceObserver,
    ) -> Result<()> {
        let eligible_at = self
            .source
            .pool
            .next_available()
            .into_iter()
            .chain(self.receive.next_available_port())
            .max()
            .context("endpoint media port pools have no initial availability")?;
        let startup_timeout_microseconds =
            eligible_at.saturating_sub(time.now()).div_ceil(1_000) + 5_000_000;
        service.send(&format!(
            "STATUS=Waiting for initial media port reuse quarantine before publishing the endpoint\nEXTEND_TIMEOUT_USEC={startup_timeout_microseconds}"
        ))?;
        let eligibility_deadline = time.instant(eligible_at)?;

        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(eligibility_deadline) => return Ok(()),
                result = self.clock.changed() => result?,
                result = interface.changed() => {
                    result?;
                    bail!("endpoint interface changed during initial media port quarantine");
                }
            }
        }
    }

    pub fn clock(&self, now: u64) -> Result<Snapshot> {
        Ok(self.clock.current().snapshot(now)?)
    }

    pub fn status(&self, now: u64) -> Result<String> {
        let clock = self.clock(now)?;

        Ok(if clock.usable {
            "Control service ready; audio adapter open; network clock usable".into()
        } else {
            format!(
                "Control service ready; audio adapter open; media waiting for network clock: {}",
                clock.reason
            )
        })
    }

    fn audio_event(&mut self, endpoint: &mut Endpoint, event: crate::audio::Event) -> Result<()> {
        eprintln!("native audio interrupted: {}", serde_json::to_string(&event)?);
        self.source.suspend(endpoint)?;
        self.receive.suspend_output(endpoint, &event.fault.to_string())?;
        self.failures += 1;
        self.audio.as_mut().context("native audio provider disappeared")?.recover(event)?;
        eprintln!(
            "native audio recovery armed; media requires fresh capture and output consumption"
        );
        Ok(())
    }

    pub fn interrupted(&mut self, endpoint: &mut Endpoint) -> Result<bool> {
        let Some(event) = self.audio.as_ref().and_then(crate::audio::Engine::pending_event) else {
            return Ok(false);
        };

        self.audio_event(endpoint, event)?;
        Ok(true)
    }

    pub fn prepare(&mut self, endpoint: &mut Endpoint, time: &Monotonic) -> Result<Option<u64>> {
        if let Err(error) = self.receive.synchronize(
            endpoint,
            &self.receiver_discovery.candidates(),
            self.clock.current().as_ref(),
        ) {
            self.receive.summary.unavailable.push(format!("{error:#}"));
            eprintln!("receiver reconciliation failed: {error:#}");
        }

        self.receive_due = match self.receive.deadline(self.clock.current().as_ref()) {
            Ok(due) => due,
            Err(error) => {
                self.receive.retire(endpoint, &format!("{error:#}"))?;
                None
            }
        };
        self.receive_deadline.arm(self.receive_due)?;
        self.source_due =
            match self.source.deadline(endpoint, self.clock.current().as_ref(), time.now()) {
                Ok(due) => due,
                Err(error) => {
                    eprintln!("source output suspended: {error:#}");
                    self.failures += 1;
                    self.source.suspend(endpoint)?;
                    None
                }
            };
        self.source_deadline.arm(self.source_due)?;

        Ok(self.receive_due.into_iter().chain(self.source_due).min())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn turn(
        &mut self,
        endpoint: &mut Endpoint,
        time: &Monotonic,
        observations: &Measurements,
        next_deadline: Option<u64>,
        service: &mut Service,
        source_socket: &UdpSocket,
        source_replies: &mut u64,
    ) -> Result<(&'static str, Started)> {
        let selected_clock = self.clock.current();
        let receive_due = self.receive_due;
        let source_due = self.source_due;
        let operation;
        let handler_started;

        tokio::select! {
            biased;
            event = observations.poll("audio_event_poll", time, next_deadline, async {
                match &self.audio {
                    Some(audio) => audio.next_event().await,
                    None => std::future::pending().await,
                }
            }) => {
                let event = event?;
                handler_started = Started::wall(time);
                operation = "audio_event_handler";
                self.audio_event(endpoint, event)?;
            }
            result = observations.poll("receive_deadline_poll", time, receive_due, self.receive_deadline.expired()), if receive_due.is_some() => {
                let result = result?;
                handler_started = Started::wall(time);
                operation = "receive_dispatch_handler";
                result?;
                let lateness = time.now().saturating_sub(receive_due.unwrap());
                self.maximum_receive_deadline_lateness_nanoseconds =
                    self.maximum_receive_deadline_lateness_nanoseconds.max(lateness);

                if let Err(error) = self.receive.dispatch(endpoint, self.clock.current().as_ref()) {
                    eprintln!("receive output suspended: {error:#}");

                    if !self.interrupted(endpoint)? {
                        self.receive.retire(endpoint, &format!("{error:#}"))?;
                    }
                }
            }
            result = observations.poll("source_deadline_poll", time, source_due, self.source_deadline.expired()), if source_due.is_some() => {
                let result = result?;
                handler_started = Started::wall(time);
                operation = "source_dispatch_handler";
                result?;

                if let Err(error) = self.source.send(endpoint, self.clock.current().as_ref(), time) {
                    eprintln!("source output suspended: {error:#}");
                    self.failures += 1;
                    self.source.suspend(endpoint)?;
                }
            }
            result = observations.poll("clock_observation_poll", time, next_deadline, self.clock.changed()) => {
                let result = result?;
                handler_started = Started::wall(time);
                operation = "clock_observation_handler";
                result?;
                service.status(self.status(time.now())?)?;
            }
            result = observations.poll("discovery_poll", time, next_deadline, self.receiver_discovery.changed()) => {
                let result = result?;
                handler_started = Started::wall(time);
                operation = "discovery_handler";
                result?;
            }
            event = observations.poll("receive_event_poll", time, next_deadline, self.receive.next_event()) => {
                let event = event?;
                handler_started = Started::wall(time);
                operation = "receive_event_handler";

                match event {
                    Ok(event) => {
                        if let Err(error) = self.receive.event(event, endpoint) {
                            self.receive.summary.unavailable.push(format!("{error:#}"));
                            eprintln!("receive control event failed: {error:#}");
                        }
                    }
                    Err(error) => {
                        if !self.interrupted(endpoint)? {
                            self.receive.retire(endpoint, &format!("receive provider failed: {error:#}"))?;
                            return Err(error);
                        }
                    }
                }
            }
            result = observations.poll("source_event_poll", time, next_deadline, self.source.next_event(endpoint, time, selected_clock.as_ref())) => {
                let result = result?;
                handler_started = Started::wall(time);
                operation = "source_event_handler";

                match result {
                    Ok(Some(response)) => {
                        sockets::reply(source_socket, response.peer, &response.bytes)?;
                        *source_replies += 1;
                    }
                    Ok(None) => {}
                    Err(error) => eprintln!("source worker failed: {error:#}"),
                }
            }
        }

        Ok((operation, handler_started))
    }

    pub fn routes_changed(&mut self, endpoint: &Endpoint) -> Result<()> {
        self.receiver_discovery.select(endpoint)
    }

    pub fn request(
        &mut self,
        endpoint: &mut Endpoint,
        datagram: &Datagram,
        now: u64,
    ) -> Result<Option<(SocketAddrV4, Vec<u8>)>> {
        Ok(self.source.request(endpoint, datagram, now)?.map(|reply| (reply.peer, reply.bytes)))
    }

    pub fn packet(&mut self, endpoint: &mut Endpoint, datagram: &Datagram, now: u64) -> Result<()> {
        match datagram.channel {
            Channel::SourceMedia(index) => {
                self.source.keepalive(endpoint, index, datagram, self.clock.current().as_ref(), now)
            }
            Channel::ReceiveMedia(index) => {
                self.receive.media(index, datagram, self.clock.current().as_ref(), endpoint)
            }
            channel => bail!("{channel:?} datagram does not carry media"),
        }
    }

    pub fn reader_failed(
        &mut self,
        endpoint: &mut Endpoint,
        channel: Channel,
        reason: &str,
    ) -> Result<()> {
        match channel {
            Channel::SourceMedia(index) => {
                self.source.failed_port(endpoint, index, reason)?;
                eprintln!("source media port retired: {reason}");
            }
            Channel::ReceiveMedia(index) => {
                self.receive.failed_port(
                    endpoint,
                    index,
                    &format!("receive media port failed: {reason}"),
                )?;
            }
            channel => bail!("endpoint {channel:?} provider failed: {reason}"),
        }

        self.failures += 1;
        Ok(())
    }

    pub fn suspend_source(&mut self, endpoint: &mut Endpoint) -> Result<()> {
        self.source.suspend(endpoint)
    }

    pub async fn close(mut self, endpoint: &mut Endpoint, time: &Monotonic) -> Result<Summary> {
        let submitted_packets = self.source.summary.submitted_packets;
        let maximum_submission_lateness_nanoseconds =
            self.source.summary.maximum_submission_lateness_nanoseconds;
        let final_clock = self.clock(time.now());
        let receiver_candidates = self.receiver_discovery.candidates();
        let receiver_unavailable = self.receiver_discovery.unavailable();
        let source = self.source.close(endpoint, time.now()).await;
        let receive = self.receive.close(endpoint).await;
        let discovery = self.receiver_discovery.close().await;
        let clock = self.clock.close().await;
        let audio = self.audio.take().map(crate::audio::Engine::close).transpose()?;
        let source = source?;
        let receive = receive?;
        discovery?;
        let clock = clock?;

        Ok(Summary {
            audio,
            clock_mapping: clock.mapping,
            final_clock: Some(final_clock?),
            maximum_clock_observation_nanoseconds: clock.maximum_observation_nanoseconds,
            maximum_receive_deadline_lateness_nanoseconds: self
                .maximum_receive_deadline_lateness_nanoseconds,
            maximum_submission_lateness_nanoseconds,
            media_failures: self.failures + source.failures,
            receive,
            receiver_candidates,
            receiver_unavailable,
            source,
            submitted_packets,
        })
    }
}
