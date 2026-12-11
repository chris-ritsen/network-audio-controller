use netaudio_core::protocol::{next_message_id, response_envelope, NetaudioError, NetaudioPort};
use netaudio_core::spec::{build_routed_command, IoMode, Target};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::{timeout_at, Instant};

const MAXIMUM_DATAGRAM_BYTES: usize = u16::MAX as usize;
const RESPONSE_MESSAGE_IDENTIFIER_OFFSET: usize = 4;
const MESSAGE_IDENTIFIER_BYTES: usize = 2;
const MAXIMUM_REQUESTS_IN_FLIGHT: usize = 4;
const WRITE_DEADLINE: Duration = Duration::from_secs(1);
const READ_DEADLINES: [Duration; 4] = [
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_millis(1000),
    Duration::from_millis(1250),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct DeviceAddress {
    pub address: Ipv4Addr,
    pub routing_port: u16,
    pub monitoring_port: u16,
    pub settings_port: u16,
}

impl DeviceAddress {
    pub fn new(address: Ipv4Addr, routing_port: u16) -> Self {
        Self {
            address,
            routing_port,
            monitoring_port: NetaudioPort::Control as u16,
            settings_port: NetaudioPort::Settings as u16,
        }
    }

    pub fn destination(self, target: Target) -> SocketAddr {
        let port = match target {
            Target::Arc => self.routing_port,
            Target::Control => self.monitoring_port,
            Target::Settings => self.settings_port,
        };
        SocketAddr::from((self.address, port))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandIntent {
    Read,
    Write,
}

#[derive(Debug)]
pub enum TransportError {
    InvalidCommand(String),
    Network(io::Error),
    ReadTimeout,
    WriteOutcomeUnknown(String),
    MalformedResponse(&'static str),
}

impl TransportError {
    pub fn unanswered(&self) -> bool {
        matches!(self, Self::Network(_) | Self::ReadTimeout)
    }
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidCommand(message) => write!(formatter, "invalid device command: {message}"),
            Self::Network(error) => write!(formatter, "device network error: {error}"),
            Self::ReadTimeout => formatter.write_str("device read timed out"),
            Self::WriteOutcomeUnknown(message) => {
                write!(formatter, "device write outcome is unknown: {message}")
            }
            Self::MalformedResponse(operation) => {
                write!(formatter, "malformed device response to {operation}")
            }
        }
    }
}

impl std::error::Error for TransportError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Network(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for TransportError {
    fn from(error: io::Error) -> Self {
        Self::Network(error)
    }
}

impl From<NetaudioError> for TransportError {
    fn from(error: NetaudioError) -> Self {
        Self::InvalidCommand(error.to_string())
    }
}

type Reply = Result<Vec<u8>, io::ErrorKind>;

struct Exchanges {
    socket: UdpSocket,
    local: SocketAddr,
    observer: OnceLock<crate::capture::Observer>,
    pending: Mutex<BTreeMap<u16, mpsc::UnboundedSender<Reply>>>,
}

struct Registration<'a> {
    exchanges: &'a Exchanges,
    identifier: u16,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        match self.exchanges.pending.lock() {
            Ok(mut pending) => {
                pending.remove(&self.identifier);
            }
            Err(error) => tracing::error!(%error, "could not release device request"),
        }
    }
}

impl Exchanges {
    fn observe(
        &self,
        payload: &[u8],
        source: SocketAddr,
        destination: SocketAddr,
        direction: &'static str,
    ) {
        if let Some(observer) = self.observer.get() {
            observer.record(crate::capture::Packet {
                observed_at: chrono::Utc::now(),
                source,
                destination,
                direction,
                payload: Arc::from(payload),
            });
        }
    }

    fn register(
        &self,
        identifier: u16,
        sender: mpsc::UnboundedSender<Reply>,
    ) -> Result<Registration<'_>, TransportError> {
        self.pending
            .lock()
            .map_err(|_| TransportError::Network(io::Error::other("device request lock poisoned")))?
            .insert(identifier, sender);
        Ok(Registration {
            exchanges: self,
            identifier,
        })
    }

    async fn receive(self: Arc<Self>, device: Ipv4Addr) {
        let mut buffer = vec![0; MAXIMUM_DATAGRAM_BYTES];
        let identifier_end = RESPONSE_MESSAGE_IDENTIFIER_OFFSET + MESSAGE_IDENTIFIER_BYTES;

        loop {
            let received = self.socket.recv_from(&mut buffer).await;
            let Ok(pending) = self.pending.lock() else {
                tracing::error!("device request lock poisoned");
                return;
            };

            match received {
                Ok((length, source)) => {
                    let response = &buffer[..length];
                    self.observe(response, source, self.local, "response");
                    let identifier = response
                        .get(RESPONSE_MESSAGE_IDENTIFIER_OFFSET..identifier_end)
                        .map(|bytes| u16::from_be_bytes([bytes[0], bytes[1]]));

                    if source.ip() == IpAddr::V4(device)
                        && let Some(sender) =
                            identifier.and_then(|identifier| pending.get(&identifier))
                        && sender.send(Ok(response.to_vec())).is_err()
                    {
                        tracing::debug!("device reply arrived after its request ended");
                    }
                }
                Err(error) => {
                    for sender in pending.values() {
                        if sender.send(Err(error.kind())).is_err() {
                            tracing::debug!("device request ended before its network error");
                        }
                    }
                }
            }
        }
    }
}

pub struct DeviceTransport {
    exchanges: Arc<Exchanges>,
    receiver: JoinHandle<()>,
    in_flight: Semaphore,
    address: DeviceAddress,
    host_mac: Option<[u8; 6]>,
    next_identifier: Mutex<u16>,
}

impl Drop for DeviceTransport {
    fn drop(&mut self) {
        self.receiver.abort();
    }
}

impl DeviceTransport {
    pub async fn connect(
        address: DeviceAddress,
        local_address: Option<Ipv4Addr>,
    ) -> Result<Self, TransportError> {
        if address.address.is_unspecified()
            || address.address.is_multicast()
            || address.address.is_broadcast()
            || address.routing_port == 0
        {
            return Err(TransportError::InvalidCommand(
                "a unicast IPv4 address and routing port are required".to_owned(),
            ));
        }

        let local_address = local_address
            .or_else(|| netaudio_core::netif::source_ipv4_for(address.address))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NetworkUnreachable, "no IPv4 network path")
            })?;
        let socket = UdpSocket::bind((local_address, 0)).await?;
        let local = socket.local_addr()?;
        let exchanges = Arc::new(Exchanges {
            socket,
            local,
            observer: OnceLock::new(),
            pending: Mutex::new(BTreeMap::new()),
        });

        Ok(Self {
            receiver: tokio::spawn(Arc::clone(&exchanges).receive(address.address)),
            exchanges,
            in_flight: Semaphore::new(MAXIMUM_REQUESTS_IN_FLIGHT),
            address,
            host_mac: Some(netaudio_core::netif::command_host_mac(local_address)),
            next_identifier: Mutex::new(0),
        })
    }

    pub fn with_observer(self, observer: Option<crate::capture::Observer>) -> Self {
        if let Some(observer) = observer
            && self.exchanges.observer.set(observer).is_err()
        {
            tracing::error!("device transport already has a packet observer");
        }

        self
    }

    fn observe(
        &self,
        payload: &[u8],
        source: SocketAddr,
        destination: SocketAddr,
        direction: &'static str,
    ) {
        self.exchanges
            .observe(payload, source, destination, direction);
    }

    fn allocate_identifier(&self) -> Result<u16, TransportError> {
        let mut identifier = self.next_identifier.lock().map_err(|_| {
            TransportError::Network(io::Error::other("device identifier lock poisoned"))
        })?;
        *identifier = next_message_id(*identifier);
        Ok(*identifier)
    }

    pub fn address(&self) -> DeviceAddress {
        self.address
    }

    pub fn set_settings_port(&mut self, port: u16) -> Result<(), TransportError> {
        if port == 0 {
            return Err(TransportError::InvalidCommand(
                "settings port must be nonzero".to_owned(),
            ));
        }

        self.address.settings_port = port;
        Ok(())
    }

    pub fn local_address(&self) -> io::Result<SocketAddr> {
        self.exchanges.socket.local_addr()
    }

    pub async fn execute(
        &self,
        command: &Value,
        intent: CommandIntent,
    ) -> Result<Vec<u8>, TransportError> {
        let prepared = self.prepare(command)?;
        let destination = self.address.destination(prepared.target);

        match prepared.io {
            IoMode::Request => {
                let operation = expected_operation(&prepared.packet, prepared.target)?;
                self.exchange(
                    &prepared.packet,
                    prepared.message_id,
                    destination,
                    intent,
                    operation,
                )
                .await
            }
            IoMode::Fire {
                repeat,
                interval_ms,
            } => {
                let transmissions = repeat.max(1);

                for transmission in 0..transmissions {
                    if let Err(error) = self
                        .exchanges
                        .socket
                        .send_to(&prepared.packet, destination)
                        .await
                    {
                        return Err(if transmission == 0 || intent == CommandIntent::Read {
                            TransportError::Network(error)
                        } else {
                            TransportError::WriteOutcomeUnknown(error.to_string())
                        });
                    }
                    self.observe(
                        &prepared.packet,
                        self.exchanges.local,
                        destination,
                        "request",
                    );

                    if transmission + 1 < transmissions && interval_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(interval_ms)).await;
                    }
                }

                Ok(Vec::new())
            }
        }
    }

    fn prepare(&self, command: &Value) -> Result<netaudio_core::spec::Routed, TransportError> {
        let serialized = serde_json::to_string(command)
            .map_err(|error| TransportError::InvalidCommand(error.to_string()))?;
        let mut next_identifier = self.next_identifier.lock().map_err(|_| {
            TransportError::Network(io::Error::other("device identifier lock poisoned"))
        })?;
        let prepared = build_routed_command(&serialized, self.host_mac, || {
            *next_identifier = next_message_id(*next_identifier);
            *next_identifier
        })
        .map_err(|error| TransportError::InvalidCommand(error.to_string()))?;
        Ok(prepared)
    }

    pub async fn send_command(&self, command: &Value) -> Result<(), TransportError> {
        let prepared = self.prepare(command)?;
        self.exchanges
            .socket
            .send_to(&prepared.packet, self.address.destination(prepared.target))
            .await?;
        self.observe(
            &prepared.packet,
            self.exchanges.local,
            self.address.destination(prepared.target),
            "request",
        );
        Ok(())
    }

    pub async fn request_command(
        &self,
        command: &Value,
        intent: CommandIntent,
    ) -> Result<Vec<u8>, TransportError> {
        let prepared = self.prepare(command)?;
        let envelope = response_envelope(&prepared.packet).ok_or_else(|| {
            TransportError::InvalidCommand("request requires a command envelope".to_owned())
        })?;
        self.exchange(
            &prepared.packet,
            prepared.message_id,
            self.address.destination(prepared.target),
            intent,
            Some(envelope.opcode),
        )
        .await
    }

    pub async fn request(
        &self,
        build: impl FnOnce(u16) -> Result<Vec<u8>, NetaudioError>,
        target: Target,
        intent: CommandIntent,
    ) -> Result<Vec<u8>, TransportError> {
        let identifier = self.allocate_identifier()?;
        let packet = build(identifier)?;
        let operation = expected_operation(&packet, target)?;
        self.exchange(
            &packet,
            identifier,
            self.address.destination(target),
            intent,
            operation,
        )
        .await
    }

    async fn exchange(
        &self,
        packet: &[u8],
        message_identifier: u16,
        destination: SocketAddr,
        intent: CommandIntent,
        expected_operation: Option<u16>,
    ) -> Result<Vec<u8>, TransportError> {
        let failure = |message: String| match intent {
            CommandIntent::Read => TransportError::Network(io::Error::other(message)),
            CommandIntent::Write => TransportError::WriteOutcomeUnknown(message),
        };
        let _permit = self
            .in_flight
            .acquire()
            .await
            .map_err(|error| TransportError::Network(io::Error::other(error)))?;
        let (sender, mut replies) = mpsc::unbounded_channel();
        let _registration = self.exchanges.register(message_identifier, sender)?;
        let deadlines: &[Duration] = match intent {
            CommandIntent::Read => &READ_DEADLINES,
            CommandIntent::Write => &[WRITE_DEADLINE],
        };

        for duration in deadlines {
            self.exchanges.socket.send_to(packet, destination).await?;
            self.observe(packet, self.exchanges.local, destination, "request");
            let deadline = Instant::now() + *duration;

            loop {
                let response = match timeout_at(deadline, replies.recv()).await {
                    Ok(Some(Ok(response))) => response,
                    Ok(Some(Err(kind))) => return Err(failure(io::Error::from(kind).to_string())),
                    Ok(None) => return Err(failure("device receiver stopped".to_owned())),
                    Err(_) => break,
                };

                if expected_operation.is_none_or(|operation| {
                    response_envelope(&response)
                        .is_some_and(|response| matching_operation(operation, response.opcode))
                }) {
                    return Ok(response);
                }
            }
        }

        Err(match intent {
            CommandIntent::Read => TransportError::ReadTimeout,
            CommandIntent::Write => TransportError::WriteOutcomeUnknown(
                "no matching response arrived before the deadline; command was not retried"
                    .to_owned(),
            ),
        })
    }
}

fn matching_operation(requested: u16, received: u16) -> bool {
    requested == received
        || (requested == netaudio_core::commands::OPCODE_QUERY_TX_FLOWS_2809
            && received == netaudio_core::commands::OPCODE_QUERY_TX_FLOWS)
}

fn expected_operation(packet: &[u8], target: Target) -> Result<Option<u16>, TransportError> {
    if target == Target::Arc {
        response_envelope(packet)
            .map(|envelope| Some(envelope.opcode))
            .ok_or_else(|| {
                TransportError::InvalidCommand("invalid ARC command envelope".to_owned())
            })
    } else {
        Ok(None)
    }
}
