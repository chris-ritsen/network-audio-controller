use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use netaudio_core::native_audio::clock::version_one::{ETHERNET_TECHNOLOGY, PortIdentity};
use netaudio_core::native_audio::endpoint_control::Profile;
use netaudio_core::native_audio::endpoint_control::monitoring::{self, Identity};
use serde::{Deserialize, Serialize};

const LOCAL_CLOCK_PORT: u16 = 1;

#[derive(Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum AudioConfiguration {
    Native(crate::audio::Configuration),
    Wave {
        input: PathBuf,
        output: Option<PathBuf>,
    },
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StatusPublicationMode {
    MulticastAndStoredSubscriptions,
    StoredSubscriptions,
}

impl StatusPublicationMode {
    pub fn multicast_destination(self) -> Option<SocketAddrV4> {
        match self {
            Self::MulticastAndStoredSubscriptions => {
                Some(monitoring::CLASS_TWO_MULTICAST_DESTINATION)
            }
            Self::StoredSubscriptions => None,
        }
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum TransportConfiguration {
    #[default]
    Exclusive,
    Shared {
        socket: PathBuf,
    },
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Configuration {
    pub address: Ipv4Addr,
    pub audio: Option<AudioConfiguration>,
    #[serde(default)]
    pub clock_transport: TransportConfiguration,
    pub hardware_address: Option<[u8; 6]>,
    pub identity: Identity,
    pub interface: String,
    pub local_clock_identity: Option<PortIdentity>,
    #[serde(default = "manufacturer")]
    pub manufacturer: String,
    #[serde(default = "model")]
    pub model: String,
    pub name: String,
    pub parent_clock_identity: Option<PortIdentity>,
    #[serde(default)]
    pub profile: Profile,
    #[serde(default)]
    pub scheduling_thread_observations: bool,
    pub state_directory: Option<PathBuf>,
    pub status_publication: StatusPublicationMode,
}

pub struct Media<'a> {
    pub audio: &'a AudioConfiguration,
    pub clock_transport: &'a TransportConfiguration,
    pub local_clock_identity: PortIdentity,
    pub parent_clock_identity: PortIdentity,
    pub state_directory: &'a Path,
}

fn manufacturer() -> String {
    monitoring::MANUFACTURER.to_owned()
}

fn model() -> String {
    monitoring::MODEL.to_owned()
}

impl Configuration {
    pub fn read(path: &Path) -> Result<Self> {
        Ok(serde_json::from_reader(std::fs::File::open(path)?)?)
    }

    pub fn without_media(
        name: String,
        interface: String,
        address: Ipv4Addr,
        index: u16,
        profile: Profile,
    ) -> Self {
        let octets = address.octets();
        let process = index.to_be_bytes();

        Self {
            address,
            audio: None,
            clock_transport: TransportConfiguration::default(),
            hardware_address: Some([0x02, process[1], octets[0], octets[1], octets[2], octets[3]]),
            identity: Identity {
                instance: [
                    0, 0, octets[0], octets[1], octets[2], octets[3], process[0], process[1],
                ],
                process: index,
            },
            interface,
            local_clock_identity: None,
            manufacturer: manufacturer(),
            model: model(),
            name,
            parent_clock_identity: None,
            profile,
            scheduling_thread_observations: false,
            state_directory: None,
            status_publication: StatusPublicationMode::MulticastAndStoredSubscriptions,
        }
    }

    pub fn validate(&self) -> Result<()> {
        self.profile.validate()?;
        monitoring::validate_product(&self.manufacturer, &self.model)?;

        if let Some(AudioConfiguration::Native(audio)) = &self.audio
            && (audio.input_channels.len() != usize::from(self.profile.transmit_channels)
                || audio.output_channels.len() != usize::from(self.profile.receive_channels))
        {
            bail!("native channel maps must match the configured directional endpoint counts");
        }

        Ok(())
    }

    pub fn media(&self) -> Result<Option<Media<'_>>> {
        let Some(audio) = &self.audio else {
            return Ok(None);
        };

        Ok(Some(Media {
            audio,
            clock_transport: &self.clock_transport,
            local_clock_identity: self
                .local_clock_identity
                .context("an endpoint with audio requires local_clock_identity")?,
            parent_clock_identity: self
                .parent_clock_identity
                .context("an endpoint with audio requires parent_clock_identity")?,
            state_directory: self
                .state_directory
                .as_deref()
                .context("an endpoint with audio requires state_directory")?,
        }))
    }

    pub fn clock_identity(&self, hardware_address: [u8; 6]) -> PortIdentity {
        self.local_clock_identity.unwrap_or(PortIdentity {
            communication_technology: ETHERNET_TECHNOLOGY,
            identifier: hardware_address,
            port: LOCAL_CLOCK_PORT,
        })
    }
}
