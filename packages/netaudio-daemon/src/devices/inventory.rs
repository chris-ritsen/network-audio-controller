use super::transport::{CommandIntent, DeviceTransport, TransportError};
use netaudio_core::commands;
use netaudio_core::parser::{
    parse_channel_audio_metadata, parse_channel_count, parse_rx_page, parse_tx_friendly_page,
    parse_tx_info_page, ChannelAudioMetadata, ChannelCount, RxChannel, TxChannel,
    RX_CHANNELS_PER_PAGE, TX_CHANNELS_PER_PAGE,
};
use netaudio_core::protocol::{response_envelope, RESPONSE_HEADER_SIZE, RESULT_CODE_MORE_PAGES};
use netaudio_core::responses::{
    parse_device_name, parse_device_settings, parse_property_directory, DeviceSettings,
    PropertyDirectory,
};
use netaudio_core::spec::Target;
use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::BTreeSet;

#[derive(Debug, Serialize)]
pub struct ChannelInventory {
    pub receivers: Vec<RxChannel>,
    pub transmitters: Vec<TxChannel>,
    pub audio: Option<ChannelAudioMetadata>,
}

pub async fn paged_inventory(
    transport: &DeviceTransport,
    kind: &str,
    protocol_identifier: u16,
    mut partial_observation: impl FnMut(&Map<String, Value>),
) -> Result<Value, TransportError> {
    const MAXIMUM_INVENTORY_PAGES: usize = 256;

    let mut inventory = netaudio_core::inventory::Inventory::new(
        kind,
        protocol_identifier,
        MAXIMUM_INVENTORY_PAGES,
    )
    .map_err(|message| TransportError::InvalidCommand(message.to_owned()))?;

    loop {
        match inventory.state() {
            netaudio_core::inventory::InventoryState::Pending { next_command, .. } => {
                let response = transport
                    .execute(&Value::Object(next_command), CommandIntent::Read)
                    .await?;
                inventory
                    .accept(&response)
                    .map_err(TransportError::MalformedResponse)?;
            }
            netaudio_core::inventory::InventoryState::Partial {
                next_command,
                partial_inventory,
                ..
            } => {
                partial_observation(&partial_inventory);
                let response = transport
                    .execute(&Value::Object(next_command), CommandIntent::Read)
                    .await?;
                inventory
                    .accept(&response)
                    .map_err(TransportError::MalformedResponse)?;
            }
            netaudio_core::inventory::InventoryState::Complete { inventory, .. } => {
                return Ok(Value::Object(inventory));
            }
        }
    }
}

pub async fn device_name(transport: &DeviceTransport) -> Result<String, TransportError> {
    let response = transport
        .request(
            commands::build_device_name,
            Target::Arc,
            CommandIntent::Read,
        )
        .await?;
    parse_device_name(&response).ok_or(TransportError::MalformedResponse("device name"))
}

pub async fn channel_count(transport: &DeviceTransport) -> Result<ChannelCount, TransportError> {
    let response = transport
        .request(
            commands::build_channel_count,
            Target::Arc,
            CommandIntent::Read,
        )
        .await?;
    parse_channel_count(&response).ok_or(TransportError::MalformedResponse("channel count"))
}

pub async fn settings(transport: &DeviceTransport) -> Result<DeviceSettings, TransportError> {
    let response = transport
        .request(
            commands::build_device_settings,
            Target::Arc,
            CommandIntent::Read,
        )
        .await?;
    parse_device_settings(&response).ok_or(TransportError::MalformedResponse("device settings"))
}

pub async fn properties(transport: &DeviceTransport) -> Result<PropertyDirectory, TransportError> {
    let response = transport
        .request(
            commands::build_property_directory,
            Target::Arc,
            CommandIntent::Read,
        )
        .await?;
    parse_property_directory(&response)
        .ok_or(TransportError::MalformedResponse("property directory"))
}

pub async fn legacy_channels(
    transport: &DeviceTransport,
    counts: &ChannelCount,
) -> Result<ChannelInventory, TransportError> {
    let (receivers, names, transmitters) = tokio::join!(
        legacy_receivers(transport, counts),
        legacy_transmitter_names(transport, counts),
        legacy_transmitters(transport, counts),
    );
    let (receivers, receiver_audio) = receivers?;
    let names = names?;
    let (mut transmitters, transmitter_audio) = transmitters?;

    for channel in &mut transmitters {
        if let Some((_, name)) = names.iter().find(|(number, _)| *number == channel.number) {
            channel.friendly_name = Some(name.clone());
        }
    }

    Ok(ChannelInventory {
        receivers,
        transmitters,
        audio: receiver_audio.or(transmitter_audio),
    })
}

async fn legacy_receivers(
    transport: &DeviceTransport,
    counts: &ChannelCount,
) -> Result<(Vec<RxChannel>, Option<ChannelAudioMetadata>), TransportError> {
    let mut receivers = Vec::new();
    let mut audio = None;
    let mut starting_channel = 1;
    let mut seen = BTreeSet::new();

    while receivers.len() < usize::from(counts.rx_count) {
        let response = transport
            .request(
                |identifier| commands::build_receivers_from(starting_channel, identifier),
                Target::Arc,
                CommandIntent::Read,
            )
            .await?;
        audio = audio.or_else(|| parse_channel_audio_metadata(&response));
        let page = parse_rx_page(&response, starting_channel)
            .ok_or(TransportError::MalformedResponse("receiver channels"))?;
        let continues = page.len() == usize::from(RX_CHANNELS_PER_PAGE) || more_pages(&response);
        let last = page.last().map(|channel| channel.number);

        for channel in &page {
            if channel.number < starting_channel || !seen.insert(channel.number) {
                return Err(TransportError::MalformedResponse(
                    "receiver channel page did not advance",
                ));
            }
        }

        receivers.extend(page);

        if !continues || last.is_none() || receivers.len() >= usize::from(counts.rx_count) {
            break;
        }

        starting_channel = next_channel(last, "receiver channel range")?;
    }

    if receivers.len() != usize::from(counts.rx_count) {
        return Err(TransportError::MalformedResponse(
            "receiver channel count disagrees with inventory",
        ));
    }

    Ok((receivers, audio))
}

async fn legacy_transmitter_names(
    transport: &DeviceTransport,
    counts: &ChannelCount,
) -> Result<Vec<(u16, String)>, TransportError> {
    if counts.tx_count == 0 {
        return Ok(Vec::new());
    }

    let response = transport
        .request(
            |identifier| commands::build_transmitter_names(counts.tx_count, identifier),
            Target::Arc,
            CommandIntent::Read,
        )
        .await?;
    parse_tx_friendly_page(&response, 1).ok_or(TransportError::MalformedResponse(
        "transmitter friendly names",
    ))
}

async fn legacy_transmitters(
    transport: &DeviceTransport,
    counts: &ChannelCount,
) -> Result<(Vec<TxChannel>, Option<ChannelAudioMetadata>), TransportError> {
    let mut transmitters = Vec::new();
    let mut audio = None;

    if counts.tx_count == 0 {
        return Ok((transmitters, audio));
    }

    let mut starting_channel = 1;
    let mut seen = BTreeSet::new();

    while transmitters.len() < usize::from(counts.tx_count) {
        let response = transport
            .request(
                |identifier| commands::build_transmitters_from(starting_channel, identifier),
                Target::Arc,
                CommandIntent::Read,
            )
            .await?;
        audio = audio.or_else(|| parse_channel_audio_metadata(&response));
        let page = parse_tx_info_page(&response, starting_channel)
            .ok_or(TransportError::MalformedResponse("transmitter channels"))?;
        let declared = response
            .get(RESPONSE_HEADER_SIZE + 1)
            .copied()
            .map(usize::from);
        let continues = page.len() == usize::from(TX_CHANNELS_PER_PAGE)
            || (more_pages(&response) && Some(page.len()) == declared);
        let last = page.last().map(|channel| channel.number);

        for channel in &page {
            if channel.number < starting_channel || !seen.insert(channel.number) {
                return Err(TransportError::MalformedResponse(
                    "transmitter channel page did not advance",
                ));
            }
        }

        transmitters.extend(page);

        if !continues || last.is_none() {
            break;
        }

        starting_channel = next_channel(last, "transmitter channel range")?;
    }

    if transmitters.is_empty() || transmitters.len() > usize::from(counts.tx_count) {
        return Err(TransportError::MalformedResponse(
            "transmitter channel count disagrees with inventory",
        ));
    }

    Ok((transmitters, audio))
}

fn more_pages(response: &[u8]) -> bool {
    response_envelope(response)
        .is_some_and(|envelope| envelope.result_code == RESULT_CODE_MORE_PAGES)
}

fn next_channel(last: Option<u16>, operation: &'static str) -> Result<u16, TransportError> {
    last.and_then(|number| number.checked_add(1))
        .ok_or(TransportError::MalformedResponse(operation))
}
