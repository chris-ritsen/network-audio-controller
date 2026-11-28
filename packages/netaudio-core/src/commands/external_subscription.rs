use std::collections::HashSet;
use std::net::Ipv4Addr;

use super::*;

pub const OPCODE_EXTERNAL_RECEIVER_SUBSCRIPTION: u16 = 0x3201;
pub const EXTERNAL_RTP_DEFAULT_PORT: u16 = 4321;

const EXTERNAL_SUBSCRIPTION_PROTOCOL_CAP: u16 = 0x2809;
const DESTINATION_DESCRIPTOR_SIZE: usize = 8;
const IDENTITY_DESCRIPTOR_SIZE: usize = 32;
const PACKET_HEADER_SIZE: usize = 8;
const POINTER_TABLE_OFFSET: usize = RECORD_OFFSET + 18;
const RECORD_OFFSET: usize = 16;
const STATUS_DESCRIPTOR_SIZE: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExternalRtpDestination {
    pub address: Ipv4Addr,
    pub port: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExternalFlowIdentity {
    pub source_address: Ipv4Addr,
    pub session_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalReceiverSubscription<'a> {
    pub device_protocol: u16,
    pub receiver_channel_ids: &'a [u16],
    pub flow_slot_assignments: &'a [u16],
    pub advertised_flow_slot_count: u16,
    pub flow_identity: ExternalFlowIdentity,
    pub clock_offset: u32,
    pub primary_destination: ExternalRtpDestination,
    pub secondary_destination: Option<ExternalRtpDestination>,
    pub advertisement_supports_multiple_interfaces: bool,
    pub receiver_supports_multiple_interfaces: bool,
}

fn checked_pointer(offset: usize) -> Result<u16, NetaudioError> {
    u16::try_from(offset).map_err(|_| NetaudioError::PacketTooLarge)
}

fn destination_descriptor(destination: ExternalRtpDestination) -> Result<[u8; 8], NetaudioError> {
    if destination.address.is_unspecified() {
        return Err(NetaudioError::InvalidDestination);
    }
    let port = if destination.port == 0 {
        EXTERNAL_RTP_DEFAULT_PORT
    } else {
        destination.port
    };
    let mut descriptor = [0u8; DESTINATION_DESCRIPTOR_SIZE];
    descriptor[0] = DESTINATION_DESCRIPTOR_SIZE as u8;
    descriptor[1] = 2;
    descriptor[2..4].copy_from_slice(&port.to_be_bytes());
    descriptor[4..8].copy_from_slice(&destination.address.octets());
    Ok(descriptor)
}

fn identity_descriptor(
    identity: ExternalFlowIdentity,
    clock_offset: u32,
) -> Result<[u8; IDENTITY_DESCRIPTOR_SIZE], NetaudioError> {
    if identity.source_address.is_unspecified() || identity.session_id == 0 {
        return Err(NetaudioError::InvalidFlowIdentity);
    }
    let mut descriptor = [0u8; IDENTITY_DESCRIPTOR_SIZE];
    descriptor[0] = 0x10;
    descriptor[2..4].copy_from_slice(&0x000Bu16.to_be_bytes());
    descriptor[4..8].copy_from_slice(&identity.source_address.octets());
    descriptor[8..16].copy_from_slice(&identity.session_id.to_be_bytes());
    descriptor[24..28].copy_from_slice(&clock_offset.to_be_bytes());
    Ok(descriptor)
}

fn validated_destinations(
    specification: &ExternalReceiverSubscription<'_>,
) -> Result<Vec<[u8; DESTINATION_DESCRIPTOR_SIZE]>, NetaudioError> {
    let mut destinations = vec![destination_descriptor(specification.primary_destination)?];
    if let Some(secondary) = specification.secondary_destination {
        if !specification.advertisement_supports_multiple_interfaces
            || !specification.receiver_supports_multiple_interfaces
        {
            return Err(NetaudioError::InvalidDestination);
        }
        destinations.push(destination_descriptor(secondary)?);
    }
    Ok(destinations)
}

fn validate_mapping(specification: &ExternalReceiverSubscription<'_>) -> Result<(), NetaudioError> {
    if specification.receiver_channel_ids.is_empty()
        || specification.receiver_channel_ids.len() != specification.flow_slot_assignments.len()
        || specification.advertised_flow_slot_count == 0
    {
        return Err(NetaudioError::InvalidReceiverMapping);
    }
    let mut receiver_ids = HashSet::with_capacity(specification.receiver_channel_ids.len());
    for (&receiver_id, &slot) in specification
        .receiver_channel_ids
        .iter()
        .zip(specification.flow_slot_assignments)
    {
        if receiver_id == 0 || !receiver_ids.insert(receiver_id) {
            return Err(NetaudioError::InvalidReceiverMapping);
        }
        if slot > specification.advertised_flow_slot_count {
            return Err(NetaudioError::InvalidFlowSlot);
        }
    }
    Ok(())
}

fn write_word(payload: &mut [u8], packet_offset: usize, value: u16) {
    let offset = packet_offset - PACKET_HEADER_SIZE;
    payload[offset..offset + 2].copy_from_slice(&value.to_be_bytes());
}

fn build_record_payload(
    specification: &ExternalReceiverSubscription<'_>,
    destinations: &[[u8; DESTINATION_DESCRIPTOR_SIZE]],
    identity: &[u8; IDENTITY_DESCRIPTOR_SIZE],
) -> Result<Vec<u8>, NetaudioError> {
    let slot_count = usize::from(specification.advertised_flow_slot_count);
    let maximum_receiver_id = specification
        .receiver_channel_ids
        .iter()
        .copied()
        .max()
        .ok_or(NetaudioError::InvalidReceiverMapping)?;
    let bitmap_word_count = maximum_receiver_id.div_ceil(16);
    let bitmap_size = usize::from(bitmap_word_count) * 2;
    let pointer_count = destinations.len() + slot_count + 1;
    let bitmaps_offset = POINTER_TABLE_OFFSET + pointer_count * 2;
    let bitmaps_end = slot_count
        .checked_mul(bitmap_size)
        .and_then(|size| size.checked_add(bitmaps_offset))
        .ok_or(NetaudioError::PacketTooLarge)?;
    checked_pointer(bitmaps_end)?;
    let status_offset = bitmaps_end.next_multiple_of(4);
    let identity_offset = status_offset + STATUS_DESCRIPTOR_SIZE;
    let destinations_offset = identity_offset + IDENTITY_DESCRIPTOR_SIZE;
    let packet_size = destinations_offset + destinations.len() * DESTINATION_DESCRIPTOR_SIZE;
    checked_pointer(packet_size)?;

    let mut payload = vec![0u8; packet_size - PACKET_HEADER_SIZE];
    write_word(&mut payload, 10, 0x0101);
    write_word(&mut payload, 12, checked_pointer(RECORD_OFFSET)?);
    write_word(&mut payload, RECORD_OFFSET + 2, 0x0202);
    write_word(
        &mut payload,
        RECORD_OFFSET + 12,
        checked_pointer(destinations.len())?,
    );
    write_word(
        &mut payload,
        RECORD_OFFSET + 14,
        specification.advertised_flow_slot_count,
    );
    write_word(&mut payload, RECORD_OFFSET + 16, bitmap_word_count);

    let mut pointer_offset = POINTER_TABLE_OFFSET;
    for (index, destination) in destinations.iter().enumerate() {
        let destination_offset = destinations_offset + index * DESTINATION_DESCRIPTOR_SIZE;
        write_word(
            &mut payload,
            pointer_offset,
            checked_pointer(destination_offset)?,
        );
        pointer_offset += 2;
        let start = destination_offset - PACKET_HEADER_SIZE;
        payload[start..start + DESTINATION_DESCRIPTOR_SIZE].copy_from_slice(destination);
    }
    for slot_index in 0..slot_count {
        write_word(
            &mut payload,
            pointer_offset,
            checked_pointer(bitmaps_offset + slot_index * bitmap_size)?,
        );
        pointer_offset += 2;
    }
    write_word(
        &mut payload,
        pointer_offset,
        checked_pointer(status_offset)?,
    );

    for (&receiver_id, &slot) in specification
        .receiver_channel_ids
        .iter()
        .zip(specification.flow_slot_assignments)
    {
        if slot == 0 {
            continue;
        }
        let zero_based_receiver = usize::from(receiver_id - 1);
        let word_offset =
            bitmaps_offset + usize::from(slot - 1) * bitmap_size + (zero_based_receiver / 16) * 2
                - PACKET_HEADER_SIZE;
        let word = u16::from_be_bytes([payload[word_offset], payload[word_offset + 1]])
            | 1u16 << (zero_based_receiver % 16);
        payload[word_offset..word_offset + 2].copy_from_slice(&word.to_be_bytes());
    }

    write_word(&mut payload, status_offset + 4, 0x0800);
    write_word(&mut payload, status_offset + 12, 3);
    write_word(
        &mut payload,
        status_offset + 14,
        checked_pointer(identity_offset)?,
    );
    let identity_start = identity_offset - PACKET_HEADER_SIZE;
    payload[identity_start..identity_start + IDENTITY_DESCRIPTOR_SIZE].copy_from_slice(identity);
    Ok(payload)
}

pub fn build_external_receiver_subscription(
    specification: &ExternalReceiverSubscription<'_>,
    message_id: u16,
) -> Result<Vec<u8>, NetaudioError> {
    if !crate::protocol::is_supported_arc_protocol(specification.device_protocol) {
        return Err(NetaudioError::UnsupportedProtocolOperation);
    }

    validate_mapping(specification)?;
    let destinations = validated_destinations(specification)?;
    let identity = identity_descriptor(specification.flow_identity, specification.clock_offset)?;
    let payload = build_record_payload(specification, &destinations, &identity)?;
    build_control_packet_for_protocol(
        specification
            .device_protocol
            .min(EXTERNAL_SUBSCRIPTION_PROTOCOL_CAP),
        OPCODE_EXTERNAL_RECEIVER_SUBSCRIPTION,
        &payload,
        message_id,
    )
}
