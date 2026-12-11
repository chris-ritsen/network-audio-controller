use super::Inspection;
use super::{Device, DeviceRegistry, RefreshData, RefreshReport};
use crate::devices::inventory;
use crate::devices::operations::ControlOperation;
use crate::devices::record::InventoryState;
use crate::devices::transport::DeviceTransport;
use crate::monitoring::requests::{self, StatusQuery};
use anyhow::{bail, Context, Result};
use futures_util::StreamExt;
use netaudio_core::protocol::SERVICE_CMC;
use netaudio_core::responses::NetaudioNotification;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::time::Instant;

const MAXIMUM_STATUS_QUESTIONS_IN_FLIGHT: usize = 4;

impl DeviceRegistry {
    pub async fn refresh(self: &Arc<Self>, reference: &str) -> Result<RefreshReport> {
        let record = self.model.device(reference)?.context("device not found")?;
        let key = record
            .get("server_name")
            .and_then(Value::as_str)
            .context("device has no server name")?;
        let device = self
            .devices
            .read()
            .map_err(|_| anyhow::anyhow!("device registry lock poisoned"))?
            .get(key)
            .cloned();
        match device {
            Some(device) => self.refresh_entry(device, None).await,
            None if crate::managed::control::required(&record) => {
                let completion = self
                    .apply(
                        reference,
                        ControlOperation::InspectStatus(Inspection::Settings),
                    )
                    .await
                    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
                let mut errors = BTreeMap::new();
                if !completion.readback_errors.is_empty() {
                    errors.insert("settings", completion.readback_errors.join("; "));
                }
                Ok(RefreshReport {
                    errors,
                    ..RefreshReport::default()
                })
            }
            None => bail!("device has no native control transport"),
        }
    }

    pub fn request_refresh(&self, reference: &str) -> Result<()> {
        let Some(record) = self.model.device(reference)? else {
            return Ok(());
        };
        let key = record["server_name"]
            .as_str()
            .context("device has no server name")?;
        let device = self
            .devices
            .read()
            .map_err(|_| anyhow::anyhow!("device registry lock poisoned"))?
            .get(key)
            .cloned();

        if let Some(device) = device {
            let generation = {
                let state = device
                    .state
                    .lock()
                    .map_err(|_| anyhow::anyhow!("device state lock poisoned"))?;

                if state.record.control_address().is_none() {
                    return Ok(());
                }

                state.generation
            };
            self.schedule_refresh(key.to_owned(), device, generation)?;
        }

        Ok(())
    }

    pub(super) async fn refresh_entry(
        &self,
        device: Arc<Device>,
        expected_generation: Option<u64>,
    ) -> Result<RefreshReport> {
        loop {
            let report = self.read_entry(&device, expected_generation).await?;

            if expected_generation.is_some() || !report.preempted {
                return Ok(report);
            }
        }
    }

    async fn read_entry(
        &self,
        device: &Arc<Device>,
        expected_generation: Option<u64>,
    ) -> Result<RefreshReport> {
        let _serial = tokio::select! {
            _ = self.cancellation.cancelled() => bail!("device registry is stopping"),
            guard = device.refresh.lock() => guard,
        };
        let started = Instant::now();
        let (generation, address, protocol_identifier) = {
            let state = device
                .state
                .lock()
                .map_err(|_| anyhow::anyhow!("device lock poisoned"))?;

            if expected_generation.is_some_and(|expected| expected != state.generation) {
                return Ok(RefreshReport {
                    superseded: true,
                    ..RefreshReport::default()
                });
            }

            let address = state
                .record
                .control_address()
                .context("device has no routing service")?;
            let protocol = state
                .record
                .routing_protocol()?
                .context("device has no ARC protocol metadata")?;
            (state.generation, address, protocol.protocol_id)
        };
        let _permit = tokio::select! {
            _ = self.cancellation.cancelled() => bail!("device registry is stopping"),
            permit = self.refreshes.acquire() => permit?,
        };
        let mut owned_transport = device.transport.lock().await;

        if owned_transport
            .as_ref()
            .is_none_or(|transport| transport.address() != address)
        {
            *owned_transport = Some(
                DeviceTransport::connect(address, self.local_address(address.address))
                    .await?
                    .with_observer(self.wire_observer()),
            );
        }

        let transport = owned_transport
            .as_mut()
            .context("device transport was not created")?;

        let mut commands_waiting = device.commands_waiting.subscribe();
        let data = tokio::select! {
            _ = self.cancellation.cancelled() => bail!("device registry is stopping"),
            _ = commands_waiting.wait_for(|count| *count > 0) => {
                return Ok(RefreshReport {
                    preempted: true,
                    ..RefreshReport::default()
                });
            }
            data = read_inventory(transport, protocol_identifier) => data?,
        };
        let mut report = self.accept_inventory(device, generation, started, data)?;

        if !report.superseded {
            tokio::select! {
                _ = self.cancellation.cancelled() => bail!("device registry is stopping"),
                _ = commands_waiting.wait_for(|count| *count > 0) => report.preempted = true,
                result = self.acquire_status(device, transport, generation, &mut report) => result?,
            }
        }

        Ok(report)
    }

    pub(super) async fn acquire_status(
        &self,
        device: &Device,
        transport: &mut DeviceTransport,
        generation: u64,
        report: &mut RefreshReport,
    ) -> Result<()> {
        let (key, identity, identity_generation, versions_known) = {
            let state = device
                .state
                .lock()
                .map_err(|_| anyhow::anyhow!("device lock poisoned"))?;

            if state.generation != generation || state.record.service(SERVICE_CMC).is_none() {
                return Ok(());
            }

            (
                state.record.key.clone(),
                state
                    .record
                    .properties
                    .get("mac_address")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                state.identity_generation,
                state.versions_generation == Some(state.identity_generation),
            )
        };
        let registration = match requests::register(transport, identity.as_deref()).await {
            Ok(registration) => registration,
            Err(error) => {
                report
                    .errors
                    .insert("monitoring_registration", error.to_string());
                return Ok(());
            }
        };
        {
            let mut state = device
                .state
                .lock()
                .map_err(|_| anyhow::anyhow!("device lock poisoned"))?;

            if state.generation != generation {
                report.superseded = true;
                return Ok(());
            }

            state.record.properties.insert(
                "control_addresses".to_owned(),
                json!(registration.control_addresses),
            );
            state.record.properties.insert(
                "settings_port".to_owned(),
                json!(transport.address().settings_port),
            );
            self.publish(&state.record)?;
        }

        let mut unavailable = BTreeMap::new();
        let mut pending = vec![
            StatusQuery::Interface,
            StatusQuery::Clock,
            StatusQuery::SampleRate,
            StatusQuery::Encoding,
            StatusQuery::Pullup,
            StatusQuery::Codec,
            StatusQuery::Aes67,
            StatusQuery::Lock,
        ];

        if !versions_known {
            match self
                .status_requests
                .query(transport, &key, identity.as_deref(), StatusQuery::Platform)
                .await
            {
                Ok(_) => report.observed.push(StatusQuery::Platform.kind().as_str()),
                Err(error) => {
                    unavailable.insert(StatusQuery::Platform.kind().as_str(), error.to_string());
                }
            }

            pending.push(StatusQuery::Manufacturer);
        }

        {
            let state = device
                .state
                .lock()
                .map_err(|_| anyhow::anyhow!("device lock poisoned"))?;

            if state.generation != generation {
                report.superseded = true;
                return Ok(());
            }

            pending.retain(|query| {
                query.required_capability().is_none_or(|capability| {
                    state
                        .record
                        .properties
                        .get(capability)
                        .and_then(Value::as_bool)
                        == Some(true)
                })
            });
        }

        let transport = &*transport;
        let answers: Vec<_> = futures_util::stream::iter(pending)
            .map(|query| {
                let key = key.as_str();
                let identity = identity.as_deref();
                async move {
                    let answer = self
                        .status_requests
                        .query(transport, key, identity, query)
                        .await;
                    (query, answer)
                }
            })
            .buffer_unordered(MAXIMUM_STATUS_QUESTIONS_IN_FLIGHT)
            .collect()
            .await;

        for (query, answer) in answers {
            match answer {
                Ok(_) => report.observed.push(query.kind().as_str()),
                Err(error) => {
                    unavailable.insert(query.kind().as_str(), error.to_string());
                }
            }
        }

        if !["make_model", "dante_model"]
            .iter()
            .any(|status| unavailable.contains_key(status))
        {
            let mut state = device
                .state
                .lock()
                .map_err(|_| anyhow::anyhow!("device lock poisoned"))?;

            if state.identity_generation == identity_generation {
                state.versions_generation = Some(identity_generation);
            }
        }

        if !unavailable.is_empty() {
            for (status, error) in &unavailable {
                tracing::warn!(device = key, status, error, "device status unavailable");
            }

            report.errors.extend(unavailable);
            let mut state = device
                .state
                .lock()
                .map_err(|_| anyhow::anyhow!("device lock poisoned"))?;

            if state.generation == generation {
                state
                    .record
                    .properties
                    .insert("read_errors".to_owned(), json!(report.errors));
                self.publish(&state.record)?;
            }
        }

        Ok(())
    }

    pub(super) fn accept_inventory(
        &self,
        device: &Device,
        generation: u64,
        started: Instant,
        data: RefreshData,
    ) -> Result<RefreshReport> {
        let mut state = device
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("device lock poisoned"))?;
        let mut report = data.report;

        if generation != state.generation {
            report.superseded = true;
            return Ok(report);
        }

        let mut record = state.record.clone();
        record.name = data.name;
        record.apply_counts(&data.counts)?;

        if let Some(channels) = data.channels {
            record.apply_legacy_channels(channels)?;
        }

        if let Some(receivers) = data.modern_receivers {
            record.apply_modern_channels(&receivers, true)?;
        }

        if let Some(transmitters) = data.modern_transmitters {
            record.apply_modern_channels(&transmitters, false)?;
        }

        if let Some(settings) = data.settings {
            record.apply_settings(&settings)?;
        }

        if let Some(properties) = data.properties {
            record.apply_property_directory(&properties)?;
        }

        record.apply_receiver_inventory(
            data.receiver_flow_family,
            data.receiver_flows,
            data.partial_receiver_flows,
            data.receiver_flow_error.as_deref(),
        )?;

        for (field, observed_at) in &state.field_observed_at {
            if *observed_at > started {
                if let Some(value) = state.record.properties.get(field) {
                    record.properties.insert(field.clone(), value.clone());
                } else {
                    record.properties.remove(field);
                }
            }
        }

        record.presence.heard(Instant::now(), false);
        record.properties.insert(
            "last_seen".to_owned(),
            json!(chrono::Utc::now().timestamp_micros() as f64 / 1_000_000.0),
        );
        for (operation, error) in &report.errors {
            tracing::warn!(
                device = record.key,
                operation,
                error,
                "device read unavailable"
            );
        }
        if report.errors.is_empty() {
            record.properties.remove("read_errors");
        } else {
            record
                .properties
                .insert("read_errors".to_owned(), json!(report.errors));
        }

        if !report.unanswered {
            record.inventory_state = Some(InventoryState::Read);
        }

        self.publish(&record)?;
        state.record = record;
        self.refresh_ready.notify_one();
        Ok(report)
    }
}

pub(super) fn inventory_changed(identifier: u16) -> bool {
    [
        NetaudioNotification::TopologyChange,
        NetaudioNotification::TxChannelChange,
        NetaudioNotification::RxChannelChange,
        NetaudioNotification::TxLabelChange,
        NetaudioNotification::TxFlowChange,
        NetaudioNotification::RxFlowChange,
        NetaudioNotification::PropertyChange,
        NetaudioNotification::SettingsChange,
        NetaudioNotification::RoutingDeviceChange,
        NetaudioNotification::RoutingReady,
    ]
    .into_iter()
    .any(|notification| notification as u16 == identifier)
}

pub(super) async fn read_inventory(
    transport: &DeviceTransport,
    protocol_identifier: u16,
) -> Result<RefreshData> {
    let (name, counts) = tokio::join!(
        inventory::device_name(transport),
        inventory::channel_count(transport),
    );
    let mut data = RefreshData {
        name: name?,
        counts: counts?,
        channels: None,
        modern_receivers: None,
        modern_transmitters: None,
        settings: None,
        properties: None,
        receiver_flows: None,
        partial_receiver_flows: None,
        receiver_flow_family: None,
        receiver_flow_error: None,
        report: RefreshReport {
            observed: vec!["name", "channel_count"],
            ..RefreshReport::default()
        },
    };
    let modern = netaudio_core::protocol::is_modern_arc_protocol(protocol_identifier);
    let capabilities = netaudio_core::parser::flow_authoring_capabilities(
        data.counts.transmit_flow_authoring_capability_word,
    );
    let (kind, family) = match capabilities.receiver_flow_query_family {
        "fixed" => ("fixed_rx_flows", "legacy"),
        "segmented" => ("segmented_rx_flows", "modern"),
        family => bail!("unsupported receive-flow inventory family {family}"),
    };
    data.receiver_flow_family = Some(family);
    let mut partial_receiver_flows = None;
    let (receivers, transmitters, channels, settings, properties, receiver_flows) = tokio::join!(
        async {
            match modern {
                true => Some(
                    inventory::paged_inventory(
                        transport,
                        "rx_channels",
                        protocol_identifier,
                        |_| {},
                    )
                    .await,
                ),
                false => None,
            }
        },
        async {
            match modern {
                true => Some(
                    inventory::paged_inventory(
                        transport,
                        "tx_channels",
                        protocol_identifier,
                        |_| {},
                    )
                    .await,
                ),
                false => None,
            }
        },
        async {
            match modern {
                true => None,
                false => Some(inventory::legacy_channels(transport, &data.counts).await),
            }
        },
        inventory::settings(transport),
        inventory::properties(transport),
        inventory::paged_inventory(transport, kind, protocol_identifier, |partial| {
            partial_receiver_flows = Some(Value::Object(partial.clone()));
        }),
    );

    for (kind, result) in [("rx_channels", receivers), ("tx_channels", transmitters)] {
        match result {
            Some(Ok(inventory)) => {
                data.report.observed.push(kind);

                if kind == "rx_channels" {
                    data.modern_receivers = Some(inventory);
                } else {
                    data.modern_transmitters = Some(inventory);
                }
            }
            Some(Err(error)) => {
                data.report.unanswered |= error.unanswered();
                data.report.errors.insert(kind, error.to_string());
            }
            None => {}
        }
    }

    match channels {
        Some(Ok(channels)) => {
            data.channels = Some(channels);
            data.report.observed.push("channels");
        }
        Some(Err(error)) => {
            data.report.unanswered |= error.unanswered();
            data.report.errors.insert("channels", error.to_string());
        }
        None => {}
    }

    match settings {
        Ok(settings) => {
            data.settings = Some(settings);
            data.report.observed.push("settings");
        }
        Err(error) => {
            data.report.unanswered |= error.unanswered();
            data.report.errors.insert("settings", error.to_string());
        }
    }

    match properties {
        Ok(properties) => {
            data.properties = Some(properties);
            data.report.observed.push("properties");
        }
        Err(error) => {
            data.report.unanswered |= error.unanswered();
            data.report.errors.insert("properties", error.to_string());
        }
    }

    match receiver_flows {
        Ok(inventory) => {
            data.receiver_flows = Some(inventory);
            data.report.observed.push("receiver_flows");
        }
        Err(error) => {
            data.report.unanswered |= error.unanswered();
            data.partial_receiver_flows = partial_receiver_flows;
            data.receiver_flow_error = Some(error.to_string());
        }
    }

    Ok(data)
}
