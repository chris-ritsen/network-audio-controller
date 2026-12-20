import { html } from "./lib/preact.js";
import { externalAssignments, externalStreamLabel } from "./external-sources.js";
import * as format from "./format.js";
import { t } from "./i18n.js";
import { Icon } from "./icons.js";
import { RoutePicker } from "./route-picker.js";
import { location, setQueryParameters } from "./router.js";
import {
  contextExternalFlows,
  deviceRequestName,
  pendingKey,
  pendingSubscriptions,
} from "./store.js";

export function receiverChannels(device) {
  const channels = device.channels?.receivers || {};
  const external = externalAssignments(device);
  return format.sortedChannelNumbers(channels).map((number) => ({
    number,
    name: channels[number].name || t("Channel {number}", { number }),
    subscription: (device.subscriptions || []).find(
      (item) => item.rx_channel_number === number,
    ),
    external: external.find(
      ({ identity }) => identity.receiver_channel === number,
    ),
  }));
}

function channelSource(channel, flows) {
  const subscription = channel.subscription;
  if (subscription?.tx_device && subscription?.tx_channel) {
    return {
      channel: subscription.tx_channel,
      device: subscription.tx_device,
      tone: format.subscriptionTone(subscription),
      good: subscription.status?.state === "connected",
      status: format.subscriptionStatusText(subscription),
    };
  }
  if (channel.external) {
    const { identity, sourceKey } = channel.external;
    return {
      channel: t("Channel {number}", { number: identity.flow_slot }),
      device: externalStreamLabel(
        flows[sourceKey] || { flow_name: t("External assignment") },
        identity.source_ipv4,
      ),
      tone: "good",
      good: true,
      status: t("Subscribed to an external stream"),
    };
  }
  return null;
}

export function RoutingControls({ all }) {
  const receivers = all.filter((device) => receiverChannels(device).length);
  const query = location.value.query;
  const selected = query.receiver || "";
  const filter = query.find || "";
  const editing = /^\d+$/.test(query.channel || "")
    ? Number(query.channel)
    : null;
  const setEditing = (number) =>
    setQueryParameters({ channel: number }, { replace: number === null });
  const receiver =
    receivers.find(
      (device) =>
        deviceRequestName(device) === selected ||
        format.deviceLabel(device) === selected,
    ) || receivers[0];
  if (!receiver) return html`<p>${t("No receiving devices.")}</p>`;
  const channels = receiverChannels(receiver);
  const visible = channels.filter((channel) =>
    `${channel.number} ${channel.name}`
      .toLowerCase()
      .includes(filter.toLowerCase()),
  );
  return html`<section
    class="routing-channel-list"
    aria-label=${t("Route receiver channels")}
  >
    <div class="routing-channel-toolbar">
    <label
      ><span>${t("Receiving device")}</span
      >
      <select
        value=${deviceRequestName(receiver)}
        onChange=${(event) => {
          const device = receivers.find(
            (entry) => deviceRequestName(entry) === event.target.value,
          );
          setQueryParameters(
            {
              channel: null,
              find: null,
              receiver: device
                ? format.deviceLabel(device)
                : event.target.value,
            },
            { replace: false },
          );
        }}
      >
        ${receivers.map(
          (device) =>
            html`<option value=${deviceRequestName(device)}>
              ${device.online ? format.deviceLabel(device) : t("{device} (offline)", { device: format.deviceLabel(device) })}
            </option>`,
        )}
      </select>
    </label>
    <label><span>${t("Find a channel")}</span>
      <input
        type="search"
        aria-label=${t("Find a receiving channel")}
        placeholder=${t("Find a channel")}
        value=${filter}
        onInput=${(event) => setQueryParameters({ find: event.target.value })}
      />
    </label>
    </div>
    ${!receiver.online ? html`<p role="status">${t("Offline")}</p>` : null}
    <div class="routing-channel-head" aria-hidden="true"><span>#</span><span>${t("Receiving channel")}</span><span>${t("Source channel")}</span><span>${t("Transmitting device")}</span><span></span><span></span></div>
    <div class="routing-channel-rows">
      ${visible.map((channel) => {
        const source = channelSource(channel, contextExternalFlows.value);
        const pendingEntry =
          pendingSubscriptions.value[
            pendingKey(deviceRequestName(receiver), channel.number)
          ];
        const pending = pendingEntry?.applied ? undefined : pendingEntry;
        return html`<button
          type="button"
          class="routing-channel-row"
          key=${channel.number}
          disabled=${!receiver.online || Boolean(pending)}
          onClick=${() => setEditing(channel.number)}
          aria-label=${`${channel.name}: ${source ? t("{channel} from {device}", { channel: source.channel, device: source.device }) : t("Choose source")}`}
        >
          <span class="routing-channel-number"
            >${channel.number}</span
          >
          <strong class="routing-channel-name">${channel.name}</strong>
            <span class="routing-channel-source"
              >${pending ? t("Applying…") : source ? source.channel : t("Choose source")}</span
            >
            <span class="routing-channel-device">${source ? source.device : ""}</span>
          <span
            class=${`routing-channel-status state-${source ? source.tone : "none"}`}
            title=${source ? source.status : t("Not routed")}
          >
            <${Icon} name=${source ? (source.good ? "check" : "warning") : "plus"} />
          </span>
          <span class="routing-channel-action"><${Icon} name="chevron" /></span>
        </button>`;
      })}
      ${!visible.length ? html`<p>${t("No channels match this search.")}</p>` : null}
    </div>
    ${
      editing !== null && channels.some((channel) => channel.number === editing)
        ? html`<${RoutePicker}
            key=${`${deviceRequestName(receiver)}:${editing}`}
            receiver=${receiver}
            sourceDevices=${all}
            receiveChannelNumber=${editing}
            receiveChannelName=${channels.find((channel) => channel.number === editing).name}
            subscription=${channels.find((channel) => channel.number === editing).subscription}
            external=${channels.find((channel) => channel.number === editing).external}
            externalFlows=${contextExternalFlows.value}
            onClose=${() => setEditing(null)}
          />`
        : null
    }
  </section>`;
}
