import { api } from "./api.js";
import { Button } from "./components.js";
import { t } from "./i18n.js";
import { Icon } from "./icons.js";
import * as format from "./format.js";
import {
  html,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "./lib/preact.js";
import {
  deviceRequestName,
  markExternalPending,
  scopedDevices as devices,
} from "./store.js";
import { runAction } from "./actions.js";
import {
  externalSourceKey,
  externalStreamLabel,
  externalSubscriptionRequest,
} from "./external-sources.js";
import { selfConnectionTargetState } from "./self-connection.js";

function transmitterEntries(sourceDevices) {
  const entries = [];
  for (const device of sourceDevices) {
    const channels = device.channels ? device.channels.transmitters || {} : {};
    for (const number of format.sortedChannelNumbers(channels)) {
      const channel = channels[number];
      if (!channel || !channel.name) {
        continue;
      }
      entries.push({
        channelName: channel.name,
        channelNumber: number,
        device,
        deviceLabel: format.deviceLabel(device),
        online: device.online,
      });
    }
  }
  return entries;
}

function externalEntries(flows) {
  const entries = [];
  for (const flow of Object.values(flows || {})) {
    if (
      !flow.routable ||
      typeof flow.session_id !== "string" ||
      !/^\d+$/.test(flow.session_id) ||
      !(Date.parse(flow.expires_at) > Date.now()) ||
      !Number.isInteger(flow.channel_count) ||
      flow.channel_count < 1 ||
      flow.channel_count > 65535
    ) {
      continue;
    }
    const sourceKey = externalSourceKey(flow);
    const deviceLabel = externalStreamLabel(flow, flow.source_ipv4);
    for (let slot = 1; slot <= flow.channel_count; slot += 1) {
      entries.push({
        external: true,
        channelName: t("Channel {number}", { number: slot }),
        deviceLabel,
        flow,
        online: true,
        slot,
        sourceKey,
      });
    }
  }
  return entries;
}

export function RoutePicker({
  onClose,
  receiver,
  receiveChannelNumber,
  receiveChannelName,
  subscription,
  external,
  externalFlows,
  sourceDevices,
}) {
  const dialog = useRef(null);
  const input = useRef(null);
  const [query, setQuery] = useState("");
  const [highlighted, setHighlighted] = useState(0);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");

  const requestName = deviceRequestName(receiver);
  const receiveChannel = receiver.channels?.receivers?.[receiveChannelNumber];
  const entries = useMemo(
    () => [
      ...transmitterEntries(
        sourceDevices || format.sortedDevices(devices.value),
      ).filter(
        (entry) =>
          entry.online &&
          selfConnectionTargetState(receiver, receiveChannel, entry.device)
            .allowed,
      ),
      ...externalEntries(externalFlows),
    ],
    [sourceDevices, devices.value, receiver, receiveChannel, externalFlows],
  );
  const routed = Boolean(
    (subscription?.tx_device && subscription?.tx_channel) || external,
  );
  const isCurrent = (entry) =>
    entry.external
      ? !subscription?.tx_device &&
        external?.sourceKey === entry.sourceKey &&
        external?.identity.flow_slot === entry.slot
      : subscription?.tx_channel === entry.channelName &&
        subscription?.tx_device === entry.deviceLabel;
  const needle = query.trim().toLowerCase();
  const results = entries.filter(
    (entry) =>
      !needle ||
      `${entry.channelName} ${entry.deviceLabel}`
        .toLowerCase()
        .includes(needle),
  );
  const activeIndex = Math.min(highlighted, Math.max(results.length - 1, 0));

  useLayoutEffect(() => {
    if (dialog.current && !dialog.current.open) {
      dialog.current.showModal();
      if (input.current && window.innerWidth > 900) {
        input.current.focus();
      }
    }
  }, []);

  const applyExternal = async (entry) => {
    if (busy || !receiver.online) return;
    setError("");
    setBusy(true);
    const result = await runAction(
      t("Route external audio to {device} {channel}", {
        device: format.deviceLabel(receiver),
        channel: receiveChannelName || receiveChannelNumber,
      }),
      () =>
        api.subscribeExternal(
          externalSubscriptionRequest(
            { flow: entry.flow, number: entry.slot },
            requestName,
            receiveChannelNumber,
          ),
        ),
    );
    setBusy(false);
    if (!result.ok) {
      setError(result.error.message);
      return;
    }
    if (result.result.arc_effective_state_confirmed !== true) {
      markExternalPending(
        requestName,
        receiveChannelNumber,
        entry.sourceKey,
        entry.slot,
      );
    }
    onClose();
  };

  const apply = async (entry) => {
    if (entry.external) {
      await applyExternal(entry);
      return;
    }
    const target = selfConnectionTargetState(
      receiver,
      receiveChannel,
      entry.device,
    );
    if (busy || !entry.online || !receiver.online || !target.allowed) return;
    setError("");
    setBusy(true);
    const result = await runAction(
      t(
        "route {transmitterChannel}@{transmitterDevice} to {receiverDevice} channel {receiverChannel}",
        {
          transmitterChannel: entry.channelName,
          transmitterDevice: entry.deviceLabel,
          receiverDevice: format.deviceLabel(receiver),
          receiverChannel: receiveChannelNumber,
        },
      ),
      () =>
        api.subscribe({
          rx_channel: receiveChannelNumber,
          rx_device: requestName,
          tx_channel: entry.channelName,
          tx_device: entry.deviceLabel,
        }),
    );
    setBusy(false);
    if (result.ok) onClose();
    else setError(result.error.message);
  };

  const clear = async () => {
    if (busy || !receiver.online) return;
    setError("");
    setBusy(true);
    const result = await runAction(
      t("unsubscribe {device} channel {channel}", {
        device: format.deviceLabel(receiver),
        channel: receiveChannelNumber,
      }),
      () =>
        api.unsubscribe({
          rx_channel: receiveChannelNumber,
          rx_device: requestName,
        }),
    );
    setBusy(false);
    if (result.ok) onClose();
    else setError(result.error.message);
  };

  const onKeyDown = (event) => {
    if (event.key === "Escape") {
      event.preventDefault();
      event.stopPropagation();
      if (!busy) onClose();
      return;
    }
    if (event.key === "ArrowDown") {
      event.preventDefault();
      setHighlighted((value) => Math.min(value + 1, results.length - 1));
      return;
    }
    if (event.key === "ArrowUp") {
      event.preventDefault();
      setHighlighted((value) => Math.max(value - 1, 0));
      return;
    }
    if (event.key === "Enter" && results[activeIndex]) {
      event.preventDefault();
      apply(results[activeIndex]);
    }
  };

  return html`
    <dialog class="modal modal-middle source-picker" aria-labelledby="source-picker-title" ref=${dialog} onClose=${onClose}
      onClick=${(event) => {
        if (!busy && event.target === event.currentTarget) onClose();
      }}
      onCancel=${(event) => {
        if (busy) event.preventDefault();
        else onClose();
      }}>
      <div class="modal-box source-picker-box">
      <header class="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h2 id="source-picker-title" class="text-lg font-semibold">${t("Choose source")}</h2>
          <div class="route-picker-subtitle">
            ${format.deviceLabel(receiver)} · ${receiveChannelName || t("Channel {number}", { number: receiveChannelNumber })}
          </div>
        </div>
        <div class="toolbar">
          ${
            routed
              ? html`<${Button} variant="danger" disabled=${busy || !receiver.online} onClick=${clear}>${t("Disconnect")}<//>`
              : null
          }
          <${Button} disabled=${busy} onClick=${onClose}>${t("Done")}<//>
        </div>
      </header>
      ${error ? html`<div role="alert" class="alert alert-error"><${Icon} name="warning" /><span>${error}</span></div>` : null}
      <input
        ref=${input}
        type="text"
        class="input input-bordered w-full min-h-11"
        aria-label=${t("Find a source device or channel")}
        placeholder=${t("Filter transmit channels")}
        value=${query}
        onInput=${(event) => {
          setQuery(event.target.value);
          setHighlighted(0);
        }}
        onKeyDown=${onKeyDown}
      />
      <div class="source-picker-results">
        ${
          results.length === 0
            ? html`<div class="palette-empty">${t("No matching transmit channels.")}</div>`
            : results.map((entry, index) => {
                const active = isCurrent(entry);
                return html`
                <button type="button" disabled=${busy || !receiver.online}
                  key=${entry.external ? `${entry.sourceKey}/${entry.slot}` : `${entry.deviceLabel}/${entry.channelName}`}
                  class=${`source-picker-entry${active ? " current" : ""}`}
                  aria-current=${active ? "true" : null}
                  onPointerEnter=${() => setHighlighted(index)}
                  onClick=${() => apply(entry)}
                >
                  <span class="flex-1 min-w-0 break-words"><strong class="block">${entry.channelName}</strong><span class="block font-normal">${entry.deviceLabel}</span></span>
                  ${active ? html`<span class="source-picker-current">${t("Current")}</span>` : null}
                </button>
              `;
              })
        }
      </div>
      </div>
    </dialog>
  `;
}
