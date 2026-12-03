import { Notice, Panel } from "../components.js";
import { api } from "../api.js";
import * as format from "../format.js";
import { t } from "../i18n.js";
import { html, useEffect, useRef, useState } from "../lib/preact.js";
import { setQueryParameters } from "../router.js";
import { connectionState, events } from "../store.js";

const JOURNAL_KINDS = [
  "clock_role_changed",
  "clock_status_changed",
  "setting_changed",
];

const JOURNAL_PAGE_SIZE = 200;

const SEVERITY_LABELS = {
  error: t("Error"),
  info: t("Information"),
  warning: t("Warning"),
};

const SEVERITY_RANK = { info: 0, warning: 1, error: 2 };

function isLeader(role) {
  return String(role || "").toLowerCase() === "leader";
}

function danteEvents(entry) {
  const device = entry.device_name || entry.server_name || "";
  const before = entry.previous_value;
  const after = entry.current_value;
  const event = (name, severity, description) => ({
    description,
    device,
    key: `${entry.sequence}:${name}`,
    name: t(name),
    severity,
    timestamp: entry.timestamp,
  });
  if (!before || !after) return [];
  if (entry.kind === "clock_status_changed") {
    const found = [];
    if (
      before.synchronization === "synchronized" &&
      after.synchronization === "lost"
    ) {
      found.push(
        event(
          "Clock Sync Unlocked",
          "error",
          t("{device} lost clock sync.", { device }),
        ),
      );
    }
    if (
      before.synchronization === "lost" &&
      after.synchronization === "synchronized"
    ) {
      found.push(
        event(
          "Clock Sync Locked",
          "error",
          t("{device} regained clock sync.", { device }),
        ),
      );
    }
    if (
      Number.isInteger(before.mute_flags) &&
      Number.isInteger(after.mute_flags)
    ) {
      if (!before.mute_flags && after.mute_flags)
        found.push(
          event("Audio Mute", "error", t("{device} was muted.", { device })),
        );
      if (before.mute_flags && !after.mute_flags)
        found.push(
          event(
            "Audio Unmute",
            "error",
            t("{device} was unmuted.", { device }),
          ),
        );
    }
    return found;
  }
  if (entry.kind === "clock_role_changed") {
    if (!isLeader(before) && isLeader(after)) {
      return [
        event(
          "Elevation to Clock Leader",
          "error",
          t("{device} is now the clock leader.", { device }),
        ),
      ];
    }
    if (isLeader(before) && !isLeader(after)) {
      return [
        event(
          "Demotion from Clock Leader",
          "info",
          t("{device} is no longer the clock leader.", { device }),
        ),
      ];
    }
    return [];
  }
  if (
    entry.kind === "setting_changed" &&
    typeof before.is_locked === "boolean" &&
    typeof after.is_locked === "boolean"
  ) {
    return after.is_locked
      ? [event("Device Locked", "info", t("{device} was locked.", { device }))]
      : [
          event(
            "Device Unlocked",
            "info",
            t("{device} was unlocked.", { device }),
          ),
        ];
  }
  return [];
}

function SeverityIcon({ severity }) {
  const label = SEVERITY_LABELS[severity] || t("Unknown");
  return html`
    <span
      class="event-severity-icon ${severity || "unknown"}"
      title=${label}
      aria-label=${label}
      >${severity === "error" ? "×" : severity === "warning" ? "!" : "i"}</span
    >
  `;
}

function saveLog(entries) {
  const lines = entries.map((event) =>
    [
      format.timestamp(event.timestamp),
      event.device,
      SEVERITY_LABELS[event.severity],
      event.name,
      event.description,
    ].join("\t"),
  );
  const blob = new Blob([`${lines.join("\n")}\n`], { type: "text/plain" });
  const link = document.createElement("a");
  const timestamp = new Date()
    .toISOString()
    .replaceAll(":", "-")
    .replace(/\.\d{3}Z$/, "Z");
  const url = URL.createObjectURL(blob);
  link.href = url;
  link.download = `netaudio-events-${timestamp}.log`;
  document.body.append(link);
  link.click();
  link.remove();
  URL.revokeObjectURL(url);
}

function EventDetails({ event }) {
  return html`
    <section class="event-detail-panel selectable-content" aria-label=${t("Event details")}>
      <div class="event-detail-heading">
        <h3>${event.name}</h3>
        <${SeverityIcon} severity=${event.severity} />
      </div>
      <p>${event.description}</p>
    </section>
  `;
}

function journalPage(beforeSequence) {
  const filter = { kind: JOURNAL_KINDS.join(","), limit: JOURNAL_PAGE_SIZE };
  if (beforeSequence) filter.before_sequence = beforeSequence;
  return api.getEventJournal(filter);
}

function latestStreamedSequence() {
  return (
    events.value.find((entry) => entry.payload?.event === "monitoring_event")
      ?.payload?.journal_event?.sequence || 0
  );
}

function streamedSince(sequence) {
  const found = [];
  for (const entry of events.value) {
    if (entry.payload?.event !== "monitoring_event") continue;
    const journalEvent = entry.payload.journal_event;
    if (!journalEvent || journalEvent.sequence <= sequence) break;
    if (JOURNAL_KINDS.includes(journalEvent.kind)) found.push(journalEvent);
  }
  return found;
}

function EventLog({ query }) {
  const [journal, setJournal] = useState({
    events: [],
    olderBefore: null,
    recorded: false,
  });
  const [error, setError] = useState(null);
  const minimumSeverity =
    SEVERITY_RANK[query.severity] === undefined ? "info" : query.severity;
  const filter = query.search || "";
  const selectedKey = query.event || null;
  const setSelectedKey = (key) => setQueryParameters({ event: key });
  const [clearing, setClearing] = useState(false);
  const end = useRef(null);
  const loaded = useRef(false);
  const streamFloor = useRef(0);
  const streamOpen = connectionState.value === "open";
  const latestJournalSequence = latestStreamedSequence();

  useEffect(() => {
    if (!streamOpen && loaded.current) return undefined;
    let disposed = false;
    streamFloor.current = latestStreamedSequence();
    journalPage().then(
      (page) => {
        if (disposed) return;
        const stored = Array.isArray(page?.events) ? page.events : [];
        const newest = Math.max(stored[0]?.sequence || 0, streamFloor.current);
        loaded.current = true;
        setJournal({
          events: [...streamedSince(newest), ...stored],
          olderBefore: page?.next_before_sequence || null,
          recorded: Boolean(page?.recorded_since),
        });
        setError(null);
      },
      (failure) => {
        if (!disposed) setError(failure.message);
      },
    );
    return () => {
      disposed = true;
    };
  }, [streamOpen]);

  useEffect(() => {
    setJournal((held) => {
      const arrived = streamedSince(
        Math.max(held.events[0]?.sequence || 0, streamFloor.current),
      );
      const recorded =
        held.recorded || latestJournalSequence > streamFloor.current;
      if (!arrived.length && recorded === held.recorded) return held;
      return { ...held, events: [...arrived, ...held.events], recorded };
    });
  }, [latestJournalSequence]);

  useEffect(() => {
    const target = end.current;
    const olderBefore = journal.olderBefore;
    if (!target || !olderBefore) return undefined;
    let disposed = false;
    const observer = new IntersectionObserver((records) => {
      if (!records.some((record) => record.isIntersecting)) return;
      observer.disconnect();
      journalPage(olderBefore).then(
        (page) => {
          if (disposed) return;
          setJournal((held) =>
            held.olderBefore === olderBefore
              ? {
                  ...held,
                  events: [
                    ...held.events,
                    ...(Array.isArray(page?.events) ? page.events : []),
                  ],
                  olderBefore: page?.next_before_sequence || null,
                }
              : held,
          );
          setError(null);
        },
        (failure) => {
          if (!disposed) setError(failure.message);
        },
      );
    });
    observer.observe(target);
    return () => {
      disposed = true;
      observer.disconnect();
    };
  }, [journal.olderBefore]);

  const entries = journal.events.flatMap(danteEvents);
  const minimumRank = SEVERITY_RANK[minimumSeverity];
  const needle = filter.trim().toLowerCase();
  const visible = entries.filter((event) => {
    if (SEVERITY_RANK[event.severity] < minimumRank) return false;
    if (!needle) return true;
    return `${event.device} ${event.name} ${event.description}`
      .toLowerCase()
      .includes(needle);
  });
  const selected = visible.find((event) => event.key === selectedKey);
  const toggle = (event) => {
    if (String(globalThis.getSelection?.() || "")) return;
    setSelectedKey(event.key === selectedKey ? null : event.key);
  };

  const clear = async () => {
    if (!window.confirm(t("Clear all events?"))) return;
    setClearing(true);
    try {
      await api.clearEventJournal();
      streamFloor.current = latestStreamedSequence();
      setJournal({ events: [], olderBefore: null, recorded: false });
      setSelectedKey(null);
      setError(null);
    } catch (failure) {
      setError(failure.message);
    } finally {
      setClearing(false);
    }
  };

  return html`
    <${Panel} title=${t("Event log")} wide>
      ${error ? html`<${Notice}>${t(error)}<//>` : null}
      <div class="event-log">
      <div class="table-wrapper event-log-table-wrapper">
        <table class="data event-log-table" aria-label=${t("Event log")}>
          <thead>
            <tr>
              <th><span class="sr-only">${t("Severity")}</span></th>
              <th>${t("Timestamp")}</th>
              <th>${t("Device Name")}</th>
              <th>${t("Event")}</th>
            </tr>
          </thead>
          <tbody>
            ${visible.map((event) => {
              const active = event.key === selectedKey;
              return html`<tr
                key=${event.key}
                class=${active ? "active" : ""}
                tabindex="0"
                aria-selected=${active ? "true" : "false"}
                onClick=${() => toggle(event)}
                onKeyDown=${(keyEvent) => {
                  if (keyEvent.key !== "Enter" && keyEvent.key !== " ") return;
                  keyEvent.preventDefault();
                  toggle(event);
                }}
              >
                <td class="event-severity-cell" data-label=${t("Severity")}>
                  <${SeverityIcon} severity=${event.severity} />
                </td>
                <td class="event-timestamp" data-label=${t("Timestamp")}>${format.timestamp(event.timestamp)}</td>
                <td class="event-device" data-label=${t("Device Name")}>${event.device}</td>
                <td class="event-message" data-label=${t("Event")}>${event.name}</td>
              </tr>`;
            })}
          </tbody>
        </table>
        ${
          journal.olderBefore
            ? html`<div class="event-log-end" ref=${end}></div>`
            : null
        }
      </div>
      <div class="event-log-controls">
        <label class="event-severity-filter">
          <span>${t("Show")}</span>
          <select
            aria-label=${t("Minimum severity")}
            value=${minimumSeverity}
            onChange=${(event) =>
              setQueryParameters({
                event: null,
                severity:
                  event.target.value === "info" ? null : event.target.value,
              })}
          >
            <option value="info">${t("All Events")}</option>
            <option value="warning">${t("Warnings and Errors")}</option>
            <option value="error">${t("Errors Only")}</option>
          </select>
        </label>
        <input
          type="search"
          class="event-log-search"
          aria-label=${t("Search event log")}
          placeholder=${t("Search device or event")}
          value=${filter}
          onInput=${(event) => setQueryParameters({ event: null, search: event.target.value })}
        />
        <div class="event-log-actions">
          <button type="button" class="btn btn-sm" disabled=${!entries.length} onClick=${() => saveLog(entries)}>
            ${t("Save")}
          </button>
          <button
            type="button"
            class="btn btn-sm"
            disabled=${!(journal.recorded || journal.events.length) || clearing}
            aria-busy=${clearing ? "true" : null}
            onClick=${clear}
          >
            ${clearing ? t("Clearing…") : t("Clear")}
          </button>
        </div>
      </div>
      ${selected ? html`<${EventDetails} event=${selected} />` : null}
      </div>
    <//>
  `;
}

function EventsView({ location }) {
  return html`<${EventLog} query=${location.query} />`;
}

export const eventsView = {
  filters: false,
  component: EventsView,
  id: "events",
  label: t("Events"),
};
