import { t } from "./i18n.js";
import { inventoryReady, removeForgottenDevices } from "./store.js";

export class ApiError extends Error {
  constructor(message, status, payload) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.payload = payload;
  }
}

async function fetchTransport(method, path, body) {
  const options = { method, headers: { Accept: "application/json" } };
  if (body instanceof Blob) {
    options.headers["Content-Type"] = "application/octet-stream";
    options.body = body;
  } else if (body !== undefined) {
    options.headers["Content-Type"] = "application/json";
    options.body = JSON.stringify(body);
  }
  const response = await fetch(path, options);
  const raw = await response.text();
  let payload = null;
  if (raw) {
    try {
      payload = JSON.parse(raw);
    } catch (error) {
      throw new ApiError(
        t("{method} {path} returned invalid JSON: {raw}", {
          method,
          path,
          raw,
        }),
        response.status,
        raw,
      );
    }
  }
  return { status: response.status, payload };
}

let transport = fetchTransport;

export function setRequestTransport(next) {
  transport = next;
}

async function request(method, path, body) {
  if (
    method !== "GET" &&
    ![
      "/presets/preview",
      "/metering/stop",
      "/ddm/login",
      "/ddm/logout",
      "/ddm/context",
      "/ddm/domains",
      "/device-lock-key/dante-controller",
      "/device-lock-key/installer",
      "/settings/monitoring",
      "/settings/network",
      "/event-journal",
    ].includes(path) &&
    !inventoryReady.value
  ) {
    throw new ApiError(
      t("Waiting for live device inventory. Try again when connected."),
      409,
      null,
    );
  }
  const { status, payload } = await transport(method, path, body);
  if (status < 200 || status >= 300) {
    const message =
      payload && payload.error
        ? payload.error
        : t("{method} {path} failed with {status}", { method, path, status });
    throw new ApiError(message, status, payload);
  }
  return payload;
}

function get(path) {
  return request("GET", path);
}

function post(path, body = {}) {
  return request("POST", path, body);
}

async function remove(path) {
  const result = await request("DELETE", path);
  removeForgottenDevices(result.forgotten || []);
  return result;
}

function destroy(path) {
  return request("DELETE", path);
}

export const api = {
  applyRoutes: (routes) => post("/subscriptions/apply", { routes }),
  deviceControls: (
    device,
    action,
    category,
    requested,
    confirm_clear = false,
  ) =>
    post("/device-controls", {
      device,
      action,
      category,
      requested,
      confirm_clear,
    }),
  savePreset: (body) => post("/presets/save", body),
  previewPreset: (body) => post("/presets/preview", body),
  loadPreset: (body) => post("/presets/load", body),
  getDevices: (context) =>
    get(`/devices${context ? `?context=${encodeURIComponent(context)}` : ""}`),
  getDevice: (name, context) =>
    get(
      `/devices/${encodeURIComponent(name)}${context ? `?context=${encodeURIComponent(context)}` : ""}`,
    ),
  getInterfaces: (name) => get(`/interfaces/${encodeURIComponent(name)}`),
  getRedundancy: (name) => get(`/redundancy/${encodeURIComponent(name)}`),
  setRedundancy: (body) => post("/redundancy", body),
  getLockStatus: (name) => get(`/lock-status/${encodeURIComponent(name)}`),
  getShureDevices: () => get("/shure/devices"),
  getShureDevice: (identifier) =>
    get(`/shure/devices/${encodeURIComponent(identifier)}`),
  setShureValue: (body) => post("/shure/set", body),
  getManagedDevices: (context) =>
    get(
      `/ddm/devices${context ? `?context=${encodeURIComponent(context)}` : ""}`,
    ),
  getManagedDomains: (context) =>
    get(
      `/ddm/domains${context ? `?context=${encodeURIComponent(context)}` : ""}`,
    ),
  getManagedStatus: () => get("/ddm/status"),
  getConnections: () => get("/ddm/connections"),
  getSettings: () => get("/settings"),
  readInstalledLockKey: () => post("/device-lock-key/dante-controller"),
  readInstallerLockKey: (file) => post("/device-lock-key/installer", file),
  setDanteInterfaces: (interfaces) => post("/settings/network", { interfaces }),
  setMonitoringPort: (port) => post("/settings/monitoring", { port }),
  loginDdm: (body) => post("/ddm/login", body),
  logoutDdm: (server) => post("/ddm/logout", { server }),
  setDdmEnrollment: (body) => post("/ddm/enrollment", body),
  createDdmDomain: (server, name) => post("/ddm/domains", { server, name }),
  selectDdmContext: (body) => post("/ddm/context", body),
  getMeteringCache: () => get("/metering/cache"),
  getMeteringSnapshot: (name) =>
    get(`/metering/snapshot/${encodeURIComponent(name)}`),
  getEventJournal: (filter) =>
    get(`/event-journal?${new URLSearchParams(filter)}`),
  clearEventJournal: () => destroy("/event-journal"),
  getTransmitFlows: (device) =>
    get(`/transmit-flows/${encodeURIComponent(device)}`),
  planTransmitFlow: (device, specification) =>
    post("/transmit-flows/plan", { device, specification }),
  createTransmitFlow: (device, specification) =>
    post("/transmit-flows/create", { device, specification, confirmed: true }),
  deleteTransmitFlow: (device, flowId) =>
    post("/transmit-flows/delete", {
      device,
      flow_id: flowId,
      confirmed: true,
    }),

  forgetDevice: (name) => remove(`/devices/${encodeURIComponent(name)}`),

  subscribe: (body) => post("/subscribe", body),
  subscribeExternal: (body) => post("/external-flows/subscribe", body),
  unsubscribe: (body) => post("/unsubscribe", body),
  identify: (device) => post("/identify", { device }),
  renameDevice: (device, name) => post("/rename-device", { device, name }),
  renameChannel: (device, channelType, channelNumber, name) =>
    post("/rename-channel", {
      device,
      channel_type: channelType,
      channel_number: channelNumber,
      name,
    }),
  setLatency: (device, latency) => post("/set-latency", { device, latency }),
  lock: (device, pin) => post("/lock", { device, pin }),
  unlock: (device, pin) => post("/unlock", { device, pin }),
  refresh: (device) => post("/refresh", device ? { device } : {}),
  setSampleRate: (device, sampleRate) =>
    post("/set-sample-rate", { device, sample_rate: sampleRate }),
  setEncoding: (device, encoding) =>
    post("/set-encoding", { device, encoding }),
  setGain: (device, channelNumber, gainLevel, deviceType) =>
    post("/set-gain", {
      device,
      channel_number: channelNumber,
      gain_level: gainLevel,
      device_type: deviceType || "",
    }),
  setAes67: (device, enabled) => post("/set-aes67", { device, enabled }),
  setAes67MulticastPrefix: (device, prefix) =>
    post("/set-aes67-multicast-prefix", { device, prefix }),
  setSampleRatePullup: (device, rawValue) =>
    post("/set-sample-rate-pullup", { device, raw_value: rawValue }),
  setPreferredLeader: (device, preferred) =>
    post("/set-preferred-leader", { device, preferred }),
  setClockSource: (device, clockSource) =>
    post("/set-clock-source", { device, clock_source: clockSource }),
  setClockSubdomain: (device, subdomain) =>
    post("/set-clock-subdomain", { device, subdomain }),
  setClockConfiguration: (device, changes) =>
    post("/set-clock-configuration", { device, changes }),
  refreshClock: (device) => post("/refresh-clock", { device }),
  reboot: (device) => post("/reboot", { device }),
  setInterface: (body) => post("/interface", body),
  startMetering: (device, clientId) =>
    post("/metering/start", { device, client_id: clientId }),
  stopMetering: (device, clientId) =>
    post("/metering/stop", { device, client_id: clientId }),
  reportUnresponsive: (device) => post("/report-unresponsive", { device }),
  managedGraphql: (query, variables, operationName, context) =>
    post("/ddm/graphql", {
      query,
      variables,
      operation_name: operationName,
      context,
    }),
  managedRefresh: (context) => post("/ddm/refresh", context ? { context } : {}),
  shutdown: () => post("/shutdown", {}),
};
