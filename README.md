# NetAudio — unofficial Dante Controller alternative

NetAudio is an unofficial Dante Controller alternative for discovering,
routing, configuring, and monitoring Dante network audio devices. The project
provides open-source command-line tools, a web interface, a persistent daemon,
and a protocol library for Linux, macOS, and Windows.

NetAudio is a native Dante Controller alternative for iOS and iPadOS,
available now for iPhone and iPad through
[TestFlight](https://testflight.apple.com/join/GcuDerST). The app communicates
directly with Dante devices for live discovery, audio subscription routing,
device and channel configuration, live device metering, clock and status
monitoring, and diagnostics. Local direct-device control runs on the
phone or tablet without a separate computer, remote desktop session, or NetAudio
daemon. The app also supports Dante Domain Manager (DDM) networks and connections
to a NetAudio daemon.

[Website and iOS app](https://netaudio.app/) ·
[Install the CLI and web interface](#installation) ·
[Quick start](#quick-start)

## Interfaces and architecture

NetAudio serves both interactive device control and software automation. A
shared Rust protocol core implements Dante packet encoding and parsing for the
Python application and native iOS client.

| Interface | Use |
| --- | --- |
| Native iOS/iPadOS app | Discover, route, configure, and monitor devices from an iPhone or iPad using direct control or a NetAudio daemon. Available as a TestFlight beta. |
| Command-line interface (CLI) | Inspect devices, manage subscriptions and settings, apply presets, and integrate with scripts using structured JSON output. Supports direct device access and daemon integration. |
| Web interface | Control and monitor the network in a browser, served by the NetAudio daemon. |
| Background daemon | Maintain network discovery, device inventory, monitoring, event history, and control services across client sessions. |
| HTTP API and live events | Integrate network state and device control into other applications, with server-sent events (SSE) for live updates. |
| Protocol library | Use the Rust core directly or through its [C interface](https://github.com/chris-ritsen/network-audio-controller/blob/master/packages/netaudio-core/include/netaudio_core.h). |

The CLI and daemon run on Linux, macOS, and Windows. Automated checks cover all
three platforms, including native libraries and installed Python packages.

## Capabilities

- **Discovery and routing:** discover Dante devices and their receive/transmit
  channels, inspect subscription status, and add or remove audio subscriptions.
- **Device configuration:** device and channel names, sample rate, encoding,
  latency, analog gain, device locking, preferred clock leader, AES67 settings,
  and primary/secondary network configuration on supported devices.
- **Audio flows:** inspect receive and transmit flows, plan and manage supported
  native Dante multicast transmit flows, discover advertised AES67 audio
  streams, and subscribe compatible receivers to them.
- **Native audio reception:** record an existing native-v2 multicast PCM flow
  with `netaudio audio receive`. Supply its established sender, multicast
  destination, local interface address and format. Recordings preserve raw
  datagrams and sample timestamps alongside PCM WAVE files; discontinuities
  start separate files. This receives audio without changing device routes or
  playing it through local speakers. See `netaudio audio receive --help`.
  `netaudio audio inspect` reads the current packetization, latency and named
  clock-domain properties from an explicit device ARC endpoint.
  `netaudio audio receive-unicast` allocates one source flow using an explicit
  admitted session context, records it, and attempts one owned STOP. It preserves
  allocation outcomes and uncertain cleanup without retrying mutations. See
  `netaudio audio receive-unicast --help` for the required session fields.
  `netaudio virtual start` runs virtual devices that answer discovery and
  control requests with media off, on any platform. On Linux,
  `netaudio virtual start --configuration endpoint.json` runs the same
  device with audio: configurable channel counts and 48 kHz/24-bit network
  PCM, with native JACK ports or explicit WAVE adapters for local
  input/output. `netaudio audio serve --configuration endpoint.json` is the
  same command in the foreground. `netaudio audio clock-serve --socket PATH`
  shares one PTP transport among independent endpoint processes on the host.
  See [endpoint configuration and operating limits](docs/audio-endpoint.md).
  Broader Dante Controller and hardware interoperability remain unqualified.
- **Desktop video adapters (Linux X11):** `netaudio video share --desktop`
  captures a desktop or, with `--window`, one application window. A receiving
  `netaudio video listen` can display it fullscreen or feed an existing
  V4L2 loopback camera for OBS. Both commands use explicit peer addresses;
  see their `--help` for the connection options. These direct sessions are
  video-only. Dante Controller and NetAudio routing-inventory integration is
  still pending. The video build also requires SDL2; camera output requires
  an installed V4L2 loopback device. Press F to toggle fullscreen and Escape
  to close the viewer and session.
- **Configured H.264 reception:** `netaudio video receive --configuration
  session.json --output recording --duration 10` records a current, explicitly
  configured Studio-compatible stream as NV12 frames with source identities and
  local arrival/deadline metadata. Supply exact endpoints, RTP identity,
  compatible SPS/PPS, image format, authority expiry and finite limits. Supports
  progressive eight-bit 4:2:0 I/P pictures; automatic stream acquisition and
  synchronized display are not implemented. On Linux, build with `NETAUDIO_VIDEO=1` and
  GStreamer development libraries; runtime plugins must provide `h264parse`,
  `avdec_h264` and `videoconvert`. `netaudio video session-schema` prints the
  required JSON structure; see `netaudio video receive --help` for usage.
- **Configured H.264 transmission:** `netaudio video transmit --configuration
  source.json --input frames.bgra --output transmission --duration 10` encodes
  finite, tightly packed 1920×1080 BGRA frames at 30 fps and sends RTP to one
  explicitly configured unicast receiver. `netaudio video transmit-schema`
  describes the source configuration. Use `--prepare-only` first to obtain
  actual SPS/PPS in `parameters.json` without sending media. The video build
  also needs `openh264enc` and `rtph264pay`. Stream allocation, discovery and
  remote decoding/display verification remain separate.
- **Device metering and monitoring:** live signal levels, clock status, interface
  statistics and errors, device diagnostics, monitoring issues, and event
  history through the CLI, API, and browser.
- **Dante Domain Manager:** discover managed inventory and control supported
  settings on DDM-enrolled devices using configured credentials and operation
  permissions.
- **Presets and automation:** save and apply device/routing presets, map device
  identities, inspect application results, and consume structured output from
  scripts and other control systems.

Device capabilities and the selected control transport determine which
operations are available.

## Installation

### iOS and iPadOS (iPhone and iPad)

Install the native NetAudio iOS/iPadOS app through
[TestFlight](https://testflight.apple.com/join/GcuDerST). See
[netaudio.app](https://netaudio.app/) for app information and support.

### Linux, macOS, and Windows

Install the CLI, daemon, and web interface from PyPI:

```bash
uv tool install netaudio
```

Or with pip:

```bash
pip install netaudio
```

### Arch Linux

Install the [netaudio AUR package](https://aur.archlinux.org/packages/netaudio).

### Containers

The daemon, web interface and MCP server also run as a container image,
`s00pcan/netaudio`, for Linux hosts on the Dante network. Dante discovery,
heartbeats and metering need the host's network, so the container shares it
instead of getting its own. Docker Desktop on macOS and Windows runs
containers inside a virtual machine that cannot see Dante traffic.

With Docker:

```bash
docker run -d --name netaudio --network host --init --restart unless-stopped \
  -v netaudio:/var/lib/netaudio s00pcan/netaudio
docker exec netaudio netaudio device list
```

From a checkout of this repository,
`docker compose -f containers/compose.yaml up -d` does the same. Settings, the
TLS identity, presets and MCP sign-ins are kept in the `netaudio` volume. Pass
the options below with `-e`, or set them in `containers/.env` for Compose. The
`latest` tag is the newest release, and `edge` is built from every change to
`master`. To update, run `docker pull s00pcan/netaudio`, then remove and run
the container again; with Compose, `pull` and then `up -d`.

To build the image yourself, use
`docker compose -f containers/compose.yaml -f containers/compose.build.yaml up -d --build`.
One machine builds both architectures without emulation:
`docker buildx build --platform linux/amd64,linux/arm64 --file containers/Dockerfile .`

With systemd-nspawn (systemd 260 or newer), the same image runs without
Docker. Save these settings as `/etc/systemd/nspawn/netaudio.nspawn`; they are
also in `containers/netaudio.nspawn`:

```ini
[Exec]
Boot=no
KillSignal=TERM
Parameters=/usr/local/bin/netaudio daemon run
User=netaudio
WorkingDirectory=/var/lib/netaudio
Environment=HOME=/var/lib/netaudio
Environment=NETAUDIO_CONFIG=/var/lib/netaudio/config.toml
Environment=PYTHONUNBUFFERED=1
Environment=NOTIFY_SOCKET=
PrivateUsers=no
RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX AF_NETLINK

[Files]
Bind=/var/lib/netaudio

[Network]
Private=no
VirtualEthernet=no
```

Then name the container after this host, so the certificate, Bonjour name and
MCP address use the host's name, pull the image, and start it now and at boot:

```bash
sudo sed -i "/^\[Exec\]/a Hostname=$(hostnamectl hostname)" /etc/systemd/nspawn/netaudio.nspawn
sudo importctl pull-oci --class=machine docker.io/s00pcan/netaudio:latest netaudio
sudo install -d -o 10001 -g 10001 -m 0750 /var/lib/netaudio
sudo machinectl enable --now netaudio
journalctl -u systemd-nspawn@netaudio -f
```

To update, stop the container, pull again with `--force`, and start it:

```bash
sudo machinectl stop netaudio
sudo importctl pull-oci --force --class=machine docker.io/s00pcan/netaudio:latest netaudio
sudo machinectl start netaudio
```

Settings and state live in `/var/lib/netaudio` on the host, including
`config.toml`; add `Environment=` lines for the options below. To run CLI
commands inside the container, save this as `/usr/local/bin/netaudio` and use
`sudo netaudio device list`:

```sh
#!/bin/sh
exec nsenter --target "$(machinectl show netaudio --property=Leader --value)" --all \
  --setuid 10001 --setgid 10001 \
  env HOME=/var/lib/netaudio NETAUDIO_CONFIG=/var/lib/netaudio/config.toml netaudio "$@"
```

Container options, as environment variables:

| Variable | Purpose |
| --- | --- |
| `NETAUDIO_INTERFACE` | Network interfaces for Dante traffic, as names or IPv4 addresses separated by commas. Leave it unset to choose them in the web interface |
| `NETAUDIO_DAEMON_PORT` | Plain HTTP port, loopback only while HTTPS is on (default 4780) |
| `NETAUDIO_TLS_PORT` | HTTPS port for the web interface, apps and MCP (default 4781) |
| `NETAUDIO_TLS_CERTIFICATE`, `NETAUDIO_TLS_KEY` | Your own certificate and key, mounted into the container and readable by user 10001 |
| `NETAUDIO_TLS_NAMED_CERTIFICATE`, `NETAUDIO_TLS_NAMED_KEY` | A certificate and key served only to clients that ask for a name it covers |
| `NETAUDIO_NO_SSL` | `true` serves plain HTTP on the network instead of HTTPS |
| `REDIS_HOST`, `REDIS_PORT`, `REDIS_SOCKET`, `REDIS_DB`, `REDIS_PASSWORD` | Publish device state to this Redis server |

The host firewall must allow the HTTPS port from clients, and UDP from the
Dante network for discovery, heartbeats and metering.

### From source

A source checkout requires Python 3.10 or newer, `uv`, and a Rust toolchain:

```bash
uv sync
uv run netaudio --help
```

## Quick start

Start the daemon and open the web interface:

```bash
netaudio daemon start
netaudio daemon web --open
```

Use `netaudio --help` for the command list and `netaudio COMMAND --help` for
individual commands. From a source checkout, use `uv run netaudio`.

For example, inspect a device by name and request JSON output:

```bash
netaudio -n avio-usb-1 device show
netaudio --json -n avio-usb-1 device show
```

Use your device's name in place of `avio-usb-1`. Put device filters before the
command: `-n` matches names (including quoted patterns such as `'avio-*'`),
`-s` matches server names, `-m` matches MAC addresses, and `--host` selects an
IP address.

The CLI uses a running daemon when there is one. Without a daemon, each command
runs the same engine inside the command for as long as it lasts, without opening
a network port of its own.

To control a NetAudio server on another computer, name it with `--server` or
`NETAUDIO_SERVER`:

```bash
netaudio --server https://studio.local:4781 device list
```

A server that uses its own self-signed certificate is accepted when you also
give the fingerprint that `netaudio daemon web` prints on that server, with
`--server-certificate` or `NETAUDIO_SERVER_CERTIFICATE`. To keep the choice,
add it to the configuration file:

```toml
[client]
server = "https://studio.local:4781"
server_certificate = "AB:CD:..."
```

### Channels and routing

Channels use `tx:NUMBER` or `rx:NUMBER`; a channel name can replace the number.
For example, rename input 1 and connect output 1 of `stagebox` to it:

```bash
netaudio -n avio-usb-1 channel name rx:1 vocal-in
netaudio subscription add --tx tx:1@stagebox --rx rx:1@avio-usb-1
```

Remove that subscription with:

```bash
netaudio subscription remove --rx rx:1@avio-usb-1
```

### Presets

Save selected devices, then preview the saved settings before applying them:

```bash
netaudio -n 'avio-*' preset save stage
netaudio preset show stage
netaudio preset load stage
```

`preset show` reads current device state but makes no changes. Presets are XML
files in `presets/` beside the configuration file; use `preset list` to see them,
or supply an explicit `.xml` path. Saving over an existing file requires
`--force`.

### Configuration and troubleshooting

On a machine with more than one network, NetAudio uses every network
interface for Dante until you choose. Choose the interfaces under Settings
in the web interface, or from the command line:

```bash
netaudio daemon interfaces              # show the interfaces and which are used
netaudio daemon interfaces eth1         # use only eth1
netaudio daemon interfaces eth1 eth2    # use two Dante networks
netaudio daemon interfaces --all        # use every interface again
```

The choice is saved and takes effect without a restart. The web interface
stays reachable on every network whichever interfaces carry Dante. An
interface that is not connected yet can be chosen by name; NetAudio starts
using it when it appears.

To fix the choice instead, start the daemon with `--interface` or
`NETAUDIO_INTERFACE`, or set `interface = "eth1"` in the configuration
file and restart the daemon.

The daemon serves HTTPS on port 4781 with a self-signed certificate that it
creates and renews automatically. Plain HTTP on port 4780 stays available on
loopback for the local CLI and browser. `netaudio daemon web` lists the
addresses.

To use your own certificate or other ports, add these settings to the
configuration file shown by `netaudio config path` and restart the daemon:

```toml
[daemon]
tls_certificate = "/path/to/certificate.pem"
tls_key = "/path/to/private-key.pem"
tls_port = 4781
port = 4780
```

To also serve a certificate from a public authority, such as a wildcard
for your own domain, to browsers that ask for one of its names, add:

```toml
[daemon]
tls_named_certificate = "/path/to/fullchain.pem"
tls_named_key = "/path/to/private-key.pem"
```

Clients that connect by any other name, by address or without a name
keep getting the daemon's own certificate, so apps that already trust it
are unaffected. The daemon picks up renewed files without a restart.

To serve plain HTTP on the network instead, set `no_ssl = true` under
`[daemon]`.

The daemon serves the API and the web interface together. To serve the API
without the web interface, set `web = false` under `[daemon]`. To serve only
the web interface on one computer and have it use the daemon on another, name
that daemon as the backend:

```toml
[daemon]
backend = "https://studio.local:4781"
backend_certificate = "AB:CD:..."
```

`backend_certificate` is the fingerprint that `netaudio daemon web` prints on
the backend, and is needed only when the backend uses its own self-signed
certificate. A daemon with a backend does not talk to Dante devices itself.

The daemon can publish device state to Redis for other programs. Install
`netaudio[redis]` and name the server; without a `[redis]` section the daemon
does not use Redis:

```toml
[redis]
host = "localhost"
port = 6379
```

The daemon keeps its event journal in memory, up to 128 MB, deleting the
oldest events as new ones are recorded. The journal starts empty each
time the daemon starts. To change the size, to also delete events older
than a number of days, or to save the journal on disk, set any of these
under `[daemon]`:

```toml
[daemon]
event_journal_age_limit_days = 30
event_journal_size_limit_megabytes = 512
event_journal_storage = "disk"
```

A journal saved on disk is kept under 256 MB unless a size limit is set,
and there a size limit of 0 keeps every event. Without
`event_journal_storage = "disk"`, a journal saved by an earlier version
is removed from disk. `event_history_limit` only sets how many events
one read returns.

The daemon follows this computer's JACK and PulseAudio audio only when
`host_audio = true` is set under `[daemon]` and JACK or PulseAudio is
installed.

`netaudio config path` shows which configuration file is used. For a DDM
network, `netaudio ddm login --default` guides you through connecting to a
server and choosing a domain.

Use `netaudio daemon status` to check the daemon and `netaudio daemon logs -f`
to follow its logs. Logs default to warnings and errors. To run in the
foreground with detailed logging, stop the background daemon first:

```bash
netaudio daemon stop
netaudio --log-level DEBUG daemon run
```

The browser's Events page keeps recent events and issues in memory. Restarting
the daemon clears them. Use `netaudio events export --file events.json` to save
the current event history before restarting.

## Development

The project develops an independent implementation and understanding of Dante
control protocols. Protocol work is recorded in reviewed source, focused tests,
and evidence records identifying observed behavior and remaining unknowns.
Research tooling is separate from normal application use.

Run the shared local/CI checks for the current host, using installed dependencies:

```bash
make check-local
```

This incrementally builds the Rust core and checks the native ABI, generated
interfaces, formatting, lint and types. The run has a five-minute total limit.
Its printed report path contains results, per-check logs, source identity, and
the tested library digest. Failed checks stop the run; timeouts are incomplete.

Run only source-quality/native checks or select another check group:

```bash
make quality
.venv/bin/python scripts/check_project.py --scope native --offline
.venv/bin/python scripts/check_project.py --scope webapp --offline
```

The manually dispatched
[CI workflow](https://github.com/chris-ritsen/network-audio-controller/blob/master/.github/workflows/quality.yml)
uses the same check commands. Browser tests and installed-wheel/platform
matrices are separate, explicitly selected checks.

`make audit` checks `uv.lock` and the Rust core's `Cargo.lock` for known
vulnerabilities, and `make audit-fix` upgrades the affected packages and audits
again. The daily
[security workflow](https://github.com/chris-ritsen/network-audio-controller/blob/master/.github/workflows/security.yml)
runs the same audit on `master` and the latest release, and rebuilds the
published container images when their Python base image is updated.

## Project background

NetAudio is an independent interoperability project and is not affiliated with
or endorsed by Audinate.

The project grew out of packet capture replay and modification experiments
first written up in a
[Gearspace discussion](https://gearspace.com/board/music-computers/1221989-dante-routing-without-dante-controller-possible.html).
