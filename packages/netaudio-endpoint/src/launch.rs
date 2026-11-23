use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use netaudio_core::native_audio::endpoint_control::Profile;
use netaudio_core::protocol::MULTICAST_GROUP_HEARTBEAT;
use netaudio_endpoint::virtual_endpoint::runtime::{Configuration, Description, Server, Summary};
use tokio::sync::watch;

const MAXIMUM_DEVICES: u16 = 16;
const MAXIMUM_FLOW_SLOTS: u16 = 8;
const READINESS_TIMEOUT: Duration = Duration::from_secs(10);

pub struct Shape {
    pub address: Option<Ipv4Addr>,
    pub count: u16,
    pub manufacturer: String,
    pub model: String,
    pub name: String,
    pub receive_channels: u16,
    pub sample_rate: u32,
    pub transmit_channels: u16,
}

pub struct Readiness {
    pub port: u16,
    pub token: String,
}

#[derive(serde::Serialize)]
struct Device {
    mac: String,
    name: String,
    ports: [u16; 4],
}

#[derive(serde::Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Report<'a> {
    Error {
        error: String,
        pid: u32,
        token: &'a str,
    },
    Ready {
        devices: &'a [Device],
        pid: u32,
        token: &'a str,
    },
}

fn routed_address() -> Result<Ipv4Addr> {
    let probe = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))?;
    let group: Ipv4Addr = MULTICAST_GROUP_HEARTBEAT.parse()?;
    probe.connect((group, 1)).context("find the address that reaches the Dante network")?;

    match probe.local_addr()? {
        SocketAddr::V4(local) => Ok(*local.ip()),
        SocketAddr::V6(_) => bail!("the route to the Dante network is not IPv4"),
    }
}

fn interface_name(address: Ipv4Addr) -> Result<String> {
    if_addrs::get_if_addrs()
        .context("enumerate network interfaces")?
        .into_iter()
        .find(|interface| interface.ip() == IpAddr::V4(address))
        .map(|interface| interface.name)
        .with_context(|| format!("{address} is not an address of this computer"))
}

pub fn configurations(shape: Shape) -> Result<Vec<Configuration>> {
    if shape.count == 0 || shape.count > MAXIMUM_DEVICES {
        bail!("count must be from 1 through {MAXIMUM_DEVICES}");
    }

    let mut profile = Profile {
        flow_slots: shape.transmit_channels.max(shape.receive_channels).min(MAXIMUM_FLOW_SLOTS),
        receive_channels: shape.receive_channels,
        sample_rate: shape.sample_rate,
        transmit_channels: shape.transmit_channels,
        ..Profile::default()
    };
    profile.frames_per_packet = profile.minimum_frames_per_packet();
    let address = match shape.address {
        Some(address) => address,
        None => routed_address()?,
    };
    let interface = interface_name(address)?;

    Ok((0..shape.count)
        .map(|index| {
            let name = if index == 0 {
                shape.name.clone()
            } else {
                format!("{}-{}", shape.name, index + 1)
            };

            Configuration {
                manufacturer: shape.manufacturer.clone(),
                model: shape.model.clone(),
                ..Configuration::without_media(name, interface.clone(), address, index, profile)
            }
        })
        .collect())
}

async fn report(readiness: &Readiness, report: &Report<'_>) -> Result<()> {
    use tokio::io::AsyncWriteExt;

    let mut message = serde_json::to_vec(report)?;
    message.push(b'\n');
    let mut connection = tokio::time::timeout(
        READINESS_TIMEOUT,
        tokio::net::TcpStream::connect((Ipv4Addr::LOCALHOST, readiness.port)),
    )
    .await
    .context("report readiness to the starting command")??;
    connection.write_all(&message).await?;
    connection.shutdown().await?;
    Ok(())
}

async fn stop_requested(duration: Option<Duration>) -> Result<()> {
    let elapsed = async {
        match duration {
            Some(duration) => tokio::time::sleep(duration).await,
            None => std::future::pending().await,
        }
    };

    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut termination = signal(SignalKind::terminate())?;
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = termination.recv() => {}
            _ = elapsed => {}
        }
        Ok(())
    }

    #[cfg(not(unix))]
    {
        tokio::select! {
            result = tokio::signal::ctrl_c() => result.context("wait for an interrupt"),
            _ = elapsed => Ok(()),
        }
    }
}

fn device(description: Description) -> Device {
    Device {
        mac: description
            .hardware_address
            .iter()
            .map(|octet| format!("{octet:02x}"))
            .collect::<Vec<_>>()
            .join(":"),
        name: description.name,
        ports: description.ports,
    }
}

async fn start(
    configurations: Vec<Configuration>,
    requested: &mut (impl Future<Output = Result<()>> + Unpin),
) -> Result<Option<Vec<Server>>> {
    let mut servers = Vec::new();

    for configuration in configurations {
        tokio::select! {
            started = Server::start(configuration) => servers.push(started?),
            stopped = &mut *requested => {
                stopped?;
                return Ok(None);
            }
        }
    }

    Ok(Some(servers))
}

fn print(summaries: &[Summary]) -> Result<()> {
    let output = std::io::stdout().lock();

    match summaries {
        [summary] => serde_json::to_writer_pretty(output, summary)?,
        summaries => serde_json::to_writer_pretty(output, summaries)?,
    }

    println!();
    Ok(())
}

pub async fn run(
    configurations: Vec<Configuration>,
    readiness: Option<Readiness>,
    duration: Option<Duration>,
) -> Result<()> {
    let pid = std::process::id();
    let mut requested = std::pin::pin!(stop_requested(duration));
    let servers = match start(configurations, &mut requested).await {
        Ok(Some(servers)) => servers,
        Ok(None) => return print(&[Server::canceled()?]),
        Err(error) => {
            if let Some(readiness) = &readiness {
                let failure = Report::Error {
                    error: format!("{error:#}"),
                    pid,
                    token: &readiness.token,
                };

                if let Err(unreported) = report(readiness, &failure).await {
                    eprintln!("could not report the startup failure: {unreported:#}");
                }
            }

            return Err(error);
        }
    };
    let devices = servers
        .iter()
        .map(|server| server.description().map(device))
        .collect::<Result<Vec<_>>>()?;

    if let Some(readiness) = &readiness {
        let ready = Report::Ready {
            devices: &devices,
            pid,
            token: &readiness.token,
        };
        report(readiness, &ready).await?;
    }

    for device in &devices {
        eprintln!(
            "{}: MAC {}, ports {}",
            device.name,
            device.mac,
            device.ports.iter().map(u16::to_string).collect::<Vec<_>>().join(", ")
        );
    }

    let (stop, stopped) = watch::channel(false);
    let mut running = servers
        .into_iter()
        .map(|server| {
            let mut stopped = stopped.clone();
            server.run(async move {
                let _ = stopped.wait_for(|stopped| *stopped).await;
            })
        })
        .collect::<FuturesUnordered<_>>();
    let mut failure = None;
    let mut stopping = false;
    let mut summaries = Vec::new();

    loop {
        tokio::select! {
            result = &mut requested, if !stopping => {
                stopping = true;
                stop.send_replace(true);

                if let Err(error) = result {
                    failure.get_or_insert(error);
                }
            }
            finished = running.next() => match finished {
                Some(Ok(summary)) => summaries.push(summary),
                Some(Err(error)) => {
                    failure.get_or_insert(error);
                    stopping = true;
                    stop.send_replace(true);
                }
                None => break,
            },
        }
    }

    print(&summaries)?;

    match failure {
        Some(error) => Err(error),
        None if summaries.is_empty() => Err(anyhow!("no virtual device ran")),
        None => Ok(()),
    }
}
