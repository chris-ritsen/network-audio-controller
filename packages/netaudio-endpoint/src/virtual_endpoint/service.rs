#[cfg(target_os = "linux")]
use std::os::linux::net::SocketAddrExt;
#[cfg(target_os = "linux")]
use std::os::unix::ffi::OsStrExt;
#[cfg(target_os = "linux")]
use std::os::unix::net::{SocketAddr, UnixDatagram};

use anyhow::Result;
#[cfg(target_os = "linux")]
use anyhow::bail;

pub struct Service {
    #[cfg(target_os = "linux")]
    socket: Option<(UnixDatagram, SocketAddr)>,
    last_status: Option<String>,
}

impl Service {
    pub fn open() -> Result<Self> {
        #[cfg(target_os = "linux")]
        let socket = std::env::var_os("NOTIFY_SOCKET")
            .map(|path| -> Result<_> {
                let bytes = path.as_bytes();
                let address = match bytes.first() {
                    Some(b'@') => SocketAddr::from_abstract_name(&bytes[1..])?,
                    Some(b'/') => SocketAddr::from_pathname(path)?,
                    _ => bail!("service notification socket must be an absolute or abstract path"),
                };
                let socket = UnixDatagram::unbound()?;
                socket.set_nonblocking(true)?;
                Ok((socket, address))
            })
            .transpose()?;
        Ok(Self {
            #[cfg(target_os = "linux")]
            socket,
            last_status: None,
        })
    }

    #[cfg(target_os = "linux")]
    pub(super) fn send(&self, message: &str) -> Result<()> {
        if let Some((socket, address)) = &self.socket {
            let sent = socket.send_to_addr(message.as_bytes(), address)?;

            if sent != message.len() {
                bail!("service notification was not submitted completely");
            }
        }

        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn send(&self, _message: &str) -> Result<()> {
        Ok(())
    }

    pub fn ready(&mut self, status: String) -> Result<()> {
        self.send(&format!("READY=1\nSTATUS={status}"))?;
        self.last_status = Some(status);
        Ok(())
    }

    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub fn status(&mut self, status: String) -> Result<()> {
        if self.last_status.as_ref() != Some(&status) {
            self.send(&format!("STATUS={status}"))?;
            self.last_status = Some(status);
        }

        Ok(())
    }

    pub fn stopping(&self, failure: Option<&anyhow::Error>) -> Result<()> {
        let status = failure
            .map(|error| format!("Endpoint failed: {error:#}").replace(['\n', '\r'], " "))
            .unwrap_or_else(|| "Endpoint stopping; retiring owned flows".into());
        self.send(&format!("STOPPING=1\nSTATUS={status}"))
    }
}
