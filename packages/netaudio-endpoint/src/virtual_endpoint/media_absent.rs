use std::net::SocketAddrV4;

use anyhow::{Result, bail};
use netaudio_core::native_audio::clock::discipline::Snapshot;
use netaudio_core::native_audio::endpoint_control::Endpoint;
use serde::Serialize;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use super::configuration::{self, Configuration};
use super::platform::InterfaceObserver;
use super::scheduling::{Measurements, Started};
use super::service::Service;
use super::sockets::{Channel, Datagram, Monotonic};

#[derive(Serialize)]
pub enum Summary {}

pub enum Media {}

impl Media {
    pub async fn open(
        _settings: configuration::Media<'_>,
        _configuration: &Configuration,
        _interface_index: u32,
    ) -> Result<(Self, Monotonic)> {
        bail!("an endpoint with audio requires Linux; omit audio to run without media")
    }

    pub fn spawn_readers(
        &self,
        _readers: &mut JoinSet<(Channel, Result<()>)>,
        _time: &Monotonic,
        _sender: &mpsc::Sender<Datagram>,
    ) {
        match *self {}
    }

    pub async fn settle(
        &mut self,
        _service: &Service,
        _time: &Monotonic,
        _interface: &mut InterfaceObserver,
    ) -> Result<()> {
        match *self {}
    }

    pub fn clock(&self, _now: u64) -> Result<Snapshot> {
        match *self {}
    }

    pub fn status(&self, _now: u64) -> Result<String> {
        match *self {}
    }

    pub fn interrupted(&mut self, _endpoint: &mut Endpoint) -> Result<bool> {
        match *self {}
    }

    pub fn prepare(&mut self, _endpoint: &mut Endpoint, _time: &Monotonic) -> Result<Option<u64>> {
        match *self {}
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn turn(
        &mut self,
        _endpoint: &mut Endpoint,
        _time: &Monotonic,
        _observations: &Measurements,
        _next_deadline: Option<u64>,
        _service: &mut Service,
        _source_socket: &UdpSocket,
        _source_replies: &mut u64,
    ) -> Result<(&'static str, Started)> {
        match *self {}
    }

    pub fn routes_changed(&mut self, _endpoint: &Endpoint) -> Result<()> {
        match *self {}
    }

    pub fn request(
        &mut self,
        _endpoint: &mut Endpoint,
        _datagram: &Datagram,
        _now: u64,
    ) -> Result<Option<(SocketAddrV4, Vec<u8>)>> {
        match *self {}
    }

    pub fn packet(
        &mut self,
        _endpoint: &mut Endpoint,
        _datagram: &Datagram,
        _now: u64,
    ) -> Result<()> {
        match *self {}
    }

    pub fn reader_failed(
        &mut self,
        _endpoint: &mut Endpoint,
        _channel: Channel,
        _reason: &str,
    ) -> Result<()> {
        match *self {}
    }

    pub fn suspend_source(&mut self, _endpoint: &mut Endpoint) -> Result<()> {
        match *self {}
    }

    pub async fn close(self, _endpoint: &mut Endpoint, _time: &Monotonic) -> Result<Summary> {
        match self {}
    }
}
