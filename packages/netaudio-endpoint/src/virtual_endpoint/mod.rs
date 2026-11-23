#[cfg(target_os = "linux")]
pub mod acquisition;
#[cfg(target_os = "linux")]
pub mod clock_driver;
#[cfg(target_os = "linux")]
pub mod clock_service;
#[cfg(target_os = "linux")]
pub mod clock_socket;
pub mod configuration;
#[cfg_attr(not(target_os = "linux"), path = "deadline_portable.rs")]
pub mod deadline;
pub mod discovery;
#[cfg_attr(not(target_os = "linux"), path = "media_absent.rs")]
mod media;
#[cfg(target_os = "linux")]
pub mod pcm;
#[cfg_attr(not(target_os = "linux"), path = "platform_portable.rs")]
pub mod platform;
#[cfg(target_os = "linux")]
pub mod playback;
#[cfg(target_os = "linux")]
mod receive_buffers;
#[cfg(target_os = "linux")]
pub mod receive_runtime;
#[cfg(target_os = "linux")]
mod receive_session;
#[cfg(target_os = "linux")]
pub mod receiver;
#[cfg(target_os = "linux")]
pub mod resolution;
pub mod runtime;
mod scheduling;
#[cfg(target_os = "linux")]
pub mod selection;
mod service;
pub mod sockets;
#[cfg(target_os = "linux")]
pub mod source;
#[cfg(target_os = "linux")]
pub mod transmit;
