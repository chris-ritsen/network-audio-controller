use super::{DiscoveredService, DiscoveryEvent, Resolution, SERVICE_TYPES};
use crate::host_audio::peers::Peers;
use crate::network::NetworkSnapshot;
use crate::relay::Advertisement;
use anyhow::{bail, Context, Result};
use nix::libc;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::net::{IpAddr, Ipv4Addr};
use std::os::fd::{AsRawFd, RawFd};
use std::sync::Arc;
use tokio::io::unix::AsyncFd;
use tokio::io::Interest;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

type ServiceReference = *mut c_void;

type BrowseReply = unsafe extern "C" fn(
    ServiceReference,
    u32,
    u32,
    i32,
    *const c_char,
    *const c_char,
    *const c_char,
    *mut c_void,
);

type ResolveReply = unsafe extern "C" fn(
    ServiceReference,
    u32,
    u32,
    i32,
    *const c_char,
    *const c_char,
    u16,
    u16,
    *const u8,
    *mut c_void,
);

type AddressReply = unsafe extern "C" fn(
    ServiceReference,
    u32,
    u32,
    i32,
    *const c_char,
    *const libc::sockaddr,
    u32,
    *mut c_void,
);

unsafe extern "C" {
    fn DNSServiceCreateConnection(reference: *mut ServiceReference) -> i32;
    fn DNSServiceRefSockFD(reference: ServiceReference) -> c_int;
    fn DNSServiceProcessResult(reference: ServiceReference) -> i32;
    fn DNSServiceRefDeallocate(reference: ServiceReference);
    fn DNSServiceBrowse(
        reference: *mut ServiceReference,
        flags: u32,
        interface: u32,
        service_type: *const c_char,
        domain: *const c_char,
        reply: BrowseReply,
        context: *mut c_void,
    ) -> i32;
    fn DNSServiceResolve(
        reference: *mut ServiceReference,
        flags: u32,
        interface: u32,
        name: *const c_char,
        service_type: *const c_char,
        domain: *const c_char,
        reply: ResolveReply,
        context: *mut c_void,
    ) -> i32;
    fn DNSServiceGetAddrInfo(
        reference: *mut ServiceReference,
        flags: u32,
        interface: u32,
        protocol: u32,
        host: *const c_char,
        reply: AddressReply,
        context: *mut c_void,
    ) -> i32;
}

const FLAG_ADD: u32 = 0x2;
const FLAG_SHARE_CONNECTION: u32 = 0x4000;
const PROTOCOL_IPV4: u32 = 0x1;
const NO_ERROR: i32 = 0;
const NO_MEMORY: i32 = -65539;
const BAD_INTERFACE_INDEX: i32 = -65552;
const NO_AUTHORIZATION: i32 = -65555;
const SERVICE_NOT_RUNNING: i32 = -65563;
const TIMEOUT: i32 = -65568;
const DEFUNCT_CONNECTION: i32 = -65569;
const POLICY_DENIED: i32 = -65570;
const DOMAIN: &str = "local.";

type InstanceKey = (&'static str, String, u32);

fn status(code: i32) -> &'static str {
    match code {
        NO_MEMORY => "the system Bonjour service ran out of memory",
        BAD_INTERFACE_INDEX => "the network interface is no longer available",
        NO_AUTHORIZATION => "the app does not declare this Bonjour service type",
        SERVICE_NOT_RUNNING => "the system Bonjour service is not running",
        TIMEOUT => "the system Bonjour service timed out",
        DEFUNCT_CONNECTION => "the connection to the system Bonjour service was lost",
        POLICY_DENIED => "local network access is not allowed",
        _ => "the system Bonjour service reported an unknown error",
    }
}

#[derive(Clone)]
enum Subject {
    Browse(&'static str),
    Instance(InstanceKey),
}

enum Reply {
    Browse {
        service_type: &'static str,
        added: bool,
        interface: u32,
        name: String,
        domain: String,
    },
    Resolve {
        instance: InstanceKey,
        host: String,
        port: u16,
        record: Vec<u8>,
    },
    Address {
        instance: InstanceKey,
        added: bool,
        address: Ipv4Addr,
    },
    Failure {
        subject: Subject,
        code: i32,
    },
}

struct ReplyContext {
    replies: *mut Vec<Reply>,
    subject: Subject,
}

struct Operation {
    reference: ServiceReference,
    _context: Box<ReplyContext>,
}

struct Instance {
    resolution: Operation,
    lookup: Option<(String, Operation)>,
    port: u16,
    properties: Option<BTreeMap<String, Option<String>>>,
    addresses: BTreeSet<Ipv4Addr>,
}

struct Socket(RawFd);

impl AsRawFd for Socket {
    fn as_raw_fd(&self) -> RawFd {
        self.0
    }
}

struct Connection {
    main: ServiceReference,
    socket: Option<AsyncFd<Socket>>,
    replies: *mut Vec<Reply>,
    browses: Vec<Operation>,
    instances: BTreeMap<InstanceKey, Instance>,
}

unsafe impl Send for Connection {}

unsafe fn text(value: *const c_char) -> String {
    if value.is_null() {
        return String::new();
    }

    unsafe { CStr::from_ptr(value) }
        .to_string_lossy()
        .into_owned()
}

unsafe fn deliver(context: *mut c_void, reply: Reply) {
    let context = unsafe { &*(context as *const ReplyContext) };
    unsafe { (*context.replies).push(reply) };
}

unsafe fn failure(context: *mut c_void, code: i32) -> Reply {
    let context = unsafe { &*(context as *const ReplyContext) };
    Reply::Failure {
        subject: context.subject.clone(),
        code,
    }
}

unsafe fn subject_instance(context: *mut c_void) -> Option<InstanceKey> {
    let context = unsafe { &*(context as *const ReplyContext) };
    match &context.subject {
        Subject::Instance(instance) => Some(instance.clone()),
        Subject::Browse(_) => None,
    }
}

unsafe extern "C" fn browsed(
    _reference: ServiceReference,
    flags: u32,
    interface: u32,
    code: i32,
    name: *const c_char,
    _service_type: *const c_char,
    domain: *const c_char,
    context: *mut c_void,
) {
    let reply = if code != NO_ERROR {
        unsafe { failure(context, code) }
    } else {
        let subject = unsafe { &(*(context as *const ReplyContext)).subject };
        let Subject::Browse(service_type) = subject else {
            return;
        };
        Reply::Browse {
            service_type,
            added: flags & FLAG_ADD != 0,
            interface,
            name: unsafe { text(name) },
            domain: unsafe { text(domain) },
        }
    };
    unsafe { deliver(context, reply) };
}

unsafe extern "C" fn resolved(
    _reference: ServiceReference,
    _flags: u32,
    _interface: u32,
    code: i32,
    _name: *const c_char,
    host: *const c_char,
    port: u16,
    length: u16,
    record: *const u8,
    context: *mut c_void,
) {
    let reply = if code != NO_ERROR {
        unsafe { failure(context, code) }
    } else {
        let Some(instance) = (unsafe { subject_instance(context) }) else {
            return;
        };
        let record = if record.is_null() {
            Vec::new()
        } else {
            unsafe { std::slice::from_raw_parts(record, usize::from(length)) }.to_vec()
        };
        Reply::Resolve {
            instance,
            host: unsafe { text(host) },
            port: u16::from_be(port),
            record,
        }
    };
    unsafe { deliver(context, reply) };
}

unsafe extern "C" fn located(
    _reference: ServiceReference,
    flags: u32,
    _interface: u32,
    code: i32,
    _host: *const c_char,
    address: *const libc::sockaddr,
    _ttl: u32,
    context: *mut c_void,
) {
    let reply = if code != NO_ERROR {
        unsafe { failure(context, code) }
    } else {
        let Some(instance) = (unsafe { subject_instance(context) }) else {
            return;
        };
        if address.is_null() || i32::from(unsafe { (*address).sa_family }) != libc::AF_INET {
            return;
        }
        let address = unsafe { &*(address as *const libc::sockaddr_in) };
        Reply::Address {
            instance,
            added: flags & FLAG_ADD != 0,
            address: Ipv4Addr::from(u32::from_be(address.sin_addr.s_addr)),
        }
    };
    unsafe { deliver(context, reply) };
}

fn pending(socket: RawFd) -> Result<bool> {
    let mut descriptor = libc::pollfd {
        fd: socket,
        events: libc::POLLIN,
        revents: 0,
    };
    let ready = unsafe { libc::poll(&mut descriptor, 1, 0) };

    if ready < 0 {
        return Err(std::io::Error::last_os_error()).context("poll the Bonjour connection");
    }

    Ok(ready > 0 && descriptor.revents & libc::POLLIN != 0)
}

fn regtype(service_type: &str) -> Result<CString> {
    let bare = service_type
        .strip_suffix(DOMAIN)
        .with_context(|| format!("service type {service_type} is not in the local domain"))?;
    CString::new(bare).context("service type contains a NUL byte")
}

fn properties(record: &[u8]) -> Result<BTreeMap<String, Option<String>>> {
    let mut properties = BTreeMap::new();
    let mut remaining = record;

    while let Some((&length, rest)) = remaining.split_first() {
        let length = usize::from(length);

        if rest.len() < length {
            bail!("TXT record entry is truncated");
        }

        let (entry, rest) = rest.split_at(length);
        remaining = rest;

        if entry.is_empty() {
            continue;
        }

        let (key, value) = match entry.iter().position(|byte| *byte == b'=') {
            Some(separator) => (&entry[..separator], Some(&entry[separator + 1..])),
            None => (entry, None),
        };
        let key = std::str::from_utf8(key).context("service property key is not UTF-8")?;
        let value = value
            .map(|value| std::str::from_utf8(value).map(str::to_owned))
            .transpose()
            .with_context(|| format!("service property {key} is not UTF-8"))?;
        properties.entry(key.to_owned()).or_insert(value);
    }

    Ok(properties)
}

impl Connection {
    fn open(service_types: &[&'static str], interfaces: &BTreeSet<u32>) -> Result<Self> {
        let mut main: ServiceReference = std::ptr::null_mut();
        let code = unsafe { DNSServiceCreateConnection(&mut main) };

        if code != NO_ERROR {
            bail!("connect to the system Bonjour service: {}", status(code));
        }

        let mut connection = Self {
            main,
            socket: None,
            replies: Box::into_raw(Box::new(Vec::new())),
            browses: Vec::new(),
            instances: BTreeMap::new(),
        };
        let socket = unsafe { DNSServiceRefSockFD(main) };

        if socket < 0 {
            bail!("the system Bonjour service has no socket");
        }

        let watched =
            unsafe { AsyncFd::register_with_interest(Socket(socket), Interest::READABLE) }
                .map_err(|error| anyhow::anyhow!("watch the system Bonjour connection: {error}"))?;
        connection.socket = Some(watched);

        for interface in interfaces {
            for service_type in service_types {
                let operation = connection.browse(service_type, *interface)?;
                connection.browses.push(operation);
            }
        }

        Ok(connection)
    }

    fn context(&self, subject: Subject) -> Box<ReplyContext> {
        Box::new(ReplyContext {
            replies: self.replies,
            subject,
        })
    }

    fn browse(&self, service_type: &'static str, interface: u32) -> Result<Operation> {
        let regtype = regtype(service_type)?;
        let domain = CString::new(DOMAIN).context("domain contains a NUL byte")?;
        let mut context = self.context(Subject::Browse(service_type));
        let mut reference = self.main;
        let code = unsafe {
            DNSServiceBrowse(
                &mut reference,
                FLAG_SHARE_CONNECTION,
                interface,
                regtype.as_ptr(),
                domain.as_ptr(),
                browsed,
                (&mut *context as *mut ReplyContext).cast(),
            )
        };

        if code != NO_ERROR {
            bail!(
                "browse for {service_type} on interface {interface}: {}",
                status(code)
            );
        }

        Ok(Operation {
            reference,
            _context: context,
        })
    }

    fn resolve(&mut self, instance: InstanceKey) -> Result<()> {
        let (service_type, name, interface) = &instance;
        let regtype = regtype(service_type)?;
        let domain = CString::new(DOMAIN).context("domain contains a NUL byte")?;
        let service_name =
            CString::new(name.as_str()).context("service name contains a NUL byte")?;
        let mut context = self.context(Subject::Instance(instance.clone()));
        let mut reference = self.main;
        let code = unsafe {
            DNSServiceResolve(
                &mut reference,
                FLAG_SHARE_CONNECTION,
                *interface,
                service_name.as_ptr(),
                regtype.as_ptr(),
                domain.as_ptr(),
                resolved,
                (&mut *context as *mut ReplyContext).cast(),
            )
        };

        if code != NO_ERROR {
            bail!("resolve {name} on interface {interface}: {}", status(code));
        }

        self.instances.insert(
            instance,
            Instance {
                resolution: Operation {
                    reference,
                    _context: context,
                },
                lookup: None,
                port: 0,
                properties: None,
                addresses: BTreeSet::new(),
            },
        );
        Ok(())
    }

    fn locate(&mut self, instance: &InstanceKey, host: &str) -> Result<()> {
        let Some(state) = self.instances.get(instance) else {
            return Ok(());
        };

        if state
            .lookup
            .as_ref()
            .is_some_and(|(current, _)| current == host)
        {
            return Ok(());
        }

        let target = CString::new(host).context("host name contains a NUL byte")?;
        let mut context = self.context(Subject::Instance(instance.clone()));
        let mut reference = self.main;
        let code = unsafe {
            DNSServiceGetAddrInfo(
                &mut reference,
                FLAG_SHARE_CONNECTION,
                instance.2,
                PROTOCOL_IPV4,
                target.as_ptr(),
                located,
                (&mut *context as *mut ReplyContext).cast(),
            )
        };

        if code != NO_ERROR {
            bail!("look up the address of {host}: {}", status(code));
        }

        if let Some(state) = self.instances.get_mut(instance) {
            if let Some((_, previous)) = state.lookup.take() {
                unsafe { DNSServiceRefDeallocate(previous.reference) };
            }
            state.addresses.clear();
            state.lookup = Some((
                host.to_owned(),
                Operation {
                    reference,
                    _context: context,
                },
            ));
        }

        Ok(())
    }

    fn forget(&mut self, instance: &InstanceKey) {
        if let Some(state) = self.instances.remove(instance) {
            if let Some((_, lookup)) = state.lookup {
                unsafe { DNSServiceRefDeallocate(lookup.reference) };
            }
            unsafe { DNSServiceRefDeallocate(state.resolution.reference) };
        }
    }

    async fn next(&mut self) -> Result<Vec<Reply>> {
        let socket = self
            .socket
            .as_ref()
            .context("the system Bonjour connection is closed")?;
        let mut ready = socket
            .readable()
            .await
            .context("wait for the system Bonjour service")?;

        loop {
            let code = unsafe { DNSServiceProcessResult(self.main) };

            if code != NO_ERROR {
                bail!(
                    "the system Bonjour service stopped answering: {}",
                    status(code)
                );
            }

            if !pending(socket.get_ref().0)? {
                break;
            }
        }

        ready.clear_ready();
        Ok(std::mem::take(unsafe { &mut *self.replies }))
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let instances: Vec<InstanceKey> = self.instances.keys().cloned().collect();

        for instance in &instances {
            self.forget(instance);
        }

        for browse in self.browses.drain(..) {
            unsafe { DNSServiceRefDeallocate(browse.reference) };
        }

        self.socket = None;
        unsafe { DNSServiceRefDeallocate(self.main) };
        drop(unsafe { Box::from_raw(self.replies) });
    }
}

fn interfaces(network: &NetworkSnapshot) -> BTreeSet<u32> {
    network
        .interfaces
        .iter()
        .filter(|interface| interface.running)
        .filter(|interface| {
            matches!(interface.network.addr(), IpAddr::V4(address) if !address.is_loopback())
        })
        .filter_map(|interface| interface.index.filter(|index| *index != 0))
        .collect()
}

struct Discovery {
    sender: mpsc::Sender<DiscoveryEvent>,
    peers: Option<Arc<Peers>>,
    networks: Vec<ipnet::IpNet>,
    observers: BTreeMap<(&'static str, String), BTreeSet<u32>>,
    denied: bool,
}

impl Discovery {
    fn service_types(&self) -> Vec<&'static str> {
        SERVICE_TYPES
            .into_iter()
            .chain(self.peers.is_some().then_some(crate::relay::SERVICE_TYPE))
            .collect()
    }

    fn open(&mut self, network: &NetworkSnapshot) -> Result<Connection> {
        let interfaces = interfaces(network);

        if interfaces.is_empty() {
            tracing::warn!("no running IPv4 network interface; device discovery is not listening");
        }

        self.observers.clear();
        Connection::open(&self.service_types(), &interfaces)
    }

    fn describe(
        &mut self,
        connection: &Connection,
        instance: &InstanceKey,
    ) -> Option<DiscoveredService> {
        let state = connection.instances.get(instance)?;
        let (Some((host, _)), Some(properties)) = (&state.lookup, &state.properties) else {
            return None;
        };

        if state.addresses.is_empty() {
            return None;
        }

        let (service_type, name, interface) = instance;
        let full_name = format!("{name}.{service_type}");
        let discovered = match DiscoveredService::from_resolution(
            Resolution {
                service_type,
                name: &full_name,
                port: state.port,
                server_name: host,
                addresses: state.addresses.iter().copied(),
                properties: properties.clone(),
            },
            &self.networks,
        ) {
            Ok(discovered) => discovered,
            Err(error) => {
                tracing::warn!(name = %full_name, %error, "invalid discovered service");
                return None;
            }
        };

        self.observers
            .entry((*service_type, full_name))
            .or_default()
            .insert(*interface);
        Some(discovered)
    }

    async fn emit(&mut self, discovered: Option<DiscoveredService>) -> Result<()> {
        let Some(discovered) = discovered else {
            return Ok(());
        };

        if discovered.service_type == crate::relay::SERVICE_TYPE {
            if let Some(peers) = &self.peers {
                peers.observe(discovered, &self.networks);
            }
            return Ok(());
        }

        self.sender
            .send(DiscoveryEvent::Resolved(discovered))
            .await
            .context("device registry stopped")
    }

    async fn lose(&mut self, instance: &InstanceKey) -> Result<()> {
        let (service_type, name, interface) = instance;
        let full_name = format!("{name}.{service_type}");
        let key = (*service_type, full_name);
        let Some(observers) = self.observers.get_mut(&key) else {
            return Ok(());
        };

        if !observers.remove(interface) || !observers.is_empty() {
            return Ok(());
        }

        self.observers.remove(&key);
        let (service_type, full_name) = key;

        if service_type == crate::relay::SERVICE_TYPE {
            if let Some(peers) = &self.peers {
                peers.remove(&full_name);
            }
            return Ok(());
        }

        self.sender
            .send(DiscoveryEvent::Removed {
                service_type: service_type.to_owned(),
                name: full_name,
            })
            .await
            .context("device registry stopped")
    }

    async fn handle(&mut self, connection: &mut Connection, reply: Reply) -> Result<()> {
        match reply {
            Reply::Browse {
                service_type,
                added,
                interface,
                name,
                domain,
            } => {
                if !domain.eq_ignore_ascii_case(DOMAIN) {
                    return Ok(());
                }

                let instance = (service_type, name, interface);

                if added {
                    if !connection.instances.contains_key(&instance) {
                        connection.resolve(instance)?;
                    }
                    return Ok(());
                }

                connection.forget(&instance);
                self.lose(&instance).await
            }
            Reply::Resolve {
                instance,
                host,
                port,
                record,
            } => {
                let properties = match properties(&record) {
                    Ok(properties) => properties,
                    Err(error) => {
                        tracing::warn!(name = %instance.1, %error, "invalid discovered service");
                        return Ok(());
                    }
                };

                if let Some(state) = connection.instances.get_mut(&instance) {
                    state.port = port;
                    state.properties = Some(properties);
                }

                connection.locate(&instance, &host)?;
                let discovered = self.describe(connection, &instance);
                self.emit(discovered).await
            }
            Reply::Address {
                instance,
                added,
                address,
            } => {
                if let Some(state) = connection.instances.get_mut(&instance) {
                    if added {
                        state.addresses.insert(address);
                    } else {
                        state.addresses.remove(&address);
                    }
                }

                let discovered = self.describe(connection, &instance);
                self.emit(discovered).await
            }
            Reply::Failure {
                subject: _,
                code: POLICY_DENIED,
            } => {
                if !self.denied {
                    self.denied = true;
                    tracing::warn!(
                        "local network access is denied; device discovery has no results"
                    );
                }
                Ok(())
            }
            Reply::Failure {
                subject: Subject::Browse(service_type),
                code,
            } => bail!("browsing for {service_type} failed: {}", status(code)),
            Reply::Failure {
                subject: Subject::Instance(instance),
                code,
            } => {
                tracing::debug!(name = %instance.1, code, "service resolution failed");
                connection.forget(&instance);
                self.lose(&instance).await
            }
        }
    }
}

pub async fn run(
    sender: mpsc::Sender<DiscoveryEvent>,
    cancellation: CancellationToken,
    mut network: watch::Receiver<NetworkSnapshot>,
    relay: Option<Advertisement>,
    peers: Option<Arc<Peers>>,
) -> Result<()> {
    if relay.is_some() {
        bail!("the system Bonjour discovery does not publish a relay advertisement");
    }

    let mut discovery = Discovery {
        sender,
        peers,
        networks: network.borrow_and_update().networks(),
        observers: BTreeMap::new(),
        denied: false,
    };
    let snapshot = network.borrow().clone();
    let mut connection = discovery.open(&snapshot)?;

    let result = loop {
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => break Ok(()),
            changed = network.changed() => {
                changed.context("network monitor stopped")?;
                let updated = network.borrow_and_update().networks();

                if updated != discovery.networks {
                    discovery.networks = updated;
                    drop(connection);
                    discovery.sender.send(DiscoveryEvent::NetworkChanged).await
                        .context("device registry stopped")?;
                    if let Some(peers) = &discovery.peers { peers.clear(); }
                    let snapshot = network.borrow().clone();
                    connection = discovery.open(&snapshot)?;
                }
            }
            replies = connection.next() => {
                for reply in replies? {
                    discovery.handle(&mut connection, reply).await?;
                }
            }
        }
    };

    if let Some(peers) = &discovery.peers {
        peers.clear();
    }

    result
}
