#![allow(clippy::missing_safety_doc)]

use anyhow::{Context, Result};
use netaudio_daemon::configuration::Configuration;
use netaudio_daemon::runtime::{self, Embedded, RuntimeOptions};
use netaudio_daemon::transport::Local;
use std::collections::BTreeMap;
use std::ffi::{c_char, c_void, CStr};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex, Once, OnceLock};
use std::thread::JoinHandle;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

const SETTINGS: &str = "[daemon]\nevent_journal_path = \"event_journal.sqlite\"\nlevel_history_path = \"level_history.sqlite\"\nshure_memory_path = \"shure_devices.json\"\n";
const START_DEADLINE: Duration = Duration::from_secs(30);

static ENGINE: Mutex<Option<Engine>> = Mutex::new(None);
static LOGGING: Once = Once::new();
static REQUESTS: Mutex<BTreeMap<u64, CancellationToken>> = Mutex::new(BTreeMap::new());
static REQUEST_IDENTIFIER: AtomicU64 = AtomicU64::new(1);

#[repr(C)]
pub enum NetaudioEngineStatus {
    Ok = 0,
    InvalidArgument = 1,
    Failed = 2,
}

#[repr(C)]
pub enum NetaudioEngineReply {
    Head = 0,
    Body = 1,
    Finished = 2,
    Failed = 3,
}

struct Engine {
    cancellation: CancellationToken,
    executor: tokio::runtime::Handle,
    failure: Arc<OnceLock<String>>,
    local: Local,
    thread: JoinHandle<()>,
}

struct Plan {
    deadline: Option<Duration>,
    interface: Option<String>,
    owner: bool,
    settled: bool,
    worker_threads: usize,
}

struct Delivery {
    context: *mut c_void,
    finished: bool,
    identifier: u64,
    receiver: unsafe extern "C" fn(*mut c_void, NetaudioEngineReply, u16, *const u8, usize),
}

unsafe impl Send for Delivery {}
unsafe impl Sync for Delivery {}

impl Delivery {
    fn send(&self, reply: NetaudioEngineReply, status: u16, bytes: &[u8]) {
        unsafe { (self.receiver)(self.context, reply, status, bytes.as_ptr(), bytes.len()) };
    }

    fn finish(&mut self, outcome: Result<()>) {
        self.finished = true;

        match outcome {
            Ok(()) => self.send(NetaudioEngineReply::Finished, 0, &[]),
            Err(error) => self.send(
                NetaudioEngineReply::Failed,
                0,
                format!("{error:#}").as_bytes(),
            ),
        }
    }
}

impl Drop for Delivery {
    fn drop(&mut self) {
        if let Ok(mut requests) = REQUESTS.lock() {
            requests.remove(&self.identifier);
        }

        if !self.finished {
            self.send(NetaudioEngineReply::Failed, 0, b"The engine stopped");
        }
    }
}

impl Engine {
    fn finish(self) {
        self.cancellation.cancel();

        if self.thread.join().is_err() {
            tracing::error!("the engine thread panicked while stopping");
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn netaudio_engine_start(
    directory: *const c_char,
    message: *mut c_char,
    capacity: usize,
) -> NetaudioEngineStatus {
    if directory.is_null() {
        return NetaudioEngineStatus::InvalidArgument;
    }

    let Ok(directory) = unsafe { CStr::from_ptr(directory) }.to_str() else {
        return NetaudioEngineStatus::InvalidArgument;
    };
    let directory = PathBuf::from(directory);

    unsafe { report(|| start_contained(&directory), message, capacity) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn netaudio_engine_start_configured(
    configuration: *const c_char,
    profile: *const c_char,
    interface: *const c_char,
    message: *mut c_char,
    capacity: usize,
) -> NetaudioEngineStatus {
    let (Ok(configuration), Ok(profile), Ok(interface)) = (
        unsafe { optional(configuration) },
        unsafe { optional(profile) },
        unsafe { optional(interface) },
    ) else {
        return NetaudioEngineStatus::InvalidArgument;
    };

    unsafe {
        report(
            || start_configured(configuration.map(PathBuf::from), profile, interface),
            message,
            capacity,
        )
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn netaudio_engine_stop() {
    let engine = ENGINE.lock().ok().and_then(|mut engine| engine.take());

    if let Some(engine) = engine {
        engine.finish();
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn netaudio_engine_request(
    method: *const c_char,
    target: *const c_char,
    headers: *const c_char,
    body: *const u8,
    length: usize,
    context: *mut c_void,
    receiver: unsafe extern "C" fn(*mut c_void, NetaudioEngineReply, u16, *const u8, usize),
) -> u64 {
    if method.is_null() || target.is_null() || headers.is_null() || (body.is_null() && length != 0)
    {
        return 0;
    }

    let (Ok(method), Ok(target), Ok(headers)) = (
        unsafe { CStr::from_ptr(method) }.to_str(),
        unsafe { CStr::from_ptr(target) }.to_str(),
        unsafe { CStr::from_ptr(headers) }.to_str(),
    ) else {
        return 0;
    };
    let method = method.to_owned();
    let target = target.to_owned();
    let headers: Vec<_> = headers
        .lines()
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_owned(), value.trim().to_owned()))
        .collect();
    let body = if length == 0 {
        Vec::new()
    } else {
        unsafe { std::slice::from_raw_parts(body, length) }.to_vec()
    };
    let Ok(engine) = ENGINE.lock() else {
        return 0;
    };
    let Some(engine) = engine.as_ref() else {
        return 0;
    };
    let Ok(mut requests) = REQUESTS.lock() else {
        return 0;
    };
    let identifier = REQUEST_IDENTIFIER.fetch_add(1, Ordering::Relaxed);
    let cancellation = engine.cancellation.child_token();
    requests.insert(identifier, cancellation.clone());
    drop(requests);
    let local = engine.local.clone();
    let mut delivery = Delivery {
        context,
        finished: false,
        identifier,
        receiver,
    };
    engine.executor.spawn(async move {
        let outcome = tokio::select! {
            _ = cancellation.cancelled() => Err(anyhow::anyhow!("The request was cancelled")),
            outcome = respond(&local, &method, &target, &headers, body, &delivery) => outcome,
        };
        delivery.finish(outcome);
    });
    identifier
}

#[unsafe(no_mangle)]
pub extern "C" fn netaudio_engine_cancel(request: u64) {
    let cancellation = REQUESTS
        .lock()
        .ok()
        .and_then(|requests| requests.get(&request).cloned());

    if let Some(cancellation) = cancellation {
        cancellation.cancel();
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn netaudio_engine_running() -> bool {
    ENGINE.lock().is_ok_and(|engine| {
        engine
            .as_ref()
            .is_some_and(|engine| !engine.thread.is_finished())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn netaudio_engine_failure(message: *mut c_char, capacity: usize) -> bool {
    let failure = ENGINE.lock().ok().and_then(|engine| {
        engine
            .as_ref()
            .filter(|engine| engine.thread.is_finished())
            .map(|engine| {
                engine
                    .failure
                    .get()
                    .cloned()
                    .unwrap_or_else(|| "The engine stopped unexpectedly".to_owned())
            })
    });

    let Some(failure) = failure else {
        return false;
    };

    unsafe { describe(&failure, message, capacity) };
    true
}

#[unsafe(no_mangle)]
pub extern "C" fn netaudio_engine_network_changed() {
    #[cfg(target_os = "ios")]
    netaudio_daemon::network::interfaces_changed();
}

unsafe fn optional(text: *const c_char) -> Result<Option<String>, std::str::Utf8Error> {
    if text.is_null() {
        return Ok(None);
    }

    unsafe { CStr::from_ptr(text) }
        .to_str()
        .map(|text| Some(text.to_owned()))
}

unsafe fn report(
    start: impl FnOnce() -> Result<()>,
    message: *mut c_char,
    capacity: usize,
) -> NetaudioEngineStatus {
    match catch_unwind(AssertUnwindSafe(start)) {
        Ok(Ok(())) => NetaudioEngineStatus::Ok,
        Ok(Err(error)) => {
            unsafe { describe(&format!("{error:#}"), message, capacity) };
            NetaudioEngineStatus::Failed
        }
        Err(_) => {
            unsafe { describe("The engine panicked while starting", message, capacity) };
            NetaudioEngineStatus::Failed
        }
    }
}

fn start_contained(directory: &Path) -> Result<()> {
    std::fs::create_dir_all(directory)
        .with_context(|| format!("create the engine directory {}", directory.display()))?;
    let settings = directory.join("config.toml");

    if !settings.exists() {
        std::fs::write(&settings, SETTINGS)
            .with_context(|| format!("write the engine settings {}", settings.display()))?;
    }

    start(
        Configuration::load(Some(&settings), None)?,
        Plan {
            deadline: Some(START_DEADLINE),
            interface: None,
            owner: false,
            settled: false,
            worker_threads: 2,
        },
    )
}

fn start_configured(
    configuration: Option<PathBuf>,
    profile: Option<String>,
    interface: Option<String>,
) -> Result<()> {
    runtime::raise_descriptor_limit();
    start(
        Configuration::load(configuration.as_deref(), profile.as_deref())?,
        Plan {
            deadline: None,
            interface,
            owner: true,
            settled: true,
            worker_threads: std::thread::available_parallelism()
                .context("determine available async executor parallelism")?
                .get()
                .min(4),
        },
    )
}

fn start(configuration: Configuration, plan: Plan) -> Result<()> {
    let mut engine = ENGINE
        .lock()
        .map_err(|_| anyhow::anyhow!("The engine state is unusable after a panic"))?;

    if let Some(previous) = engine.take() {
        previous.finish();
    }

    LOGGING.call_once(|| {
        use tracing_subscriber::prelude::*;

        let filter = tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
        let _ = tracing_subscriber::registry()
            .with(filter)
            .with(
                tracing_subscriber::fmt::layer()
                    .with_ansi(false)
                    .with_writer(std::io::stderr),
            )
            .try_init();
    });
    let deadline = plan.deadline;
    let cancellation = CancellationToken::new();
    let failure = Arc::new(OnceLock::new());
    let (report, reported) = mpsc::channel();
    let thread = std::thread::Builder::new()
        .name("netaudio-engine".to_owned())
        .spawn({
            let cancellation = cancellation.clone();
            let failure = Arc::clone(&failure);
            move || serve(configuration, cancellation, report, failure, plan)
        })
        .context("start the engine thread")?;
    let reported = match deadline {
        Some(deadline) => reported.recv_timeout(deadline).ok(),
        None => reported.recv().ok(),
    };

    match reported {
        Some(Ok((local, executor))) => {
            *engine = Some(Engine {
                cancellation,
                executor,
                failure,
                local,
                thread,
            });
            Ok(())
        }
        Some(Err(error)) => {
            let _ = thread.join();
            Err(error)
        }
        None => {
            cancellation.cancel();
            let _ = thread.join();
            anyhow::bail!("The engine did not start in time")
        }
    }
}

async fn respond(
    local: &Local,
    method: &str,
    target: &str,
    headers: &[(String, String)],
    body: Vec<u8>,
    delivery: &Delivery,
) -> Result<()> {
    let mut reply = local.request(method, target, headers, body).await?;
    let mut head = String::new();

    for (name, value) in &reply.headers {
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push('\n');
    }

    delivery.send(NetaudioEngineReply::Head, reply.status, head.as_bytes());

    while let Some(chunk) = reply.chunk().await? {
        delivery.send(NetaudioEngineReply::Body, 0, &chunk);
    }

    Ok(())
}

fn serve(
    configuration: Configuration,
    cancellation: CancellationToken,
    report: mpsc::Sender<Result<(Local, tokio::runtime::Handle)>>,
    failure: Arc<OnceLock<String>>,
    plan: Plan,
) {
    let executor = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(plan.worker_threads)
        .enable_all()
        .build()
    {
        Ok(executor) => executor,
        Err(error) => {
            let _ = report.send(Err(error).context("initialize the engine executor"));
            return;
        }
    };

    executor.block_on(async {
        let (serving, served) = tokio::sync::oneshot::channel();
        let engine = runtime::run(
            configuration,
            RuntimeOptions {
                embedded: Some(Embedded {
                    owner: plan.owner,
                    serving,
                    settled: plan.settled,
                }),
                interface: plan.interface,
                ..RuntimeOptions::default()
            },
            cancellation,
        );
        tokio::pin!(engine);

        tokio::select! {
            biased;
            local = served => {
                if let Ok(local) = local {
                    let _ = report.send(Ok((local, tokio::runtime::Handle::current())));
                }
            }
            result = &mut engine => {
                let _ = report.send(Err(result
                    .err()
                    .unwrap_or_else(|| anyhow::anyhow!("The engine stopped before it was serving"))));
                return;
            }
        }

        if let Err(error) = engine.await {
            tracing::error!(error = %format_args!("{error:#}"), "the engine stopped after a failure");
            failure.get_or_init(|| format!("{error:#}"));
        }
    });
}

unsafe fn describe(text: &str, message: *mut c_char, capacity: usize) {
    if message.is_null() || capacity == 0 {
        return;
    }

    let mut length = text.len().min(capacity - 1);

    while !text.is_char_boundary(length) {
        length -= 1;
    }

    unsafe {
        std::ptr::copy_nonoverlapping(text.as_ptr(), message.cast::<u8>(), length);
        message.add(length).write(0);
    }
}
