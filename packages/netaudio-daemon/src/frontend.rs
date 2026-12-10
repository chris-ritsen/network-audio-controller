use crate::configuration::{http_address, Backend, Configuration};
use crate::http::{ApiError, ConnectionContext, MAXIMUM_REQUEST_BYTES};
use crate::network::selection::Selection;
use crate::network::NetworkMonitor;
use crate::preferences::Preferences;
use crate::transport::{generated, Listener, ListenerOptions, TlsIdentity};
use anyhow::{ensure, Context, Result};
use axum::body::Body;
use axum::extract::{Extension, Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::Router;
use rustls::crypto::ring;
use rustls::{ClientConfig, RootCertStore};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use url::Url;

const CONNECT_DEADLINE: Duration = Duration::from_secs(10);
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(10);
const WITHHELD_REQUEST_HEADERS: [&str; 15] = [
    "connection",
    "content-length",
    "host",
    "keep-alive",
    "origin",
    "proxy-authenticate",
    "proxy-authorization",
    "sec-fetch-site",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "x-forwarded-for",
    "x-forwarded-host",
    "x-forwarded-proto",
];
const WITHHELD_REPLY_HEADERS: [&str; 7] = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

struct Relay {
    address: Url,
    client: reqwest::Client,
}

pub async fn run(
    configuration: Configuration,
    backend: Backend,
    port: Option<u16>,
    cancellation: CancellationToken,
) -> Result<()> {
    let relay = Arc::new(Relay::open(&backend)?);
    let port = match port {
        Some(port) => port,
        None => configuration.port()?,
    };
    let preferences = Arc::new(Preferences::open(configuration.preferences_path()?)?);
    let selection = Selection::open(preferences, None)?;
    let network = NetworkMonitor::new(Arc::clone(&selection))?;
    let every = selection.every();
    let settings = configuration.tls()?;
    let identity = match &settings {
        Some(settings) => {
            ensure!(
                settings.port != port,
                "TLS port must differ from the HTTP port"
            );

            if settings.generated {
                generated::ensure(&settings.primary.certificate, &every.borrow())?;
            }

            Some(TlsIdentity::open(
                settings.primary.clone(),
                settings.named.clone(),
            )?)
        }
        None => None,
    };
    let assets = crate::http::web::WebAssets::open(configuration.directory()?.join("web-assets"))?;
    let router = Router::new()
        .fallback(forward)
        .with_state(Arc::clone(&relay))
        .layer(middleware::from_fn_with_state(
            assets,
            crate::http::web::serve,
        ))
        .layer(middleware::from_fn(crate::http::origin::protect));
    let lifetime = cancellation.child_token();
    let _cancel_on_drop = lifetime.clone().drop_guard();
    let mut tasks = JoinSet::new();
    let plain = Listener::bind(
        http_address(port, identity.is_some()),
        None,
        ListenerOptions::default(),
    )
    .await?;
    tracing::info!(
        address = %plain.local_address()?,
        backend = %relay.address,
        "web app listener ready"
    );
    tasks.spawn(plain.serve(router.clone(), lifetime.clone()));

    if let (Some(settings), Some(identity)) = (&settings, &identity) {
        let encrypted = Listener::bind(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), settings.port),
            Some(identity.acceptor()),
            ListenerOptions::default(),
        )
        .await?;
        tracing::info!(address = %encrypted.local_address()?, "encrypted web app listener ready");
        tasks.spawn(encrypted.serve(router, lifetime.clone()));

        if settings.generated {
            tasks.spawn(generated::maintain(
                settings.primary.certificate.clone(),
                every,
                lifetime.clone(),
            ));
        }
    }

    tasks.spawn(network.run(lifetime.clone()));
    let outcome = tokio::select! {
        biased;
        _ = cancellation.cancelled() => Ok(()),
        completed = tasks.join_next() => match completed {
            Some(Ok(Err(error))) => Err(error.context("web app component failed")),
            Some(Err(error)) => Err(error.into()),
            _ => Err(anyhow::anyhow!("web app component stopped unexpectedly")),
        },
    };
    lifetime.cancel();
    tokio::time::timeout(SHUTDOWN_DEADLINE, async {
        while let Some(result) = tasks.join_next().await {
            match result {
                Ok(Err(error)) => tracing::debug!(%error, "component ended during shutdown"),
                Err(error) => tracing::error!(%error, "component task failed during shutdown"),
                Ok(Ok(())) => {}
            }
        }
    })
    .await
    .context("web app shutdown exceeded its deadline")?;
    outcome
}

impl Relay {
    fn open(backend: &Backend) -> Result<Self> {
        let address = Url::parse(&backend.address)
            .with_context(|| format!("backend address {} is not a URL", backend.address))?;
        ensure!(
            matches!(address.scheme(), "http" | "https") && address.host_str().is_some(),
            "backend address must be an http or https address"
        );
        ensure!(
            matches!(address.path(), "" | "/")
                && address.query().is_none()
                && address.fragment().is_none()
                && address.username().is_empty()
                && address.password().is_none(),
            "backend address must name only a scheme, a host and a port"
        );
        let trust = match (&backend.certificate, address.scheme()) {
            (Some(fingerprint), "https") => {
                crate::host_audio::peers::tls::configuration(fingerprint)?
            }
            (Some(_), _) => {
                anyhow::bail!("a backend certificate fingerprint needs an https backend address")
            }
            (None, _) => system_trust()?,
        };
        let client = reqwest::Client::builder()
            .connect_timeout(CONNECT_DEADLINE)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .use_preconfigured_tls(trust)
            .build()
            .context("prepare the backend connection")?;

        Ok(Self { address, client })
    }

    async fn forward(&self, connection: &ConnectionContext, request: Request) -> Result<Response> {
        let (parts, body) = request.into_parts();
        let mut address = self.address.clone();
        address.set_path(parts.uri.path());
        address.set_query(parts.uri.query());
        let mut headers = HeaderMap::new();

        for (name, value) in &parts.headers {
            if !WITHHELD_REQUEST_HEADERS.contains(&name.as_str()) {
                headers.append(name.clone(), value.clone());
            }
        }

        headers.insert(
            HeaderName::from_static("x-forwarded-for"),
            HeaderValue::from_str(&connection.client_address(&parts.headers).to_string())?,
        );
        headers.insert(
            HeaderName::from_static("x-forwarded-proto"),
            HeaderValue::from_static(if connection.encrypted {
                "https"
            } else {
                "http"
            }),
        );

        if let Some(host) = parts.headers.get(header::HOST) {
            headers.insert(HeaderName::from_static("x-forwarded-host"), host.clone());
        }

        let body = axum::body::to_bytes(body, MAXIMUM_REQUEST_BYTES)
            .await
            .context("read the request body")?;
        let reply = self
            .client
            .request(parts.method, address)
            .headers(headers)
            .body(body)
            .send()
            .await?;
        let mut response = Response::builder().status(reply.status());

        for (name, value) in reply.headers() {
            if !WITHHELD_REPLY_HEADERS.contains(&name.as_str()) {
                response = response.header(name, value);
            }
        }

        response
            .body(Body::from_stream(futures_util::stream::unfold(
                reply,
                |mut reply| async move {
                    reply
                        .chunk()
                        .await
                        .transpose()
                        .map(|chunk| (chunk, reply))
                },
            )))
            .context("compose the relayed reply")
    }
}

async fn forward(
    State(relay): State<Arc<Relay>>,
    Extension(connection): Extension<ConnectionContext>,
    request: Request,
) -> Response {
    match relay.forward(&connection, request).await {
        Ok(response) => response,
        Err(error) => {
            tracing::warn!(
                backend = %relay.address,
                error = %format_args!("{error:#}"),
                "backend request failed"
            );
            ApiError {
                status: StatusCode::BAD_GATEWAY,
                message: format!("The NetAudio server at {} cannot be reached", relay.address),
            }
            .into_response()
        }
    }
}

fn system_trust() -> Result<ClientConfig> {
    let mut roots = RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();

    for certificate in native.certs {
        roots
            .add(certificate)
            .context("a system trust certificate is invalid")?;
    }

    for error in &native.errors {
        tracing::warn!(%error, "a system trust certificate could not be read");
    }

    Ok(
        ClientConfig::builder_with_provider(Arc::new(ring::default_provider()))
            .with_safe_default_protocol_versions()
            .context("TLS protocols are unavailable")?
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}
