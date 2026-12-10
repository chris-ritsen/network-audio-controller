use crate::http::ConnectionContext;
use anyhow::{Context, Result};
use axum::body::{Body, BodyDataStream};
use axum::extract::Extension;
use axum::http::{HeaderName, HeaderValue, Method, Request};
use axum::Router;
use bytes::Bytes;
use futures_util::StreamExt;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tower::ServiceExt;

#[derive(Clone)]
pub struct Local {
    router: Router,
}

pub struct Reply {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    body: BodyDataStream,
}

impl Local {
    pub fn new(router: Router) -> Self {
        Self {
            router: router.layer(Extension(ConnectionContext {
                peer: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                encrypted: false,
                listener_port: 0,
                trusted_proxies: Arc::from([]),
            })),
        }
    }

    pub async fn request(
        &self,
        method: &str,
        target: &str,
        headers: &[(String, String)],
        body: Vec<u8>,
    ) -> Result<Reply> {
        let mut request = Request::builder()
            .method(Method::from_bytes(method.as_bytes()).context("invalid request method")?)
            .uri(target);

        for (name, value) in headers {
            request = request.header(
                HeaderName::from_bytes(name.as_bytes()).context("invalid request header name")?,
                HeaderValue::from_str(value).context("invalid request header value")?,
            );
        }

        let request = request
            .body(Body::from(body))
            .context("invalid request target")?;
        let Ok(response) = self.router.clone().oneshot(request).await;
        let (head, body) = response.into_parts();
        let headers = head
            .headers
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_owned(),
                    String::from_utf8_lossy(value.as_bytes()).into_owned(),
                )
            })
            .collect();

        Ok(Reply {
            status: head.status.as_u16(),
            headers,
            body: body.into_data_stream(),
        })
    }
}

impl Reply {
    pub async fn chunk(&mut self) -> Result<Option<Bytes>> {
        self.body
            .next()
            .await
            .transpose()
            .context("read the reply body")
    }
}
