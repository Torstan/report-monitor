use crate::sender::{Abort, Batch, BatchWriter, WriteError};
use crate::types::{Config, Error, HttpConfig};
use reqwest::{Client, ClientBuilder, StatusCode};
use serde::Serialize;
use url::{Host, Url};

pub(crate) struct HttpWriter {
    client: Client,
    url: Url,
    token: String,
    namespace: String,
    service_name: String,
    host: String,
    env: String,
}

fn client_builder(config: &HttpConfig, url: &Url) -> ClientBuilder {
    let builder = Client::builder()
        // Consumers can enable additional reqwest backends and roots via Cargo feature unification.
        .use_rustls_tls()
        .tls_built_in_root_certs(false)
        .tls_built_in_native_certs(true)
        .retry(reqwest::retry::never())
        .redirect(reqwest::redirect::Policy::none())
        .min_tls_version(reqwest::tls::Version::TLS_1_2)
        .connect_timeout(config.dial_timeout)
        .timeout(config.request_timeout);
    configure_proxy(builder, url)
}

fn first_env(names: &[&str]) -> Option<String> {
    names
        .iter()
        .find_map(|name| std::env::var(name).ok().filter(|s| !s.is_empty()))
}

fn configure_proxy(builder: ClientBuilder, url: &Url) -> ClientBuilder {
    let host = url.host().expect("validated HTTP(S) host");
    let loopback = match host {
        Host::Domain(name) => name == "localhost",
        Host::Ipv4(ip) => ip.is_loopback(),
        Host::Ipv6(ip) => ip
            .to_ipv4_mapped()
            .map_or_else(|| ip.is_loopback(), |v4| v4.is_loopback()),
    };
    if loopback {
        return builder.no_proxy();
    }
    let Some(exclusions) = first_env(&["NO_PROXY", "no_proxy"]) else {
        return builder;
    };
    let port = format!(":{}", url.port_or_known_default().expect("HTTP(S) port"));
    let name = url.host_str().expect("validated HTTP(S) host");
    let direct = exclusions.split(',').any(|entry| {
        let entry = entry.trim();
        if entry == "*" {
            return true;
        }
        let pattern = entry.strip_suffix(&port).unwrap_or(entry);
        let suffix = pattern
            .strip_prefix("*.")
            .or_else(|| pattern.strip_prefix('.'));
        let Ok(domain) = Host::parse(suffix.unwrap_or(pattern)) else {
            return false;
        };
        let canonical = domain.to_string();
        (suffix.is_none() && name == canonical)
            || name
                .strip_suffix(&canonical)
                .is_some_and(|prefix| prefix.ends_with('.'))
    });
    if direct {
        return builder.no_proxy();
    }
    // reqwest handles IP ranges and CGI proxy selection. Its domain matcher also
    // bypasses a bare domain for ".domain", so use our fixed DNS decision once.
    if !matches!(host, Host::Domain(_))
        || (url.scheme() == "http" && std::env::var_os("REQUEST_METHOD").is_some())
    {
        return builder;
    }
    let names = if url.scheme() == "https" {
        ["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"]
    } else {
        ["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"]
    };
    match first_env(&names).and_then(|value| reqwest::Proxy::all(value).ok()) {
        Some(proxy) => builder.proxy(proxy),
        None => builder.no_proxy(),
    }
}

impl HttpWriter {
    pub fn new(config: &Config, host: String, env: String) -> Result<Self, Error> {
        let url = Url::parse(&format!(
            "{}/v1/metrics/batches",
            config.http.endpoint.trim_end_matches('/')
        ))
        .map_err(|e| Error(e.to_string()))?;
        Ok(Self {
            client: client_builder(&config.http, &url)
                .build()
                .map_err(|e| Error(e.to_string()))?,
            url,
            token: config.http.bearer_token.clone(),
            namespace: config.namespace.clone(),
            service_name: config.service_name.clone(),
            host,
            env,
        })
    }
}

#[derive(Serialize)]
struct Payload<'a> {
    namespace: &'a str,
    service_name: &'a str,
    host: &'a str,
    env: &'a str,
    #[serde(flatten)]
    batch: &'a Batch,
}

impl BatchWriter for HttpWriter {
    async fn write(&mut self, batch: &Batch, abort: &Abort) -> Result<(), WriteError> {
        let mut req = self.client.post(self.url.clone()).json(&Payload {
            namespace: &self.namespace,
            service_name: &self.service_name,
            host: &self.host,
            env: &self.env,
            batch,
        });
        if !self.token.is_empty() {
            req = req.bearer_auth(&self.token);
        }
        let res = tokio::select! {
            biased;
            _ = abort.wait() => return Err(WriteError::Cancelled),
            res = req.send() => res.map_err(|e| WriteError::Retry(e.to_string()))?,
        };
        let code = res.status();
        if code == StatusCode::OK {
            if matches!(res.content_length(), Some(0..=4096)) {
                // Receipt of the status acknowledges the insert. Draining only enables reuse.
                tokio::select! { _ = abort.wait() => {}, _ = res.bytes() => {} }
            }
            return Ok(());
        }
        let message = format!("ingestion returned HTTP {}", code.as_u16());
        if code == StatusCode::REQUEST_TIMEOUT
            || code == StatusCode::TOO_MANY_REQUESTS
            || code.is_server_error()
        {
            Err(WriteError::Retry(message))
        } else {
            Err(WriteError::Permanent(message))
        }
    }
}

#[cfg(test)]
#[path = "http_writer_tests.rs"]
mod tests;
