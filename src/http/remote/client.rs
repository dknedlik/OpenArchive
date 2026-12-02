use std::{
    io::Read,
    net::{IpAddr, Ipv4Addr, SocketAddr, ToSocketAddrs},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use url::{Host, Url};

use crate::config::remote_mcp::{has_userinfo, loopback_http};

const DOCUMENT_LIMIT: u64 = 64 * 1024;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum AuthMethod {
    None,
    ClientSecretPost,
    ClientSecretBasic,
}

impl AuthMethod {
    fn parse(raw: &str) -> Option<Self> {
        match raw {
            "none" => Some(Self::None),
            "client_secret_post" => Some(Self::ClientSecretPost),
            "client_secret_basic" => Some(Self::ClientSecretBasic),
            _ => None,
        }
    }
}

#[derive(Deserialize)]
pub(super) struct Metadata {
    pub client_id: Option<String>,
    pub redirect_uris: Vec<String>,
    pub token_endpoint_auth_method: Option<String>,
    #[serde(default)]
    pub token_endpoint_auth_methods_supported: Vec<String>,
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Client {
    pub redirect_uris: Vec<String>,
    pub token_endpoint_auth_method: AuthMethod,
    #[serde(default)]
    pub registered_at: u64,
    #[serde(default)]
    pub registration_order: u64,
    #[serde(default)]
    pub approved: bool,
    pub secret_hash: Option<[u8; 32]>,
}

impl Client {
    pub fn registration_active(&self, now: u64) -> bool {
        self.approved || self.registered_at.saturating_add(3600) > now
    }
}

impl Metadata {
    pub fn validate(self, default_auth: AuthMethod) -> Option<Client> {
        let token_endpoint_auth_method = match self.token_endpoint_auth_method.as_deref() {
            Some(method) => AuthMethod::parse(method)?,
            None => default_auth,
        };
        self.validate_with_auth(token_endpoint_auth_method)
    }

    fn validate_with_auth(self, token_endpoint_auth_method: AuthMethod) -> Option<Client> {
        if self.redirect_uris.is_empty()
            || self.redirect_uris.len() > 32
            || !self.redirect_uris.iter().all(|uri| redirect_valid(uri))
        {
            return None;
        }
        Some(Client {
            redirect_uris: self.redirect_uris,
            token_endpoint_auth_method,
            registered_at: 0,
            registration_order: 0,
            approved: false,
            secret_hash: None,
        })
    }
}

pub(super) fn redirect_valid(raw: &str) -> bool {
    raw.len() <= 2048
        && raw.is_ascii()
        && !raw
            .bytes()
            .any(|byte| byte <= b' ' || byte == b'\\' || byte == 127)
        && Url::parse(raw).is_ok_and(|url| {
            url.fragment().is_none()
                && url.username().is_empty()
                && url.password().is_none()
                && !has_userinfo(raw)
                && match url.scheme() {
                    "https" => {
                        url.host().is_some()
                            && raw
                                .strip_prefix("https://")
                                .is_some_and(|authority| !authority.starts_with('/'))
                    }
                    "http" => loopback_http(raw, &url),
                    _ => false,
                }
        })
}

pub(super) fn client_document_url(raw: &str) -> Option<Url> {
    if raw.len() > 2048
        || !raw.is_ascii()
        || has_userinfo(raw)
        || raw
            .bytes()
            .any(|byte| byte <= b' ' || byte == b'\\' || byte == 127)
    {
        return None;
    }
    let (authority, raw_path) = raw.strip_prefix("https://")?.split_once('/')?;
    if authority.is_empty() || authority.contains(['?', '#']) {
        return None;
    }
    if raw_path.split('?').next()?.split('/').any(|segment| {
        matches!(
            segment.to_ascii_lowercase().replace("%2e", ".").as_str(),
            "." | ".."
        )
    }) {
        return None;
    }
    let url = Url::parse(raw).ok()?;
    (url.host().is_some() && url.fragment().is_none() && url.path() != "/").then_some(url)
}

fn public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !matches!(
        (a, b, c),
        (0 | 10 | 127 | 224..=255, _, _)
            | (100, 64..=127, _)
            | (169, 254, _)
            | (172, 16..=31, _)
            | (192, 0, 0 | 2)
            | (192, 88, 99)
            | (192, 168, _)
            | (198, 18 | 19, _)
            | (198, 51, 100)
            | (203, 0, 113)
    )
}

fn public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => public_v4(ip),
        IpAddr::V6(ip) => {
            if let Some(mapped) = ip.to_ipv4_mapped() {
                return public_v4(mapped);
            }
            let [a, b, ..] = ip.segments();
            // Only global unicast, excluding protocol assignments, documentation and 6to4.
            (0x2000..=0x3fff).contains(&a)
                && !matches!(
                    (a, b),
                    (0x2001, 0..=0x01ff | 0x0db8) | (0x2002, _) | (0x3fff, _)
                )
        }
    }
}

/// Fetches a client metadata document. Implementations must bound network and response sizes.
pub trait CimdFetcher: Send + Sync {
    fn fetch(&self, url: &Url) -> Option<Vec<u8>>;
}

pub(super) struct BlockingCimdFetcher;

const FETCH_TIMEOUT: Duration = Duration::from_secs(5);
static ACTIVE_FETCHES: AtomicUsize = AtomicUsize::new(0);

struct FetchSlot;

impl Drop for FetchSlot {
    fn drop(&mut self) {
        ACTIVE_FETCHES.fetch_sub(1, Ordering::Relaxed);
    }
}

impl CimdFetcher for BlockingCimdFetcher {
    fn fetch(&self, url: &Url) -> Option<Vec<u8>> {
        let mut active = ACTIVE_FETCHES.load(Ordering::Relaxed);
        loop {
            if active >= 4 {
                return None;
            }
            match ACTIVE_FETCHES.compare_exchange_weak(
                active,
                active + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(observed) => active = observed,
            }
        }
        let slot = FetchSlot;
        let url = url.clone();
        let deadline = Instant::now() + FETCH_TIMEOUT;
        let (sender, receiver) = mpsc::sync_channel(1);
        // System DNS may outlast the HTTP deadline. The slot stays occupied until it returns.
        thread::Builder::new()
            .name("remote-mcp-cimd".into())
            .spawn(move || {
                let _slot = slot;
                let _ = sender.send(fetch_document(&url, deadline));
            })
            .ok()?;
        receiver
            .recv_timeout(deadline.checked_duration_since(Instant::now())?)
            .ok()
            .flatten()
    }
}

fn resolved_public(addresses: &[SocketAddr]) -> bool {
    !addresses.is_empty() && addresses.iter().all(|address| public_ip(address.ip()))
}

fn document_response_accepted(status: reqwest::StatusCode, length: Option<u64>) -> bool {
    status == reqwest::StatusCode::OK && length.is_none_or(|length| length <= DOCUMENT_LIMIT)
}

fn fetch_document(url: &Url, deadline: Instant) -> Option<Vec<u8>> {
    let hostname = url.host_str()?;
    let port = url.port_or_known_default()?;
    let mut builder = reqwest::blocking::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy();

    match url.host()? {
        Host::Ipv4(ip) if public_ip(ip.into()) => {}
        Host::Ipv6(ip) if public_ip(ip.into()) => {}
        Host::Domain(domain) => {
            let addresses: Vec<_> = (domain, port).to_socket_addrs().ok()?.collect();
            if !resolved_public(&addresses) {
                return None;
            }
            // Pin the connection to the addresses checked above, preserving TLS hostname checks.
            builder = builder.resolve_to_addrs(hostname, &addresses);
        }
        _ => return None,
    }

    let response = builder
        .timeout(deadline.checked_duration_since(Instant::now())?)
        .build()
        .ok()?
        .get(url.clone())
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::USER_AGENT, "OpenArchive-MCP/1.0")
        .send()
        .ok()?;
    if !document_response_accepted(response.status(), response.content_length()) {
        return None;
    }
    let mut body = Vec::new();
    let mut response = response.take(DOCUMENT_LIMIT + 1);
    let mut buffer = [0; 4096];
    while Instant::now() < deadline {
        let count = response.read(&mut buffer).ok()?;
        if count == 0 {
            return (body.len() as u64 <= DOCUMENT_LIMIT).then_some(body);
        }
        body.extend_from_slice(&buffer[..count]);
    }
    None
}

pub(super) fn fetch_client(fetcher: &dyn CimdFetcher, id: &str) -> Option<Client> {
    let url = client_document_url(id)?;
    let Some(bytes) = fetcher.fetch(&url) else {
        log::warn!("remote MCP CIMD fetch failed for client_id={id}");
        return None;
    };
    if bytes.len() as u64 > DOCUMENT_LIMIT {
        log::warn!("remote MCP CIMD document exceeded limit for client_id={id}");
        return None;
    }
    let metadata: Metadata = match serde_json::from_slice(&bytes) {
        Ok(metadata) => metadata,
        Err(error) => {
            log::warn!("remote MCP CIMD metadata parse failed for client_id={id}: {error}");
            return None;
        }
    };
    let supports_none = metadata
        .token_endpoint_auth_method
        .as_deref()
        .is_none_or(|method| method == "none")
        || metadata
            .token_endpoint_auth_methods_supported
            .iter()
            .any(|method| method == "none");
    if metadata.client_id.as_deref() != Some(id) || !supports_none {
        log::warn!(
            "remote MCP CIMD metadata rejected for client_id={id}: auth_method={:?} supported={:?}",
            metadata.token_endpoint_auth_method,
            metadata.token_endpoint_auth_methods_supported
        );
        return None;
    }
    metadata.validate_with_auth(AuthMethod::None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_nonpublic_destinations() {
        for ip in [
            "127.0.0.1",
            "0.0.0.0",
            "10.1.2.3",
            "100.64.0.1",
            "172.31.5.5",
            "169.254.169.254",
            "192.168.1.1",
            "224.1.1.1",
            "198.18.0.1",
            "192.0.2.1",
            "::",
            "::1",
            "fd00::1",
            "fe80::1",
            "ff02::1",
            "::ffff:127.0.0.1",
            "2001:db8::1",
            "2002:7f00:1::1",
        ] {
            assert!(!public_ip(ip.parse().unwrap()), "{ip}");
        }
        for ip in ["8.8.8.8", "2606:4700::1111", "::ffff:8.8.8.8"] {
            assert!(public_ip(ip.parse().unwrap()), "{ip}");
        }
        assert!(BlockingCimdFetcher
            .fetch(&Url::parse("https://127.0.0.1/client").unwrap())
            .is_none());
    }

    #[test]
    fn rejects_mixed_dns_results_and_redirect_responses() {
        let public = "8.8.8.8:443".parse().unwrap();
        let private = "127.0.0.1:443".parse().unwrap();
        assert!(resolved_public(&[public]));
        assert!(!resolved_public(&[public, private]));
        assert!(!resolved_public(&[private, public]));
        assert!(!resolved_public(&[]));
        for code in [301, 302, 303, 307, 308] {
            assert!(!document_response_accepted(
                reqwest::StatusCode::from_u16(code).unwrap(),
                Some(0)
            ));
        }
    }

    #[test]
    fn rejects_invalid_document_ids_and_redirects() {
        for invalid in [
            "http://example.com/client",
            "https://example.com/",
            "https://example.com",
            "https://@example.com/client",
            "https://example.com/client#x",
            "https://example.com/a/%2e./client",
        ] {
            assert!(client_document_url(invalid).is_none(), "{invalid}");
        }
        for invalid in [
            "com.example:/callback",
            "https://user@example.com/callback",
            "javascript:alert(1)",
            "data:text/html,x",
            "http://example.com",
            "https://example.com/#x",
        ] {
            assert!(!redirect_valid(invalid), "{invalid}");
        }
        for valid in [
            "http://localhost:3000/callback",
            "http://127.0.0.1/callback",
            "https://example.com/callback",
            "http://[::1]:8080/callback",
        ] {
            assert!(redirect_valid(valid), "{valid}");
        }
    }

    #[test]
    fn cimd_accepts_public_auth_advertised_in_methods_supported() {
        struct StaticFetcher(&'static [u8]);
        impl CimdFetcher for StaticFetcher {
            fn fetch(&self, _url: &Url) -> Option<Vec<u8>> {
                Some(self.0.to_vec())
            }
        }

        let chatgpt_id = "https://chatgpt.com/oauth/client.json";
        let chatgpt_doc = br#"{
            "client_id": "https://chatgpt.com/oauth/client.json",
            "redirect_uris": ["https://chatgpt.com/connector_platform_oauth_redirect"],
            "token_endpoint_auth_method": "private_key_jwt",
            "token_endpoint_auth_methods_supported": ["none", "private_key_jwt"]
        }"#;
        let client = fetch_client(&StaticFetcher(chatgpt_doc), chatgpt_id).unwrap();
        assert_eq!(client.token_endpoint_auth_method, AuthMethod::None);
        assert_eq!(
            client.redirect_uris,
            vec!["https://chatgpt.com/connector_platform_oauth_redirect"]
        );

        let private_only_doc = br#"{
            "client_id": "https://chatgpt.com/oauth/client.json",
            "redirect_uris": ["https://chatgpt.com/connector_platform_oauth_redirect"],
            "token_endpoint_auth_method": "private_key_jwt",
            "token_endpoint_auth_methods_supported": ["private_key_jwt"]
        }"#;
        assert!(fetch_client(&StaticFetcher(private_only_doc), chatgpt_id).is_none());
    }
}
