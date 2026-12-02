use crate::http::request::Request;
use std::collections::HashMap;

use serde_json::{json, Value};
use tiny_http::StatusCode;
use url::form_urlencoded;

use super::{
    client::{fetch_client, redirect_valid, AuthMethod, Client, Metadata},
    crypto, now, permits, valid_scope, RemoteMcpRuntime, SCOPES,
};
use crate::{
    error::ConfigError,
    http::response::{json_response, text_response, HttpResponse},
};

use super::transport::{header, set_header};

const MAX_CLIENTS: usize = 256;
const MAX_PENDING: usize = 256;
const MAX_PENDING_PER_CLIENT: usize = 8;
const MAX_REFRESH: usize = 8192;
const COOKIE_NAME: &str = "oa_remote_mcp_csrf";

pub(super) type Form = HashMap<String, String>;

pub(super) struct Expiring<T> {
    pub expires: u64,
    pub value: T,
}

#[derive(Default)]
pub(super) struct PendingConsents {
    entries: std::collections::VecDeque<(String, Expiring<Authorization>)>,
}

impl PendingConsents {
    fn insert(&mut self, csrf: String, authorization: Authorization, now: u64) -> bool {
        self.entries.retain(|(_, entry)| entry.expires > now);
        let mut matching = self
            .entries
            .iter()
            .enumerate()
            .filter(|(_, (_, entry))| entry.value.client_id == authorization.client_id);
        if let Some((oldest, _)) = matching.next() {
            if matching.count() >= MAX_PENDING_PER_CLIENT - 1 {
                self.entries.remove(oldest);
            }
        }
        if self.entries.len() >= MAX_PENDING {
            return false;
        }
        self.entries.push_back((
            csrf,
            Expiring {
                value: authorization,
                expires: now + 600,
            },
        ));
        true
    }

    fn remove(&mut self, csrf: &str) -> Option<Expiring<Authorization>> {
        let index = self.entries.iter().position(|(key, _)| key == csrf)?;
        self.entries.remove(index).map(|(_, entry)| entry)
    }
}

pub(super) struct Authorization {
    client_id: String,
    registered: bool,
    redirect_uri: String,
    scope: String,
    state: Option<String>,
    challenge: [u8; 32],
}

pub(super) fn oauth_error(status: u16, error: &str) -> HttpResponse {
    json_response(StatusCode(status), &json!({ "error": error }))
}

pub(super) fn parse_form(bytes: &[u8]) -> Option<Form> {
    let mut form = Form::new();
    for (key, value) in form_urlencoded::parse(bytes) {
        if form.len() >= 32 || form.insert(key.into_owned(), value.into_owned()).is_some() {
            return None;
        }
    }
    Some(form)
}

fn pkce_verifier(raw: &str) -> bool {
    (43..=128).contains(&raw.len())
        && raw
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-._~".contains(&byte))
}

fn form_value<'a>(form: &'a Form, key: &str) -> &'a str {
    form.get(key).map_or("", String::as_str)
}

fn unavailable(error: ConfigError) -> HttpResponse {
    log::error!("remote MCP OAuth state update failed: {error}");
    oauth_error(500, "server_error")
}

impl RemoteMcpRuntime {
    pub(super) fn resource_metadata(&self) -> Value {
        json!({
            "resource": self.resource,
            "authorization_servers": [self.config.public_base_url],
            "bearer_methods_supported": ["header"],
            "scopes_supported": SCOPES,
            "resource_name": "OpenArchive MCP"
        })
    }

    pub(super) fn server_metadata(&self) -> Value {
        let base = &self.config.public_base_url;
        let mut metadata = json!({
            "issuer": base,
            "authorization_endpoint": format!("{base}/oauth/authorize"),
            "token_endpoint": format!("{base}/oauth/token"),
            "revocation_endpoint": format!("{base}/oauth/revoke"),
            "response_types_supported": ["code"],
            "grant_types_supported": ["authorization_code", "refresh_token"],
            "token_endpoint_auth_methods_supported": ["none", "client_secret_post", "client_secret_basic"],
            "code_challenge_methods_supported": ["S256"],
            "scopes_supported": SCOPES,
            "client_id_metadata_document_supported": self.config.allow_cimd
        });
        if self.config.allow_dcr {
            metadata["registration_endpoint"] = json!(format!("{base}/oauth/register"));
        }
        metadata
    }

    fn client(&self, id: &str) -> Option<Client> {
        if let Some(client) = self
            .state
            .lock()
            .unwrap()
            .clients
            .get(id)
            .filter(|client| client.registration_active(now()))
            .cloned()
        {
            return Some(client);
        }
        if !self.config.allow_cimd {
            return None;
        }
        {
            let mut cache = self.cimd.lock().unwrap();
            cache.retain(|_, entry| entry.expires > now());
            if let Some(entry) = cache.get(id) {
                return Some(entry.value.clone());
            }
        }
        let client = fetch_client(&*self.fetcher, id)?;
        let mut cache = self.cimd.lock().unwrap();
        if cache.len() < MAX_CLIENTS {
            cache.insert(
                id.to_owned(),
                Expiring {
                    value: client.clone(),
                    expires: now() + 300,
                },
            );
        }
        Some(client)
    }

    pub(super) fn register(&self, body: &[u8]) -> HttpResponse {
        let client = serde_json::from_slice::<Metadata>(body)
            .ok()
            .and_then(|metadata| metadata.validate(AuthMethod::ClientSecretBasic));
        let Some(mut client) = client else {
            return oauth_error(400, "invalid_client_metadata");
        };
        let client_id = crypto::random();
        client.registered_at = now();
        let mut result = json!({
            "client_id": client_id,
            "client_id_issued_at": client.registered_at,
            "redirect_uris": client.redirect_uris,
            "token_endpoint_auth_method": client.token_endpoint_auth_method
        });
        if client.token_endpoint_auth_method != AuthMethod::None {
            let secret = crypto::random();
            client.secret_hash = Some(crypto::digest(&secret));
            result["client_secret"] = json!(secret);
            result["client_secret_expires_at"] = json!(0);
        }

        let mut state = self.state.lock().unwrap();
        let mut next = state.clone();
        next.prune(now());
        client.registration_order = next
            .clients
            .values()
            .map(|client| client.registration_order)
            .max()
            .unwrap_or_default()
            .saturating_add(1);
        if next.clients.len() >= MAX_CLIENTS && !next.reclaim_unapproved_client() {
            return oauth_error(429, "temporarily_unavailable");
        }
        next.clients.insert(client_id, client);
        if let Err(error) = state.commit(next, &self.config.state_path) {
            return unavailable(error);
        }
        json_response(StatusCode(201), &result)
    }

    pub(super) fn authorize(&self, form: Form) -> HttpResponse {
        let client_id = form_value(&form, "client_id");
        let redirect_uri = form_value(&form, "redirect_uri");
        let Some(client) = self.client(client_id) else {
            log::warn!("remote MCP authorize rejected: invalid_client client_id={client_id:?}");
            return oauth_error(400, "invalid_client");
        };
        if !redirect_valid(redirect_uri)
            || !client.redirect_uris.iter().any(|uri| uri == redirect_uri)
        {
            return oauth_error(400, "invalid_request");
        }
        let state = form.get("state").map(String::as_str);
        if state.is_some_and(|state| state.len() > 2048) {
            return oauth_error(400, "invalid_request");
        }
        let reject = |error| oauth_error(400, error);
        let scope = form.get("scope").map_or("mcp", String::as_str);
        let challenge = form_value(&form, "code_challenge");
        let challenge =
            if pkce_verifier(challenge) && form_value(&form, "code_challenge_method") == "S256" {
                crypto::decode(challenge).and_then(|value| value.try_into().ok())
            } else {
                None
            };
        let Some(challenge) = challenge else {
            return reject("invalid_request");
        };
        if form_value(&form, "response_type") != "code" {
            return reject("unsupported_response_type");
        }
        if !valid_scope(scope) {
            return reject("invalid_scope");
        }
        if !self.resource_matches(&form) {
            return reject("invalid_target");
        }

        self.consent(
            Authorization {
                client_id: client_id.to_owned(),
                registered: client.registered_at != 0,
                redirect_uri: redirect_uri.to_owned(),
                scope: scope.to_owned(),
                state: form.get("state").cloned(),
                challenge,
            },
            false,
        )
    }

    fn consent(&self, authorization: Authorization, failed: bool) -> HttpResponse {
        let csrf = crypto::random();
        let client = escape_html(&authorization.client_id);
        let redirect = escape_html(&authorization.redirect_uri);
        let scope = escape_html(&authorization.scope);
        let mut pending = self.pending.lock().unwrap();
        if !pending.insert(csrf.clone(), authorization, now()) {
            return oauth_error(503, "temporarily_unavailable");
        }
        drop(pending);

        let feedback = if failed {
            "<p>Incorrect passphrase.</p>"
        } else {
            ""
        };
        let action = escape_html(&format!("{}/oauth/authorize", self.config.public_base_url));
        let mut response = text_response(StatusCode(if failed { 401 } else { 200 }), format!(
            "<!doctype html><html lang=\"en\"><meta charset=\"utf-8\"><title>OpenArchive MCP consent</title>            <h1>Allow access to OpenArchive MCP?</h1><p>Client: {client}</p><p>Redirect: {redirect}</p>            <p>Requested scope: {scope}</p>{feedback}<form method=\"post\" action=\"{action}\">            <input type=\"hidden\" name=\"csrf\" value=\"{csrf}\">            <label>Owner passphrase <input name=\"passphrase\" type=\"password\" autocomplete=\"current-password\"></label>            <button name=\"decision\" value=\"approve\">Allow</button>            <button name=\"decision\" value=\"deny\">Deny</button></form></html>"
        ));
        set_header(&mut response, "Content-Type", "text/html; charset=utf-8");
        set_header(&mut response, "X-Frame-Options", "DENY");
        // Omit `form-action` because Chromium enforces it across every hop of the
        // cross-origin 302 redirect chain back to the OAuth client's `redirect_uri`.
        set_header(
            &mut response,
            "Content-Security-Policy",
            "default-src 'none'; frame-ancestors 'none'; base-uri 'none'",
        );
        // Use `same-origin` rather than `no-referrer` so browsers send the real same-origin
        // `Origin` header (not `Origin: null`) when submitting the consent POST form while still
        // stripping query parameters on cross-origin redirects.
        set_header(&mut response, "Referrer-Policy", "same-origin");
        let secure = if self.config.public_base_url.starts_with("https:") {
            "; Secure"
        } else {
            ""
        };
        set_header(
            &mut response,
            "Set-Cookie",
            &format!("{COOKIE_NAME}={csrf}; Path=/; HttpOnly; SameSite=Lax; Max-Age=600{secure}"),
        );
        response
    }

    pub(super) fn consent_post(&self, request: &dyn Request, form: Form) -> HttpResponse {
        let csrf = form_value(&form, "csrf");
        let csrf_digest = crypto::digest(csrf);
        let cookies: Vec<&str> = request
            .headers()
            .iter()
            .filter(|header| header.field.equiv("Cookie"))
            .flat_map(|header| header.value.as_str().split(';'))
            .filter_map(|cookie| cookie.trim().split_once('='))
            .filter_map(|(name, value)| (name == COOKIE_NAME).then_some(value))
            .collect();
        if cookies.is_empty() {
            log::warn!("remote MCP consent_post rejected: missing {COOKIE_NAME} cookie");
            return oauth_error(403, "invalid_request");
        }
        if csrf.len() != 43
            || !cookies
                .iter()
                .any(|cookie| crypto::equal(&crypto::digest(cookie), &csrf_digest))
        {
            log::warn!(
                "remote MCP consent_post rejected: csrf_mismatch csrf_len={} cookie_count={}",
                csrf.len(),
                cookies.len()
            );
            return oauth_error(403, "invalid_request");
        }
        let pending = self.pending.lock().unwrap().remove(csrf);
        let Some(pending) = pending.filter(|entry| entry.expires > now()) else {
            log::warn!("remote MCP consent_post rejected: pending_missing_or_expired");
            return oauth_error(403, "invalid_request");
        };
        let authorization = pending.value;
        let decision = form_value(&form, "decision");
        if !matches!(decision, "approve" | "deny") {
            log::warn!("remote MCP consent_post rejected: invalid_decision={decision:?}");
            return oauth_error(400, "invalid_request");
        }
        if !crypto::equal(
            &self.passphrase,
            &crypto::digest(form_value(&form, "passphrase")),
        ) {
            return self.consent(authorization, true);
        }
        if decision == "deny" {
            return authorization.redirect("error", "access_denied");
        }

        let code = crypto::random();
        let response = authorization.redirect("code", &code);
        let mut codes = self.codes.lock().unwrap();
        codes.retain(|_, entry| entry.expires > now());
        if codes.len() >= MAX_PENDING {
            return oauth_error(503, "temporarily_unavailable");
        }
        codes.insert(
            crypto::encode(&crypto::digest(code)),
            Expiring {
                value: authorization,
                expires: now() + u64::from(self.config.auth_code_ttl_secs),
            },
        );
        response
    }

    fn resource_matches(&self, form: &Form) -> bool {
        form.get("resource")
            .is_none_or(|resource| *resource == self.resource)
    }

    fn authenticate(&self, request: &dyn Request, form: &Form) -> Option<String> {
        if let Some(header) = header(request, "Authorization") {
            let (scheme, credentials) = header.split_once(' ')?;
            if !scheme.eq_ignore_ascii_case("Basic") || form.contains_key("client_secret") {
                return None;
            }
            let (id, secret) = basic_credentials(credentials)?;
            if form
                .get("client_id")
                .is_some_and(|submitted| *submitted != id)
            {
                return None;
            }
            let client = self.client(&id)?;
            return (client.token_endpoint_auth_method == AuthMethod::ClientSecretBasic
                && check_secret(&client, &secret))
            .then_some(id);
        }
        let id = form_value(form, "client_id");
        let client = self.client(id)?;
        match (client.token_endpoint_auth_method, form.get("client_secret")) {
            (AuthMethod::None, None) => Some(id.to_owned()),
            (AuthMethod::ClientSecretPost, Some(secret)) if check_secret(&client, secret) => {
                Some(id.to_owned())
            }
            _ => None,
        }
    }

    pub(super) fn token(&self, request: &dyn Request, form: Form) -> HttpResponse {
        let Some(id) = self.authenticate(request, &form) else {
            log::warn!(
                "remote MCP token rejected: invalid_client grant_type={:?} has_auth_header={} has_client_secret={}",
                form.get("grant_type"),
                header(request, "Authorization").is_some(),
                form.contains_key("client_secret")
            );
            return invalid_client();
        };
        if !self.resource_matches(&form) {
            log::warn!(
                "remote MCP token rejected: resource mismatch got={:?} expected={:?}",
                form.get("resource"),
                self.resource
            );
            let error = if form_value(&form, "grant_type") == "refresh_token" {
                "invalid_grant"
            } else {
                "invalid_target"
            };
            return oauth_error(400, error);
        }
        match form_value(&form, "grant_type") {
            "authorization_code" => self.exchange_code(id, &form),
            "refresh_token" => self.rotate(id, &form),
            _ => oauth_error(400, "unsupported_grant_type"),
        }
    }

    fn exchange_code(&self, id: String, form: &Form) -> HttpResponse {
        let key = crypto::encode(&crypto::digest(form_value(form, "code")));
        let mut codes = self.codes.lock().unwrap();
        let Some(entry) = codes.get(&key).filter(|entry| entry.expires > now()) else {
            return oauth_error(400, "invalid_grant");
        };
        let authorization = &entry.value;
        let verifier = form_value(form, "code_verifier");
        if authorization.client_id != id
            || authorization.redirect_uri != form_value(form, "redirect_uri")
            || !pkce_verifier(verifier)
            || !crypto::equal(&authorization.challenge, &crypto::digest(verifier))
        {
            return oauth_error(400, "invalid_grant");
        }

        let mut state = self.state.lock().unwrap();
        let mut next = state.clone();
        next.prune(now());
        if next.refresh.len() >= MAX_REFRESH {
            return oauth_error(503, "temporarily_unavailable");
        }
        if authorization.registered {
            let Some(client) = next.clients.get_mut(&id) else {
                return oauth_error(400, "invalid_grant");
            };
            client.approved = true;
        }
        let scope = authorization.scope.clone();
        let token = crypto::random();
        let family = crypto::random();
        let access_expiry = now() + u64::from(self.config.access_token_ttl_secs);
        next.access_expiry.insert(family.clone(), access_expiry);
        let refresh_key = crypto::encode(&crypto::digest(&token));
        next.refresh.insert(
            refresh_key.clone(),
            super::state::Refresh {
                client_id: id.clone(),
                scope: scope.clone(),
                family_id: family.clone(),
                issuer: self.config.public_base_url.clone(),
                resource: self.resource.clone(),
                expires: now() + u64::from(self.config.refresh_token_ttl_secs),
                rotated: false,
                revoked: false,
            },
        );
        if let Err(error) = state.commit(next, &self.config.state_path) {
            if state.refresh.contains_key(&refresh_key) {
                codes.remove(&key);
            }
            return unavailable(error);
        }
        codes.remove(&key);
        self.token_response(&id, &scope, &token, &family, access_expiry)
    }

    fn rotate(&self, id: String, form: &Form) -> HttpResponse {
        let key = crypto::encode(&crypto::digest(form_value(form, "refresh_token")));
        let mut state = self.state.lock().unwrap();
        let now = now();
        let Some(previous) = state.refresh.get(&key).filter(|token| {
            token.client_id == id
                && !token.revoked
                && token.issuer == self.config.public_base_url
                && token.resource == self.resource
        }) else {
            return oauth_error(400, "invalid_grant");
        };
        let mut next = state.clone();
        next.prune(now);

        if previous.rotated {
            next.revoke_family(&previous.family_id, 0);
            if let Err(error) = state.commit(next, &self.config.state_path) {
                return unavailable(error);
            }
            return oauth_error(400, "invalid_grant");
        }

        if previous.expires <= now {
            return oauth_error(400, "invalid_grant");
        }
        let scope = form.get("scope").unwrap_or(&previous.scope);
        if !valid_scope(scope)
            || !scope
                .split(' ')
                .all(|required| permits(&previous.scope, required))
        {
            return oauth_error(400, "invalid_scope");
        }
        if next.refresh.len() >= MAX_REFRESH {
            return oauth_error(503, "temporarily_unavailable");
        }
        let token = crypto::random();
        next.refresh.get_mut(&key).expect("unexpired token").rotated = true;
        // All refresh tokens in a family share an expiry so replay markers survive until the family expires.
        next.refresh.insert(
            crypto::encode(&crypto::digest(&token)),
            super::state::Refresh {
                scope: scope.clone(),
                ..previous.clone()
            },
        );
        let scope = scope.clone();
        let family = previous.family_id.clone();
        let access_expiry = now + u64::from(self.config.access_token_ttl_secs);
        let expiry = next.access_expiry.entry(family.clone()).or_default();
        *expiry = (*expiry).max(access_expiry);
        if let Err(error) = state.commit(next, &self.config.state_path) {
            return unavailable(error);
        }
        self.token_response(&id, &scope, &token, &family, access_expiry)
    }

    fn token_response(
        &self,
        id: &str,
        scope: &str,
        refresh: &str,
        family: &str,
        access_expiry: u64,
    ) -> HttpResponse {
        json_response(
            StatusCode(200),
            &json!({
                "access_token": self.sign(id, scope, family, access_expiry),
                "token_type": "Bearer",
                "expires_in": self.config.access_token_ttl_secs,
                "refresh_token": refresh,
                "scope": scope
            }),
        )
    }

    pub(super) fn revoke(&self, request: &dyn Request, form: Form) -> HttpResponse {
        let Some(id) = self.authenticate(request, &form) else {
            return invalid_client();
        };
        let raw = form_value(&form, "token");
        let key = crypto::encode(&crypto::digest(raw));
        let claims = self.verify_signature(raw).filter(|claims| claims.sub == id);
        let mut state = self.state.lock().unwrap();
        let family = state
            .refresh
            .get(&key)
            .filter(|token| token.client_id == id)
            .map(|token| (token.family_id.as_str(), 0))
            .or_else(|| {
                claims
                    .as_ref()
                    .map(|claims| (claims.fid.as_str(), claims.exp))
            });
        if let Some((family, expiry)) = family {
            let mut next = state.clone();
            next.prune(now());
            next.revoke_family(family, expiry);
            if let Err(error) = state.commit(next, &self.config.state_path) {
                return unavailable(error);
            }
        }
        text_response(StatusCode(200), "")
    }
}

fn check_secret(client: &Client, secret: &str) -> bool {
    client
        .secret_hash
        .is_some_and(|expected| crypto::equal(&expected, &crypto::digest(secret)))
}

fn basic_credentials(encoded: &str) -> Option<(String, String)> {
    let unpadded = encoded.trim_end_matches('=');
    let padding = encoded.len() - unpadded.len();
    if unpadded.contains(['-', '_'])
        || (padding > 0 && (padding > 2 || !encoded.len().is_multiple_of(4)))
    {
        return None;
    }
    let decoded = crypto::decode(&unpadded.replace('+', "-").replace('/', "_"))?;
    let decoded = std::str::from_utf8(&decoded).ok()?;
    let (id, secret) = decoded.split_once(':')?;
    fn decode_field(raw: &str) -> String {
        form_urlencoded::parse(format!("value={}", raw.replace('&', "%26")).as_bytes())
            .next()
            .map(|(_, value)| value.into_owned())
            .unwrap_or_default()
    }
    Some((decode_field(id), decode_field(secret)))
}

fn invalid_client() -> HttpResponse {
    oauth_error(401, "invalid_client").with_header(super::transport::response_header(
        "WWW-Authenticate",
        "Basic realm=\"open-archive\"",
    ))
}

impl Authorization {
    fn redirect(&self, field: &str, value: &str) -> HttpResponse {
        redirect(&self.redirect_uri, self.state.as_deref(), field, value)
    }
}

fn redirect(redirect: &str, state: Option<&str>, field: &str, value: &str) -> HttpResponse {
    let mut params = form_urlencoded::Serializer::new(String::new());
    params.append_pair(field, value);
    if let Some(state) = state {
        params.append_pair("state", state);
    }
    let separator = if redirect.contains('?') { "&" } else { "?" };
    let mut response = text_response(StatusCode(302), "");
    set_header(
        &mut response,
        "Location",
        &format!("{redirect}{separator}{}", params.finish()),
    );
    response
}

fn escape_html(raw: &str) -> String {
    raw.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consent_slots_expire_and_evict_oldest_per_client() {
        let auth = |id: &str| Authorization {
            client_id: id.to_owned(),
            registered: true,
            redirect_uri: "https://client.example/callback".into(),
            scope: "mcp".into(),
            state: None,
            challenge: [0; 32],
        };
        let mut pending = PendingConsents::default();
        assert!(pending.insert("expired".into(), auth("other"), 1));
        for i in 0..MAX_PENDING * 2 {
            assert!(pending.insert(i.to_string(), auth("repeat"), 601));
        }
        assert!(pending.remove("expired").is_none());
        assert!(pending.remove("0").is_none());
        assert_eq!(pending.entries.len(), MAX_PENDING_PER_CLIENT);
        assert!(pending.insert("different".into(), auth("different"), 601));
        assert!(pending.remove(&(MAX_PENDING * 2 - 1).to_string()).is_some());
    }
}
