use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{json, Value};
use tiny_http::Header;
use url::{form_urlencoded, Url};

use super::*;
use crate::{
    config::RemoteMcpConfig,
    http::{response::HttpResponse, router, CimdFetcher, RemoteMcpRuntime},
};

const BASE: &str = "https://archive.example";
const RESOURCE: &str = "https://archive.example/mcp";
const CALLBACK: &str = "https://client.example/callback?existing=1";
const VERIFIER: &str = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
const CHALLENGE: &str = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
const PASS: &str = "owner password";

struct Fixture {
    directory: tempfile::TempDir,
    app: Arc<ArchiveApplication>,
}

impl Fixture {
    fn new() -> Self {
        Self {
            directory: tempfile::tempdir().unwrap(),
            app: test_app(MockStore {
                artifacts: Vec::new(),
                review_candidates: Vec::new(),
            }),
        }
    }

    fn config(&self) -> RemoteMcpConfig {
        RemoteMcpConfig {
            public_base_url: BASE.to_owned(),
            owner_passphrase: PASS.to_owned(),
            signing_key: None,
            state_path: self.directory.path().join("private/state.json"),
            allowed_origins: vec!["https://browser.example".to_owned()],
            access_token_ttl_secs: 3600,
            refresh_token_ttl_secs: 2592000,
            auth_code_ttl_secs: 300,
            allow_cimd: true,
            allow_dcr: true,
        }
    }

    fn runtime(&self) -> RemoteMcpRuntime {
        RemoteMcpRuntime::new(self.config()).unwrap()
    }

    fn request(
        &self,
        runtime: Option<&RemoteMcpRuntime>,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> HttpResponse {
        let mut request = TestRequest::new()
            .with_method(method)
            .with_path(path)
            // tiny_http's in-memory fixture requires a static body.
            .with_body(if body.is_empty() {
                ""
            } else {
                Box::leak(body.to_owned().into_boxed_str())
            });
        for (name, value) in headers {
            request = request.with_header(Header::from_bytes(*name, *value).unwrap());
        }
        let mut request: tiny_http::Request = request.into();
        router::route(&mut request, &self.app, runtime)
    }

    fn get(&self, runtime: &RemoteMcpRuntime, path: &str) -> HttpResponse {
        self.request(Some(runtime), Method::Get, path, &[], "")
    }

    fn form(
        &self,
        runtime: &RemoteMcpRuntime,
        path: &str,
        headers: &[(&str, &str)],
        fields: &[(&str, &str)],
    ) -> HttpResponse {
        let mut headers = headers.to_vec();
        headers.push(("Content-Type", "application/x-www-form-urlencoded"));
        self.request(
            Some(runtime),
            Method::Post,
            path,
            &headers,
            &encoded(fields),
        )
    }

    fn register(&self, runtime: &RemoteMcpRuntime, auth: &str) -> Value {
        let body =
            json!({"redirect_uris":[CALLBACK], "token_endpoint_auth_method":auth}).to_string();
        let response = self.request(
            Some(runtime),
            Method::Post,
            "/oauth/register",
            &[("Content-Type", "application/json")],
            &body,
        );
        assert_eq!(response.status_code(), StatusCode(201));
        assert_eq!(response_header(&response, "Cache-Control"), "no-store");
        response_json(response)
    }

    fn start(&self, runtime: &RemoteMcpRuntime, id: &str, scope: &str) -> HttpResponse {
        self.get(
            runtime,
            &authorize_url(id, scope, CALLBACK, "S256", RESOURCE),
        )
    }

    fn approve(&self, runtime: &RemoteMcpRuntime, page: &HttpResponse, pass: &str) -> HttpResponse {
        let (cookie, csrf) = consent_cookie(page);
        self.form(
            runtime,
            "/oauth/authorize",
            &[("Cookie", cookie)],
            &[
                ("csrf", csrf),
                ("passphrase", pass),
                ("decision", "approve"),
            ],
        )
    }

    fn mcp(&self, runtime: &RemoteMcpRuntime, token: &str, body: &str) -> HttpResponse {
        self.request(
            Some(runtime),
            Method::Post,
            "/mcp",
            &[
                ("Authorization", &format!("Bearer {token}")),
                ("Content-Type", "application/json"),
                ("Accept", "application/json, text/event-stream"),
                ("MCP-Protocol-Version", "2025-06-18"),
            ],
            body,
        )
    }
}

fn response_header<'a>(response: &'a HttpResponse, name: &'static str) -> &'a str {
    response
        .headers()
        .iter()
        .find(|header| header.field.equiv(name))
        .unwrap()
        .value
        .as_str()
}

fn response_json(response: HttpResponse) -> Value {
    serde_json::from_str(&response_body_string(response)).unwrap()
}

fn encoded(fields: &[(&str, &str)]) -> String {
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(fields)
        .finish()
}

fn authorize_url(id: &str, scope: &str, redirect: &str, method: &str, resource: &str) -> String {
    format!(
        "/oauth/authorize?{}",
        encoded(&[
            ("response_type", "code"),
            ("client_id", id),
            ("redirect_uri", redirect),
            ("scope", scope),
            ("resource", resource),
            ("state", "<client & state>"),
            ("code_challenge", CHALLENGE),
            ("code_challenge_method", method),
        ])
    )
}

fn consent_cookie(response: &HttpResponse) -> (&str, &str) {
    let cookie = response_header(response, "Set-Cookie")
        .split(';')
        .next()
        .unwrap();
    (cookie, cookie.split_once('=').unwrap().1)
}

fn code_from(response: &HttpResponse) -> String {
    assert_eq!(response.status_code(), StatusCode(302));
    assert_eq!(response_header(response, "Cache-Control"), "no-store");
    let url = Url::parse(response_header(response, "Location")).unwrap();
    let query: std::collections::HashMap<_, _> = url.query_pairs().into_owned().collect();
    assert_eq!(query["state"], "<client & state>");
    query["code"].clone()
}

fn code_fields<'a>(id: &'a str, code: &'a str, verifier: &'a str) -> [(&'a str, &'a str); 6] {
    [
        ("grant_type", "authorization_code"),
        ("client_id", id),
        ("code", code),
        ("redirect_uri", CALLBACK),
        ("code_verifier", verifier),
        ("resource", RESOURCE),
    ]
}

#[test]
fn discovery_and_http_gatekeeping() {
    let fixture = Fixture::new();
    let runtime = fixture.runtime();
    for path in [
        "/mcp",
        "/.well-known/oauth-protected-resource",
        "/.well-known/oauth-protected-resource/mcp",
        "/.well-known/oauth-authorization-server",
        "/oauth/authorize",
        "/oauth/token",
        "/oauth/revoke",
        "/oauth/register",
    ] {
        assert_eq!(
            fixture
                .request(None, Method::Get, path, &[], "")
                .status_code(),
            StatusCode(404)
        );
    }
    for path in [
        "/.well-known/oauth-protected-resource",
        "/.well-known/oauth-protected-resource/mcp",
    ] {
        let response = fixture.get(&runtime, path);
        assert_eq!(response.status_code(), StatusCode(200));
        let metadata = response_json(response);
        assert_eq!(metadata["resource"], RESOURCE);
        assert_eq!(
            metadata["scopes_supported"],
            json!(["mcp", "mcp:read", "mcp:write"])
        );
        assert_eq!(metadata["authorization_servers"], json!([BASE]));
    }
    let metadata = response_json(fixture.get(&runtime, "/.well-known/oauth-authorization-server"));
    assert_eq!(metadata["issuer"], BASE);
    assert_eq!(
        metadata["registration_endpoint"],
        format!("{BASE}/oauth/register")
    );
    assert_eq!(metadata["client_id_metadata_document_supported"], true);
    assert_eq!(
        metadata["code_challenge_methods_supported"],
        json!(["S256"])
    );

    for method in [Method::Get, Method::Delete] {
        let response = fixture.request(Some(&runtime), method, "/mcp", &[], "");
        assert_eq!(response.status_code(), StatusCode(405));
        assert_eq!(response_header(&response, "Allow"), "POST, OPTIONS");
    }
    let forbidden = fixture.request(
        Some(&runtime),
        Method::Options,
        "/mcp",
        &[("Origin", "https://archive.example.evil")],
        "",
    );
    assert_eq!(forbidden.status_code(), StatusCode(403));
    for origin in [BASE, "https://browser.example"] {
        let response = fixture.request(
            Some(&runtime),
            Method::Options,
            "/mcp",
            &[("Origin", origin)],
            "",
        );
        assert_eq!(response.status_code(), StatusCode(204));
        assert_eq!(
            response_header(&response, "Access-Control-Allow-Origin"),
            origin
        );
        assert_eq!(
            response_header(&response, "Access-Control-Allow-Methods"),
            "POST, OPTIONS"
        );
    }
    let response = fixture.request(Some(&runtime), Method::Post, "/mcp", &[], "");
    assert_eq!(response.status_code(), StatusCode(401));
    assert_eq!(response_header(&response, "WWW-Authenticate"), format!("Bearer realm=\"open-archive\", resource_metadata=\"{BASE}/.well-known/oauth-protected-resource\""));
    let response = fixture.mcp(&runtime, "bogus", "{}");
    assert_eq!(response.status_code(), StatusCode(401));
    assert!(response_header(&response, "WWW-Authenticate").contains("error=\"invalid_token\""));
    for path in ["/mcp", "/oauth/token"] {
        assert_eq!(
            fixture
                .request(
                    Some(&runtime),
                    Method::Post,
                    path,
                    &[("Content-Length", "1048577")],
                    ""
                )
                .status_code(),
            StatusCode(413)
        );
    }

    let mut config = fixture.config();
    config.allow_dcr = false;
    config.allow_cimd = false;
    let runtime = RemoteMcpRuntime::new(config).unwrap();
    assert_eq!(
        fixture
            .request(Some(&runtime), Method::Post, "/oauth/register", &[], "")
            .status_code(),
        StatusCode(404)
    );
    let metadata = response_json(fixture.get(&runtime, "/.well-known/oauth-authorization-server"));
    assert!(metadata.get("registration_endpoint").is_none());
    assert_eq!(metadata["client_id_metadata_document_supported"], false);
}

#[test]
fn authorization_pkce_scopes_rotation_reuse_and_restart() {
    let fixture = Fixture::new();
    let runtime = fixture.runtime();
    let registration = fixture.register(&runtime, "none");
    let id = registration["client_id"].as_str().unwrap();
    let invalid_redirect = fixture.get(
        &runtime,
        &authorize_url(
            id,
            "mcp",
            "https://attacker.example/callback",
            "S256",
            RESOURCE,
        ),
    );
    assert_eq!(invalid_redirect.status_code(), StatusCode(400));
    assert!(invalid_redirect
        .headers()
        .iter()
        .all(|header| !header.field.equiv("Location")));
    for (method, resource, scope, error) in [
        ("plain", RESOURCE, "mcp", "invalid_request"),
        ("", RESOURCE, "mcp", "invalid_request"),
        (
            "S256",
            "https://archive.example/other",
            "mcp",
            "invalid_target",
        ),
        ("S256", RESOURCE, "unrecognized", "invalid_scope"),
    ] {
        let response = fixture.get(
            &runtime,
            &authorize_url(id, scope, CALLBACK, method, resource),
        );
        assert_eq!(response.status_code(), StatusCode(400));
        assert!(response
            .headers()
            .iter()
            .all(|header| !header.field.equiv("Location")));
        assert_eq!(response_json(response)["error"], error);
    }
    let page = fixture.start(&runtime, id, "mcp");
    assert_eq!(page.status_code(), StatusCode(200));
    assert_eq!(
        response_header(&page, "Content-Type"),
        "text/html; charset=utf-8"
    );
    assert_eq!(response_header(&page, "X-Frame-Options"), "DENY");
    let csp = response_header(&page, "Content-Security-Policy");
    assert!(csp.contains("frame-ancestors 'none'"));
    assert!(!csp.contains("form-action"));
    let set_cookie = response_header(&page, "Set-Cookie");
    assert!(set_cookie.ends_with("; Secure"));
    assert!(set_cookie.contains("HttpOnly; SameSite=Lax"));
    let (cookie, csrf) = consent_cookie(&page);
    for headers in [vec![], vec![("Cookie", "oa_remote_mcp_csrf=wrong")]] {
        let response = fixture.form(
            &runtime,
            "/oauth/authorize",
            &headers,
            &[
                ("csrf", csrf),
                ("decision", "approve"),
                ("passphrase", PASS),
            ],
        );
        assert_eq!(response.status_code(), StatusCode(403));
    }
    let failed = fixture.approve(&runtime, &page, "bad passphrase");
    assert_eq!(failed.status_code(), StatusCode(401));
    let (new_cookie, _) = consent_cookie(&failed);
    assert_ne!(new_cookie, cookie);
    assert_eq!(
        fixture.approve(&runtime, &page, PASS).status_code(),
        StatusCode(403)
    );

    let code = code_from(&fixture.approve(&runtime, &failed, PASS));
    let exchange = |fields: &[(&str, &str)]| fixture.form(&runtime, "/oauth/token", &[], fields);
    let mut fields = code_fields(id, &code, VERIFIER);
    fields[5].1 = BASE;
    assert_eq!(response_json(exchange(&fields))["error"], "invalid_target");
    assert_eq!(
        response_json(exchange(&code_fields(id, &code, CHALLENGE)))["error"],
        "invalid_grant"
    );
    fields = code_fields(id, &code, VERIFIER);
    fields[3].1 = "https://client.example/";
    assert_eq!(response_json(exchange(&fields))["error"], "invalid_grant");
    let response = exchange(&code_fields(id, &code, VERIFIER));
    assert_eq!(response.status_code(), StatusCode(200));
    assert_eq!(response_header(&response, "Pragma"), "no-cache");
    let initial = response_json(response);
    let access = initial["access_token"].as_str().unwrap();
    let original = initial["refresh_token"].as_str().unwrap();
    assert_eq!(
        response_json(exchange(&code_fields(id, &code, VERIFIER)))["error"],
        "invalid_grant"
    );

    drop(runtime);
    let runtime = fixture.runtime();
    let ping = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
    assert_eq!(
        response_json(fixture.mcp(&runtime, access, ping))["result"],
        json!({})
    );
    assert_eq!(
        fixture
            .mcp(&runtime, &format!("{access}A"), ping)
            .status_code(),
        StatusCode(401)
    );
    let rotate = |token: &str, scope: &str| {
        fixture.form(
            &runtime,
            "/oauth/token",
            &[],
            &[
                ("grant_type", "refresh_token"),
                ("client_id", id),
                ("refresh_token", token),
                ("scope", scope),
                ("resource", RESOURCE),
            ],
        )
    };
    let narrowed = response_json(rotate(original, "mcp:read"));
    let reader = narrowed["access_token"].as_str().unwrap();
    let rotated = narrowed["refresh_token"].as_str().unwrap();
    assert_ne!(original, rotated);
    assert_eq!(
        response_json(rotate(rotated, "mcp:write"))["error"],
        "invalid_scope"
    );
    let read =
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"list_artifacts"}}"#;
    let write = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"record_review_decision"}}"#;
    assert_eq!(
        fixture.mcp(&runtime, reader, read).status_code(),
        StatusCode(200)
    );
    let denied = fixture.mcp(&runtime, reader, write);
    assert_eq!(denied.status_code(), StatusCode(403));
    assert!(response_header(&denied, "WWW-Authenticate").contains("insufficient_scope"));
    assert_eq!(
        fixture.mcp(&runtime, access, write).status_code(),
        StatusCode(200)
    );

    assert_eq!(
        response_json(rotate(original, "mcp:read"))["error"],
        "invalid_grant"
    );
    for token in [access, reader] {
        let denied = fixture.mcp(&runtime, token, ping);
        assert_eq!(denied.status_code(), StatusCode(401));
        assert!(response_header(&denied, "WWW-Authenticate").contains("invalid_token"));
    }
    drop(runtime);
    let runtime = fixture.runtime();
    let response = fixture.form(
        &runtime,
        "/oauth/token",
        &[],
        &[
            ("grant_type", "refresh_token"),
            ("client_id", id),
            ("refresh_token", rotated),
        ],
    );
    assert_eq!(response_json(response)["error"], "invalid_grant");
    for token in [access, reader] {
        assert_eq!(
            fixture.mcp(&runtime, token, ping).status_code(),
            StatusCode(401)
        );
    }
    let state = std::fs::read_to_string(fixture.config().state_path).unwrap();
    assert!(!state.contains(original) && !state.contains(rotated) && !state.contains(PASS));
    assert!(state.contains("signing_key_b64"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let path = fixture.config().state_path;
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        assert_eq!(
            path.parent()
                .unwrap()
                .metadata()
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
    }
}

#[test]
fn cimd_consent_cache_deny_and_public_exchange() {
    struct MetadataFetcher(Arc<AtomicUsize>);
    impl CimdFetcher for MetadataFetcher {
        fn fetch(&self, url: &Url) -> Option<Vec<u8>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Some(json!({"client_id":url.as_str(), "redirect_uris":[CALLBACK], "token_endpoint_auth_method":"none"}).to_string().into_bytes())
        }
    }

    let fixture = Fixture::new();
    let count = Arc::new(AtomicUsize::new(0));
    let runtime = RemoteMcpRuntime::with_cimd_fetcher(
        fixture.config(),
        Box::new(MetadataFetcher(count.clone())),
    )
    .unwrap();
    let id = "https://client.example/metadata?markup=<script>";
    // A valid CIMD client ID must match its metadata byte-for-byte.
    let mismatched = fixture.start(&runtime, id, "mcp");
    assert_eq!(mismatched.status_code(), StatusCode(400));
    let id = "https://client.example/metadata?one=1&two=2";
    let page = fixture.start(&runtime, id, "mcp:write");
    let deny = |page: &HttpResponse, pass| {
        let (cookie, csrf) = consent_cookie(page);
        fixture.form(
            &runtime,
            "/oauth/authorize",
            &[("Cookie", cookie)],
            &[("csrf", csrf), ("decision", "deny"), ("passphrase", pass)],
        )
    };
    let rejected = deny(&page, "");
    assert_eq!(rejected.status_code(), StatusCode(401));
    assert!(rejected
        .headers()
        .iter()
        .all(|header| !header.field.equiv("Location")));
    let response = deny(&rejected, PASS);
    assert_eq!(response.status_code(), StatusCode(302));
    assert!(response_header(&response, "Location").contains("error=access_denied"));
    assert!(response_body_string(page).contains("one=1&amp;two=2"));

    let code =
        code_from(&fixture.approve(&runtime, &fixture.start(&runtime, id, "mcp:write"), PASS));
    let token = response_json(fixture.form(
        &runtime,
        "/oauth/token",
        &[],
        &code_fields(id, &code, VERIFIER),
    ));
    let access = token["access_token"].as_str().unwrap();
    assert_eq!(count.load(Ordering::Relaxed), 2);
    let read =
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"list_artifacts"}}"#;
    let write = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"record_review_decision"}}"#;
    assert_eq!(
        fixture.mcp(&runtime, access, read).status_code(),
        StatusCode(403)
    );
    assert_eq!(
        fixture.mcp(&runtime, access, write).status_code(),
        StatusCode(200)
    );

    let refresh = token["refresh_token"].as_str().unwrap();
    for token in [refresh, "unknown"] {
        let response = fixture.form(
            &runtime,
            "/oauth/revoke",
            &[],
            &[("client_id", id), ("token", token)],
        );
        assert_eq!(response.status_code(), StatusCode(200));
    }
    let response = fixture.form(
        &runtime,
        "/oauth/token",
        &[],
        &[
            ("grant_type", "refresh_token"),
            ("client_id", id),
            ("refresh_token", refresh),
        ],
    );
    assert_eq!(response_json(response)["error"], "invalid_grant");
}

#[test]
fn confidential_client_authentication_and_mcp_envelopes() {
    let fixture = Fixture::new();
    let runtime = fixture.runtime();
    let mut access = String::new();
    for method in ["client_secret_post", "client_secret_basic"] {
        let registration = fixture.register(&runtime, method);
        let id = registration["client_id"].as_str().unwrap();
        let secret = registration["client_secret"].as_str().unwrap();
        let code = code_from(&fixture.approve(&runtime, &fixture.start(&runtime, id, "mcp"), PASS));
        let fields = code_fields(id, &code, VERIFIER);
        let missing = fixture.form(&runtime, "/oauth/token", &[], &fields);
        assert_eq!(missing.status_code(), StatusCode(401));
        assert_eq!(response_json(missing)["error"], "invalid_client");

        let token = if method == "client_secret_post" {
            let mut fields = fields.to_vec();
            fields.push(("client_secret", secret));
            fixture.form(&runtime, "/oauth/token", &[], &fields)
        } else {
            let basic = format!(
                "Basic {}",
                standard_base64(format!("{id}:{secret}").as_bytes())
            );
            fixture.form(
                &runtime,
                "/oauth/token",
                &[("Authorization", &basic)],
                &fields,
            )
        };
        assert_eq!(token.status_code(), StatusCode(200));
        access = response_json(token)["access_token"]
            .as_str()
            .unwrap()
            .to_owned();
        let persisted = std::fs::read_to_string(fixture.config().state_path).unwrap();
        assert!(!persisted.contains(secret));
    }

    for (payload, status, code) in [
        ("{", 400, Some(-32700)),
        ("[]", 400, Some(-32600)),
        (r#"{"jsonrpc":"2.0"}"#, 400, Some(-32600)),
        (r#"{"jsonrpc":"2.0","id":1}"#, 400, Some(-32600)),
        (
            r#"{"jsonrpc":"2.0","id":1,"result":null,"error":{}}"#,
            400,
            Some(-32600),
        ),
        (r#"{"jsonrpc":"2.0","result":{}}"#, 400, Some(-32600)),
        (
            r#"{"jsonrpc":"2.0","id":1,"method":"ping","result":null}"#,
            400,
            Some(-32600),
        ),
        (
            r#"{"jsonrpc":"2.0","method":"ping","error":null}"#,
            400,
            Some(-32600),
        ),
        (r#"{"jsonrpc":"2.0","method":""}"#, 400, Some(-32600)),
        (r#"{"jsonrpc":"2.0","method":1}"#, 400, Some(-32600)),
        (
            r#"{"jsonrpc":"2.0","method":"ping","params":null}"#,
            400,
            Some(-32600),
        ),
        (
            r#"{"jsonrpc":"2.0","method":"ping","params":"scalar"}"#,
            400,
            Some(-32600),
        ),
        (
            r#"{"jsonrpc":"2.0","id":null,"method":"ping"}"#,
            400,
            Some(-32600),
        ),
        (
            r#"{"jsonrpc":"2.0","id":true,"method":"ping"}"#,
            400,
            Some(-32600),
        ),
        (
            r#"{"jsonrpc":"2.0","id":{},"method":"ping"}"#,
            400,
            Some(-32600),
        ),
        (r#"{"jsonrpc":"2.0","id":[],"result":1}"#, 400, Some(-32600)),
        (
            r#"{"jsonrpc":"2.0","id":1,"method":"ping","params":[]}"#,
            200,
            None,
        ),
        (
            r#"{"jsonrpc":"2.0","id":"a","error":{"code":-32600,"message":"Invalid Request"}}"#,
            202,
            None,
        ),
        (
            r#"{"jsonrpc":"1.0","id":1,"method":"ping"}"#,
            400,
            Some(-32600),
        ),
        (
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
            202,
            None,
        ),
        (r#"{"jsonrpc":"2.0","id":1,"result":{}}"#, 202, None),
    ] {
        let response = fixture.mcp(&runtime, &access, payload);
        assert_eq!(response.status_code(), StatusCode(status));
        if let Some(code) = code {
            assert_eq!(response_json(response)["error"]["code"], code);
        } else if status == 202 {
            assert!(response_body_string(response).is_empty());
        }
    }
    let response = fixture.mcp(&runtime, &access, r#"{"jsonrpc":"2.0","id":"init","method":"initialize","params":{"protocolVersion":"2025-06-18"}}"#);
    assert_eq!(response.status_code(), StatusCode(200));
    assert_eq!(
        response_json(response)["result"]["protocolVersion"],
        "2025-06-18"
    );

    for (content_type, accept, version, status) in [
        ("text/plain", "application/json", "2025-11-25", 415),
        ("application/json", "text/event-stream", "2025-11-25", 406),
        (
            "application/json",
            "application/json;q=0",
            "2025-11-25",
            406,
        ),
        ("application/json", "*/*", "2025-03-26", 200),
        ("application/json", "application/*", "2020-01-01", 400),
    ] {
        let response = fixture.request(
            Some(&runtime),
            Method::Post,
            "/mcp",
            &[
                ("Content-Type", content_type),
                ("Accept", accept),
                ("MCP-Protocol-Version", version),
                ("Authorization", &format!("Bearer {access}")),
                ("Origin", BASE),
            ],
            r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#,
        );
        assert_eq!(response.status_code(), StatusCode(status));
        assert_eq!(
            response_header(&response, "Access-Control-Allow-Origin"),
            BASE
        );
    }
}

fn standard_base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut result = String::new();
    for chunk in bytes.chunks(3) {
        let a = chunk[0];
        let b = *chunk.get(1).unwrap_or(&0);
        let c = *chunk.get(2).unwrap_or(&0);
        result.push(ALPHABET[(a >> 2) as usize] as char);
        result.push(ALPHABET[(((a & 3) << 4) | (b >> 4)) as usize] as char);
        result.push(if chunk.len() > 1 {
            ALPHABET[(((b & 15) << 2) | (c >> 6)) as usize] as char
        } else {
            '='
        });
        result.push(if chunk.len() > 2 {
            ALPHABET[(c & 63) as usize] as char
        } else {
            '='
        });
    }
    result
}

#[test]
fn metadata_supports_public_base_path() {
    let fixture = Fixture::new();
    let mut config = fixture.config();
    config.public_base_url = format!("{BASE}/archive/");
    let runtime = RemoteMcpRuntime::new(config).unwrap();
    for path in [
        "/.well-known/oauth-protected-resource/archive/mcp",
        "/archive/.well-known/oauth-protected-resource",
    ] {
        let metadata = response_json(fixture.get(&runtime, path));
        assert_eq!(metadata["resource"], format!("{BASE}/archive/mcp"));
    }
    let metadata =
        response_json(fixture.get(&runtime, "/.well-known/oauth-authorization-server/archive"));
    assert_eq!(metadata["issuer"], format!("{BASE}/archive"));
    let response = fixture.request(Some(&runtime), Method::Post, "/archive/mcp", &[], "");
    assert_eq!(response.status_code(), StatusCode(401));
    assert!(response_header(&response, "WWW-Authenticate")
        .contains("/archive/.well-known/oauth-protected-resource"));
}

#[test]
fn oversized_chunked_requests_are_bounded_without_content_length() {
    let fixture = Fixture::new();
    let runtime = fixture.runtime();
    let size = 1024 * 1024 + 1;
    let chunked = format!("{size:x}\r\n{}\r\n0\r\n\r\n", "x".repeat(size));
    let response = fixture.request(
        Some(&runtime),
        Method::Post,
        "/mcp",
        &[("Transfer-Encoding", "chunked")],
        &chunked,
    );
    assert_eq!(response.status_code(), StatusCode(413));
}

#[test]
fn concurrent_code_exchanges_only_issue_one_refresh_token() {
    let fixture = Fixture::new();
    let runtime = fixture.runtime();
    let registration = fixture.register(&runtime, "none");
    let id = registration["client_id"].as_str().unwrap();
    let code = code_from(&fixture.approve(&runtime, &fixture.start(&runtime, id, "mcp"), PASS));
    let fields = code_fields(id, &code, VERIFIER);
    let exchange = || {
        fixture
            .form(&runtime, "/oauth/token", &[], &fields)
            .status_code()
            .0
    };
    let mut statuses = std::thread::scope(|scope| {
        let other = scope.spawn(exchange);
        [exchange(), other.join().unwrap()]
    });
    statuses.sort_unstable();
    assert_eq!(statuses, [200, 400]);
}

#[test]
fn refresh_binding_and_both_token_revocation_paths_survive_restart() {
    let fixture = Fixture::new();
    let ping = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
    let runtime = fixture.runtime();
    let registration = fixture.register(&runtime, "none");
    let id = registration["client_id"].as_str().unwrap();
    let issue = |runtime: &RemoteMcpRuntime| {
        let code = code_from(&fixture.approve(runtime, &fixture.start(runtime, id, "mcp"), PASS));
        response_json(fixture.form(
            runtime,
            "/oauth/token",
            &[],
            &code_fields(id, &code, VERIFIER),
        ))
    };
    let rotate = |runtime: &RemoteMcpRuntime, refresh: &str| {
        fixture.form(
            runtime,
            "/oauth/token",
            &[],
            &[
                ("grant_type", "refresh_token"),
                ("client_id", id),
                ("refresh_token", refresh),
            ],
        )
    };

    let grant = issue(&runtime);
    let refresh = grant["refresh_token"].as_str().unwrap();
    drop(runtime);
    let mut changed = fixture.config();
    changed.public_base_url = "https://changed.example".into();
    let runtime = RemoteMcpRuntime::new(changed).unwrap();
    assert_eq!(
        response_json(rotate(&runtime, refresh))["error"],
        "invalid_grant"
    );
    drop(runtime);

    let runtime = fixture.runtime();
    let other = issue(&runtime);
    drop(runtime);
    for (grant, revoke_field) in [(&grant, "access_token"), (&other, "refresh_token")] {
        let mut config = fixture.config();
        config.access_token_ttl_secs += 60;
        let runtime = RemoteMcpRuntime::new(config).unwrap();
        let original = grant["access_token"].as_str().unwrap();
        let refresh = grant["refresh_token"].as_str().unwrap();
        let rotated = response_json(rotate(&runtime, refresh));
        let current = rotated["access_token"].as_str().unwrap();
        assert_ne!(current, original);
        let new_refresh = rotated["refresh_token"].as_str().unwrap();
        assert_eq!(
            fixture.mcp(&runtime, current, ping).status_code(),
            StatusCode(200)
        );
        assert_eq!(
            fixture
                .form(
                    &runtime,
                    "/oauth/revoke",
                    &[],
                    &[
                        ("client_id", id),
                        ("token", grant[revoke_field].as_str().unwrap()),
                    ]
                )
                .status_code(),
            StatusCode(200)
        );
        drop(runtime);
        let runtime = fixture.runtime();
        for access in [original, current] {
            let denied = fixture.mcp(&runtime, access, ping);
            assert_eq!(denied.status_code(), StatusCode(401));
            assert!(response_header(&denied, "WWW-Authenticate").contains("invalid_token"));
        }
        assert_eq!(
            response_json(rotate(&runtime, new_refresh))["error"],
            "invalid_grant"
        );
    }
}

#[test]
fn registration_at_capacity_reclaims_only_unapproved_clients() {
    let fixture = Fixture::new();
    let runtime = fixture.runtime();
    let registration = fixture.register(&runtime, "none");
    let approved = registration["client_id"].as_str().unwrap();
    let code =
        code_from(&fixture.approve(&runtime, &fixture.start(&runtime, approved, "mcp"), PASS));
    assert_eq!(
        fixture
            .form(
                &runtime,
                "/oauth/token",
                &[],
                &code_fields(approved, &code, VERIFIER)
            )
            .status_code(),
        StatusCode(200)
    );
    drop(runtime);

    let path = fixture.config().state_path;
    let mut data: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let clients = data["clients"].as_object_mut().unwrap();
    assert_eq!(clients[approved]["approved"], true);
    let timestamp = clients[approved]["registered_at"].as_u64().unwrap();
    for i in 0..255 {
        clients.insert(
            format!("client-{i}"),
            json!({
                "registered_at": timestamp - u64::from(i == 0),
                "approved": false,
                "redirect_uris": [CALLBACK],
                "token_endpoint_auth_method": "none",
                "secret_hash": null
            }),
        );
    }
    std::fs::write(&path, serde_json::to_vec(&data).unwrap()).unwrap();
    let runtime = fixture.runtime();
    let added = fixture.register(&runtime, "none");
    assert_eq!(
        fixture.start(&runtime, approved, "mcp").status_code(),
        StatusCode(200)
    );
    assert_eq!(
        fixture.start(&runtime, "client-0", "mcp").status_code(),
        StatusCode(400)
    );
    assert_eq!(
        fixture
            .start(&runtime, added["client_id"].as_str().unwrap(), "mcp")
            .status_code(),
        StatusCode(200)
    );
}
