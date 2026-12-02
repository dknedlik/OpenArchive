use crate::http::request::Request;
use serde_json::Value;
use tiny_http::{Header, Method, Response, StatusCode};

use crate::{
    app::ArchiveApplication,
    http::{
        request::split_request_url,
        response::{json_response, text_response, HttpResponse},
    },
    mcp,
};

use super::{
    oauth::{oauth_error, parse_form, Form},
    permits, RemoteMcpRuntime,
};

pub(in crate::http) const BODY_LIMIT: usize = 1024 * 1024;

pub(super) fn header<'a>(request: &'a dyn Request, name: &'static str) -> Option<&'a str> {
    request
        .headers()
        .iter()
        .find(|header| header.field.equiv(name))
        .map(|header| header.value.as_str())
}

pub(super) fn response_header(name: &str, value: &str) -> Header {
    Header::from_bytes(name, value).expect("valid response header")
}

pub(super) fn set_header(response: &mut HttpResponse, name: &str, value: &str) {
    response.add_header(response_header(name, value));
}

fn empty(status: u16) -> HttpResponse {
    Response::from_data(Vec::new()).with_status_code(StatusCode(status))
}

fn allow(methods: &str) -> HttpResponse {
    empty(405).with_header(response_header("Allow", methods))
}

fn is_content_type(request: &dyn Request, expected: &str) -> bool {
    header(request, "Content-Type").is_some_and(|value| {
        value
            .split(';')
            .next()
            .is_some_and(|media| media.trim().eq_ignore_ascii_case(expected))
    })
}

fn accepts_json(request: &dyn Request) -> bool {
    let mut accepts = request
        .headers()
        .iter()
        .filter(|header| header.field.equiv("Accept"))
        .peekable();
    if accepts.peek().is_none() {
        return true;
    }
    accepts
        .flat_map(|header| header.value.as_str().split(','))
        .filter_map(|media| {
            let mut parts = media.split(';').map(str::trim);
            let priority = match parts.next()?.to_ascii_lowercase().as_str() {
                "application/json" => 2,
                "application/*" => 1,
                "*/*" => 0,
                _ => return None,
            };
            let acceptable = parts.all(|part| {
                part.split_once('=').is_none_or(|(key, value)| {
                    !key.trim().eq_ignore_ascii_case("q")
                        || value
                            .trim()
                            .parse::<f32>()
                            .is_ok_and(|q| q > 0.0 && q <= 1.0)
                })
            });
            Some((priority, acceptable))
        })
        .max()
        .is_some_and(|(_, acceptable)| acceptable)
}

impl RemoteMcpRuntime {
    pub(in crate::http) fn route_path(&self, path: &str) -> Option<&'static str> {
        Some(match path {
            path if path
                .strip_prefix("/.well-known/oauth-protected-resource")
                .and_then(|path| path.strip_prefix(&self.public_path))
                == Some("/mcp") =>
            {
                "/resource-metadata"
            }
            path if path.strip_prefix("/.well-known/oauth-authorization-server")
                == Some(&self.public_path) =>
            {
                "/server-metadata"
            }
            _ => match path.strip_prefix(&self.public_path).unwrap_or(path) {
                "/mcp" => "/mcp",
                "/.well-known/oauth-protected-resource"
                | "/.well-known/oauth-protected-resource/mcp" => "/resource-metadata",
                "/.well-known/oauth-authorization-server" => "/server-metadata",
                "/oauth/register" if self.config.allow_dcr => "/oauth/register",
                "/oauth/authorize" => "/oauth/authorize",
                "/oauth/token" => "/oauth/token",
                "/oauth/revoke" => "/oauth/revoke",
                _ => return None,
            },
        })
    }

    pub(in crate::http) fn route(
        &self,
        request: &mut dyn Request,
        app: &ArchiveApplication,
    ) -> Option<HttpResponse> {
        let (path, query) = split_request_url(request.url());
        let path = self.route_path(path)?;
        let mut origins = request
            .headers()
            .iter()
            .filter(|header| header.field.equiv("Origin"));
        let origin = origins.next().map(|header| header.value.as_str());
        let multiple_origins = origins.next().is_some();
        let origin_allowed = origin.is_none_or(|origin| {
            origin == self.origin
                || self
                    .config
                    .allowed_origins
                    .iter()
                    .any(|allowed| allowed == origin)
        });
        let top_level_authorize_nav =
            path == "/oauth/authorize" && request.method() == &Method::Get;
        if multiple_origins || (!origin_allowed && !top_level_authorize_nav) {
            log::warn!(
                "remote MCP rejected forbidden origin={origin:?} multiple={multiple_origins} method={} path={path}",
                request.method()
            );
            return Some(text_response(StatusCode(403), "forbidden origin"));
        }

        let origin = origin.filter(|_| origin_allowed).map(str::to_owned);
        let methods = match path {
            "/oauth/authorize" => "GET, POST, OPTIONS",
            "/resource-metadata" | "/server-metadata" => "GET, OPTIONS",
            _ => "POST, OPTIONS",
        };
        let preflight = request.method() == &Method::Options;
        let mut response = if request.body_length().is_some_and(|len| len > BODY_LIMIT) {
            empty(413)
        } else {
            let query = if path == "/oauth/authorize" && request.method() == &Method::Get {
                query.and_then(|query| parse_form(query.as_bytes()))
            } else {
                None
            };
            self.handle(request, app, path, methods, query)
        };
        set_header(&mut response, "Vary", "Origin");
        if let Some(origin) = origin.as_deref() {
            set_header(&mut response, "Access-Control-Allow-Origin", origin);
            set_header(
                &mut response,
                "Access-Control-Expose-Headers",
                "WWW-Authenticate, MCP-Protocol-Version",
            );
            if preflight {
                set_header(&mut response, "Access-Control-Allow-Methods", methods);
                set_header(
                    &mut response,
                    "Access-Control-Allow-Headers",
                    "Authorization, Content-Type, MCP-Protocol-Version",
                );
            }
        }
        if path.starts_with("/oauth/") {
            set_header(&mut response, "Cache-Control", "no-store");
            set_header(&mut response, "Pragma", "no-cache");
        }
        Some(response)
    }

    fn handle(
        &self,
        request: &mut dyn Request,
        app: &ArchiveApplication,
        path: &str,
        methods: &str,
        query: Option<Form>,
    ) -> HttpResponse {
        let Ok(body) = request.read_body(BODY_LIMIT + 1) else {
            return empty(400);
        };
        if body.len() > BODY_LIMIT {
            return empty(413);
        }
        if request.method() == &Method::Options {
            return empty(204).with_header(response_header("Allow", methods));
        }
        if request
            .headers()
            .iter()
            .filter(|header| header.field.equiv("Authorization"))
            .count()
            > 1
        {
            return if path == "/mcp" {
                self.challenge(401, Some("invalid_token"), None)
            } else {
                oauth_error(400, "invalid_request")
            };
        }
        match (request.method(), path) {
            (&Method::Post, "/mcp") => self.mcp(request, app, &body),
            (&Method::Get, "/resource-metadata") => {
                json_response(StatusCode(200), &self.resource_metadata())
            }
            (&Method::Get, "/server-metadata") => {
                json_response(StatusCode(200), &self.server_metadata())
            }
            (&Method::Get, "/oauth/authorize") => match query {
                Some(form) => self.authorize(form),
                None => oauth_error(400, "invalid_request"),
            },
            (&Method::Post, "/oauth/register") => {
                if !is_content_type(request, "application/json") {
                    return oauth_error(415, "invalid_request");
                }
                self.register(&body)
            }
            (&Method::Post, "/oauth/authorize" | "/oauth/token" | "/oauth/revoke") => {
                if !is_content_type(request, "application/x-www-form-urlencoded") {
                    log::warn!(
                        "remote MCP {path} rejected: unexpected Content-Type={:?}",
                        header(request, "Content-Type")
                    );
                    return oauth_error(415, "invalid_request");
                }
                let Some(form) = parse_form(&body) else {
                    log::warn!(
                        "remote MCP {path} rejected: parse_form failed (body_len={})",
                        body.len()
                    );
                    return oauth_error(400, "invalid_request");
                };
                match path {
                    "/oauth/authorize" => self.consent_post(request, form),
                    "/oauth/token" => self.token(request, form),
                    _ => self.revoke(request, form),
                }
            }
            _ => allow(methods),
        }
    }

    fn challenge(&self, status: u16, error: Option<&str>, scope: Option<&str>) -> HttpResponse {
        let mut value = format!("Bearer realm=\"open-archive\", resource_metadata=\"{}/.well-known/oauth-protected-resource\"", self.config.public_base_url);
        if let Some(error) = error {
            value.push_str(&format!(", error=\"{error}\""));
        }
        if let Some(scope) = scope {
            value.push_str(&format!(", scope=\"{scope}\""));
        }
        empty(status).with_header(response_header("WWW-Authenticate", &value))
    }

    fn mcp(&self, request: &dyn Request, app: &ArchiveApplication, body: &[u8]) -> HttpResponse {
        let Some(auth) = header(request, "Authorization") else {
            return self.challenge(401, None, None);
        };
        let claims = auth
            .split_once(' ')
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("Bearer"))
            .and_then(|(_, token)| self.verify(token));
        let Some(claims) = claims else {
            return self.challenge(401, Some("invalid_token"), None);
        };
        if !is_content_type(request, "application/json") {
            return empty(415);
        }
        if !accepts_json(request) {
            return empty(406);
        }
        if header(request, "MCP-Protocol-Version")
            .is_some_and(|version| !mcp::SUPPORTED_VERSIONS.contains(&version))
        {
            return empty(400);
        }
        let invalid = |code, message: &str| {
            json_response(
                StatusCode(400),
                &mcp::jsonrpc_error(Value::Null, code, message.to_owned()),
            )
        };
        let Ok(payload) = serde_json::from_slice::<Value>(body) else {
            return invalid(-32700, "Parse error");
        };
        let (id, method, params) = match mcp::http_request(payload) {
            Ok(Some(request)) => request,
            Ok(None) => return empty(202),
            Err(()) => return invalid(-32600, "Invalid Request"),
        };
        if method == "tools/call" {
            let required = mcp::tool_scope(params.as_ref());
            if !permits(&claims.scope, required) {
                return self.challenge(403, Some("insufficient_scope"), Some(required));
            }
        }
        let version = mcp::negotiate_version(params.as_ref());
        json_response(
            StatusCode(200),
            &mcp::dispatch(app, id, &method, params, version),
        )
    }
}
