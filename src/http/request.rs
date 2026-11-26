use std::io::{self, Read};

use tiny_http::{Header, Method};
use url::form_urlencoded;

use crate::app::review;

use super::error::HttpError;

pub(super) trait Request {
    fn method(&self) -> &Method;
    fn url(&self) -> &str;
    fn headers(&self) -> &[Header];
    fn body_length(&self) -> Option<usize>;
    fn read_body(&mut self, limit: usize) -> io::Result<Vec<u8>>;
}

impl Request for tiny_http::Request {
    fn method(&self) -> &Method {
        self.method()
    }
    fn url(&self) -> &str {
        self.url()
    }
    fn headers(&self) -> &[Header] {
        self.headers()
    }
    fn body_length(&self) -> Option<usize> {
        self.body_length()
    }
    fn read_body(&mut self, limit: usize) -> io::Result<Vec<u8>> {
        let mut body = Vec::new();
        self.as_reader().take(limit as u64).read_to_end(&mut body)?;
        Ok(body)
    }
}

pub(in crate::http) fn read_request_body(request: &mut dyn Request) -> Result<Vec<u8>, HttpError> {
    let bytes = request.read_body(usize::MAX).map_err(HttpError::ReadBody)?;

    if bytes.is_empty() {
        return Err(HttpError::EmptyBody);
    }

    Ok(bytes)
}

pub(in crate::http) fn read_json_body<T>(request: &mut dyn Request) -> Result<T, HttpError>
where
    T: serde::de::DeserializeOwned,
{
    let bytes = read_request_body(request)?;
    serde_json::from_slice(&bytes)
        .map_err(|err| HttpError::BadRequest(format!("invalid JSON body: {err}")))
}

pub(in crate::http) fn split_request_url(url: &str) -> (&str, Option<&str>) {
    match url.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (url, None),
    }
}

pub(in crate::http) fn parse_review_query_request(
    query: Option<&str>,
) -> Result<review::ReviewQueueRequest, HttpError> {
    let mut limit = 20_usize;
    let mut kinds = Vec::new();

    if let Some(query) = query {
        for (key, value) in form_urlencoded::parse(query.as_bytes()) {
            match key.as_ref() {
                "limit" => {
                    limit = value
                        .parse::<usize>()
                        .map_err(|_| HttpError::BadRequest(format!("invalid limit: {value}")))?;
                }
                "kind" => kinds.push(parse_review_kind(value.as_ref())?),
                "kinds" => {
                    for raw_kind in value
                        .split(',')
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                    {
                        kinds.push(parse_review_kind(raw_kind)?);
                    }
                }
                unknown => {
                    return Err(HttpError::BadRequest(format!(
                        "unknown review query parameter: {unknown}"
                    )));
                }
            }
        }
    }

    Ok(review::ReviewQueueRequest {
        filters: crate::storage::ReviewQueueFilters {
            kinds: if kinds.is_empty() { None } else { Some(kinds) },
        },
        limit,
    })
}

fn parse_review_kind(value: &str) -> Result<crate::storage::ReviewItemKind, HttpError> {
    crate::storage::ReviewItemKind::parse(value)
        .ok_or_else(|| HttpError::BadRequest(format!("invalid review kind: {value}")))
}
