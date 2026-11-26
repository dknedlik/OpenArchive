//! Bounded HTTP ingress for the synchronous workers. Socket requests never enter
//! tiny_http's fixed-length reader, whose destructor drains the unread body.
use std::{
    io::{self, BufRead, BufReader, Read, Write},
    net::TcpStream,
    time::{Duration, Instant, SystemTime},
};

use tiny_http::{Header, Method, StatusCode};

use crate::app::ArchiveApplication;

use super::{
    remote::BODY_LIMIT,
    request::{split_request_url, Request},
    response::{text_response, HttpResponse},
    router, RemoteMcpRuntime,
};

const HEAD_LIMIT: usize = 32 * 1024;
const READ_TIMEOUT: Duration = Duration::from_secs(10);

struct DeadlineReader<'a> {
    socket: &'a TcpStream,
    deadline: Instant,
}

impl Read for DeadlineReader<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        self.socket.set_read_timeout(Some(remaining))?;
        self.socket.read(bytes)
    }
}

struct Incoming {
    method: Method,
    url: String,
    headers: Vec<Header>,
    body: Vec<u8>,
}

impl Request for Incoming {
    fn method(&self) -> &Method {
        &self.method
    }
    fn url(&self) -> &str {
        &self.url
    }
    fn headers(&self) -> &[Header] {
        &self.headers
    }
    fn body_length(&self) -> Option<usize> {
        Some(self.body.len())
    }
    fn read_body(&mut self, limit: usize) -> io::Result<Vec<u8>> {
        let mut body = std::mem::take(&mut self.body);
        body.truncate(limit);
        Ok(body)
    }
}

/// Processes one HTTP request and closes the connection on return.
pub fn serve_connection(
    mut socket: TcpStream,
    app: &ArchiveApplication,
    remote: Option<&RemoteMcpRuntime>,
) -> io::Result<()> {
    socket.set_nonblocking(false)?;
    socket.set_write_timeout(Some(READ_TIMEOUT))?;
    let mut input = BufReader::new(DeadlineReader {
        socket: &socket,
        deadline: Instant::now() + READ_TIMEOUT,
    });
    let response = receive(
        &mut input,
        |url| {
            remote
                .and_then(|runtime| runtime.route_path(split_request_url(url).0))
                .map_or(usize::MAX, |_| BODY_LIMIT)
        },
        || (&socket).write_all(b"HTTP/1.1 100 Continue\r\n\r\n"),
    );
    let (response, head) = match response {
        Ok(mut request) => {
            let head = request.method == Method::Head;
            (router::route(&mut request, app, remote), head)
        }
        Err(status) => (text_response(StatusCode(status), ""), false),
    };
    write_response(&mut socket, response, head)
}

fn write_response(mut out: impl Write, response: HttpResponse, head: bool) -> io::Result<()> {
    let status = response.status_code();
    write!(
        out,
        "HTTP/1.1 {} {}\r\nConnection: close\r\n",
        status.0,
        status.default_reason_phrase()
    )?;
    writeln!(
        out,
        "Date: {}\r",
        httpdate::fmt_http_date(SystemTime::now())
    )?;
    for header in response.headers() {
        write!(out, "{}: {}\r\n", header.field, header.value)?;
    }
    if !matches!(status.0, 100..=199 | 204 | 304) {
        write!(
            out,
            "Content-Length: {}\r\n\r\n",
            response.data_length().unwrap_or(0)
        )?;
        if !head {
            io::copy(&mut response.into_reader(), &mut out)?;
        }
    } else {
        out.write_all(b"\r\n")?;
    }
    out.flush()
}

fn read_status(error: io::Error) -> u16 {
    match error.kind() {
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => 408,
        _ => 400,
    }
}

fn line(input: &mut impl BufRead, budget: &mut usize) -> Result<String, u16> {
    let mut bytes = Vec::new();
    let count = input
        .take(*budget as u64)
        .read_until(b'\n', &mut bytes)
        .map_err(read_status)?;
    *budget -= count;
    let line = bytes.strip_suffix(b"\r\n").ok_or(400_u16)?;
    if !line.is_ascii()
        || line
            .iter()
            .any(|byte| *byte < b' ' && *byte != b'\t' || *byte == 127)
    {
        return Err(400);
    }
    Ok(String::from_utf8_lossy(line).into_owned())
}

fn token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^`_|~".contains(&byte)
}

fn receive(
    input: &mut impl BufRead,
    limit: impl FnOnce(&str) -> usize,
    send_continue: impl FnOnce() -> io::Result<()>,
) -> Result<Incoming, u16> {
    let mut budget = HEAD_LIMIT;
    let start = line(input, &mut budget)?;
    let mut parts = start.split(' ');
    let (Some(method), Some(url), Some("HTTP/1.0" | "HTTP/1.1"), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(400);
    };
    if method.is_empty()
        || !method.bytes().all(token_byte)
        || !url.starts_with('/')
        || url.contains('\t')
    {
        return Err(400);
    }
    let method = method.parse().map_err(|_| 400_u16)?;
    let mut headers = Vec::new();
    let mut length = None;
    let mut chunked = false;
    let mut expect = false;
    loop {
        let raw = line(input, &mut budget)?;
        if raw.is_empty() {
            break;
        }
        let (name, value) = raw.split_once(':').ok_or(400_u16)?;
        if name.is_empty() || !name.bytes().all(token_byte) {
            return Err(400);
        }
        let value = value.trim();
        match name.to_ascii_lowercase().as_str() {
            "content-length" => {
                if length.is_some()
                    || value.is_empty()
                    || !value.bytes().all(|byte| byte.is_ascii_digit())
                {
                    return Err(400);
                }
                // A decimal value beyond usize is larger than any supported body.
                length = Some(value.parse::<usize>().map_err(|_| 413_u16)?);
            }
            "transfer-encoding" => {
                if chunked || !value.eq_ignore_ascii_case("chunked") {
                    return Err(400);
                }
                chunked = true;
            }
            "expect" => {
                if expect || !value.eq_ignore_ascii_case("100-continue") {
                    return Err(417);
                }
                expect = true;
            }
            _ => {}
        }
        headers.push(Header::from_bytes(name, value).map_err(|_| 400_u16)?);
    }
    if chunked && length.is_some() {
        return Err(400);
    }
    let limit = limit(url);
    if length.is_some_and(|length| length > limit) {
        return Err(413);
    }
    if expect {
        send_continue().map_err(read_status)?;
    }
    let mut body = Vec::new();
    if chunked {
        loop {
            // Bound each framing line independently of the payload size.
            let size = line(input, &mut 1024)?;
            let size = size.split(';').next().unwrap_or_default();
            if size.is_empty() || !size.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err(400);
            }
            let size = usize::from_str_radix(size, 16).map_err(|_| 413_u16)?;
            if size == 0 {
                let mut budget = HEAD_LIMIT;
                while !line(input, &mut budget)?.is_empty() {}
                break;
            }
            if size > limit - body.len() {
                return Err(413);
            }
            read_body(input, &mut body, size)?;
            if !line(input, &mut 2)?.is_empty() {
                return Err(400);
            }
        }
    } else {
        read_body(input, &mut body, length.unwrap_or_default())?;
    }
    Ok(Incoming {
        method,
        url: url.to_owned(),
        headers,
        body,
    })
}

fn read_body(input: &mut impl Read, body: &mut Vec<u8>, length: usize) -> Result<(), u16> {
    let start = body.len();
    input
        .take(length as u64)
        .read_to_end(body)
        .map_err(read_status)?;
    if body.len() - start != length {
        return Err(400);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn oversized_declared_body_is_rejected_before_read_or_continue() {
        struct HeadersOnly(Cursor<&'static [u8]>);

        impl Read for HeadersOnly {
            fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
                assert!(!self.fill_buf()?.is_empty(), "attempted to read the body");
                self.0.read(bytes)
            }
        }

        impl BufRead for HeadersOnly {
            fn fill_buf(&mut self) -> io::Result<&[u8]> {
                let bytes = self.0.fill_buf()?;
                assert!(!bytes.is_empty(), "attempted to read the body");
                Ok(bytes)
            }

            fn consume(&mut self, count: usize) {
                self.0.consume(count);
            }
        }

        let mut input = HeadersOnly(Cursor::new(
            b"POST /mcp HTTP/1.1\r\nContent-Length: 9223372036854775807\r\nExpect: 100-continue\r\n\r\n",
        ));
        let result = receive(&mut input, |_| BODY_LIMIT, || panic!("sent 100 Continue"));
        assert_eq!(result.err(), Some(413));
        let mut out = Vec::new();
        write_response(&mut out, text_response(StatusCode(413), ""), false).unwrap();
        let wire = String::from_utf8(out).unwrap();
        assert!(wire.starts_with("HTTP/1.1 413 "));
        assert!(wire.contains("\r\nConnection: close\r\n"));
    }

    #[test]
    fn chunked_limit_and_partial_bodies_are_checked_at_ingress() {
        for (request, status) in [
            (
                &b"POST /mcp HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n100001\r\n"[..],
                413,
            ),
            (
                &b"POST /mcp HTTP/1.1\r\nContent-Length: 2\r\n\r\nx"[..],
                400,
            ),
            (
                &b"POST /mcp HTTP/1.1\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n"[..],
                400,
            ),
        ] {
            assert_eq!(
                receive(&mut Cursor::new(request), |_| BODY_LIMIT, || Ok(())).err(),
                Some(status)
            );
        }
        let mut request = Cursor::new(
            b"POST /mcp HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n\r\n",
        );
        assert_eq!(
            receive(&mut request, |_| BODY_LIMIT, || Ok(()))
                .ok()
                .unwrap()
                .body,
            b"{}"
        );
        assert_eq!(read_status(io::ErrorKind::TimedOut.into()), 408);
    }
}
