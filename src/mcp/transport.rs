//! Stdio and HTTP transports for the NosyJackdaw MCP server.

use std::fmt;
use std::io::{self, BufRead, BufReader, Read, Write};

use tiny_http::{Header, Method, Request, Response, Server};

use super::{error_json, handle_message, McpContext};

/// Default bind address for the MCP HTTP server.
pub const DEFAULT_HTTP_ADDR: &str = "127.0.0.1:8787";

/// Maximum accepted JSON-RPC message or HTTP body size in bytes (1 MB).
pub const MAX_MESSAGE_BYTES: usize = 1024 * 1024;

/// Minimum required length in bytes for the MCP HTTP bearer token.
pub const MIN_TOKEN_BYTES: usize = 32;

/// Errors returned while starting or running an MCP transport.
#[derive(Debug)]
pub enum TransportError {
    /// Standard input/output failure.
    Io(io::Error),
    /// Invalid transport configuration (such as a short bearer token).
    InvalidConfig(String),
    /// HTTP listener error.
    Http(String),
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TransportError::Io(err) => write!(f, "io error: {err}"),
            TransportError::InvalidConfig(msg) => write!(f, "invalid configuration: {msg}"),
            TransportError::Http(msg) => write!(f, "http error: {msg}"),
        }
    }
}

impl std::error::Error for TransportError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            TransportError::Io(err) => Some(err),
            TransportError::InvalidConfig(_) | TransportError::Http(_) => None,
        }
    }
}

impl From<io::Error> for TransportError {
    fn from(err: io::Error) -> Self {
        TransportError::Io(err)
    }
}

/// Serve newline-delimited JSON-RPC messages over stdin and stdout until EOF.
pub fn serve_stdio(ctx: &McpContext) -> Result<(), TransportError> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let reader = BufReader::new(stdin.lock());
    let writer = stdout.lock();
    serve_stdio_io(ctx, reader, writer)
}

/// Serve newline-delimited JSON-RPC messages over the provided buffered reader and writer.
pub fn serve_stdio_io<R: BufRead, W: Write>(
    ctx: &McpContext,
    mut reader: R,
    mut writer: W,
) -> Result<(), TransportError> {
    let mut line_buf: Vec<u8> = Vec::new();
    let mut too_long = false;

    loop {
        let buf = reader.fill_buf()?;
        if buf.is_empty() {
            if too_long {
                write_oversized_error(&mut writer)?;
            } else if !line_buf.is_empty() {
                process_stdio_line(ctx, &line_buf, &mut writer)?;
            }
            break;
        }

        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            if too_long || line_buf.len() + pos > MAX_MESSAGE_BYTES {
                reader.consume(pos + 1);
                line_buf.clear();
                too_long = false;
                write_oversized_error(&mut writer)?;
                continue;
            }
            line_buf.extend_from_slice(&buf[..pos]);
            reader.consume(pos + 1);
            process_stdio_line(ctx, &line_buf, &mut writer)?;
            line_buf.clear();
        } else {
            let chunk_len = buf.len();
            if too_long || line_buf.len() + chunk_len > MAX_MESSAGE_BYTES {
                line_buf.clear();
                too_long = true;
            } else {
                line_buf.extend_from_slice(buf);
            }
            reader.consume(chunk_len);
        }
    }

    Ok(())
}

fn write_oversized_error<W: Write>(writer: &mut W) -> io::Result<()> {
    let err = error_json(
        serde_json::Value::Null,
        -32600,
        "Invalid Request: line exceeds 1 MB limit",
    );
    writeln!(writer, "{err}")?;
    writer.flush()
}

fn process_stdio_line<W: Write>(ctx: &McpContext, raw: &[u8], writer: &mut W) -> io::Result<()> {
    let stripped = raw.strip_suffix(b"\r").unwrap_or(raw);
    let text = match std::str::from_utf8(stripped) {
        Ok(s) => s,
        Err(err) => {
            let resp = error_json(
                serde_json::Value::Null,
                -32700,
                &format!("Parse error: invalid UTF-8: {err}"),
            );
            writeln!(writer, "{resp}")?;
            return writer.flush();
        }
    };

    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(());
    }

    if let Some(resp) = handle_message(ctx, trimmed) {
        writeln!(writer, "{resp}")?;
        writer.flush()?;
    }
    Ok(())
}

/// Bind an HTTP server after verifying token length and warning on non-loopback addresses.
pub fn bind_http(addr: &str, token: &str) -> Result<Server, TransportError> {
    validate_token(token)?;
    let server = Server::http(addr).map_err(|err| TransportError::Http(err.to_string()))?;
    if let Some(sock) = server.server_addr().to_ip() {
        if !sock.ip().is_loopback() {
            eprintln!("warning: MCP HTTP server bound to non-loopback address {sock}");
        }
    }
    Ok(server)
}

/// Serve MCP requests over a pre-bound `tiny_http::Server`.
pub fn serve_http_server(
    ctx: &McpContext,
    server: Server,
    token: &str,
) -> Result<(), TransportError> {
    validate_token(token)?;
    for request in server.incoming_requests() {
        handle_http_request(ctx, request, token);
    }
    Ok(())
}

/// Bind `addr` and serve MCP JSON-RPC requests over HTTP until shutdown.
pub fn serve_http(ctx: &McpContext, addr: &str, token: &str) -> Result<(), TransportError> {
    let server = bind_http(addr, token)?;
    serve_http_server(ctx, server, token)
}

fn validate_token(token: &str) -> Result<(), TransportError> {
    if token.len() < MIN_TOKEN_BYTES {
        return Err(TransportError::InvalidConfig(format!(
            "MCP bearer token must be at least {MIN_TOKEN_BYTES} characters"
        )));
    }
    Ok(())
}

fn handle_http_request(ctx: &McpContext, mut request: Request, token: &str) {
    for header in request.headers() {
        if header.field.equiv("Origin") && !is_allowed_origin(header.value.as_str()) {
            let _ =
                request.respond(Response::from_string("Forbidden origin\n").with_status_code(403));
            return;
        }
    }

    if request.url() != "/mcp" {
        let _ = request.respond(Response::from_string("Not found\n").with_status_code(404));
        return;
    }

    if *request.method() != Method::Post {
        let _ =
            request.respond(Response::from_string("Method not allowed\n").with_status_code(405));
        return;
    }

    let authorized = request
        .headers()
        .iter()
        .find(|h| h.field.equiv("Authorization"))
        .and_then(|h| h.value.as_str().strip_prefix("Bearer "))
        .is_some_and(|presented| constant_time_eq(presented.as_bytes(), token.as_bytes()));
    if !authorized {
        let _ = request.respond(Response::from_string("Unauthorized\n").with_status_code(401));
        return;
    }

    if request
        .body_length()
        .is_some_and(|len| len > MAX_MESSAGE_BYTES)
    {
        let _ = request.respond(Response::from_string("Payload too large\n").with_status_code(413));
        return;
    }

    let mut body = Vec::new();
    let limit = (MAX_MESSAGE_BYTES + 1) as u64;
    if let Err(err) = request.as_reader().take(limit).read_to_end(&mut body) {
        let _ = request
            .respond(Response::from_string(format!("Read error: {err}\n")).with_status_code(400));
        return;
    }
    if body.len() > MAX_MESSAGE_BYTES {
        let _ = request.respond(Response::from_string("Payload too large\n").with_status_code(413));
        return;
    }

    let body_text = match std::str::from_utf8(&body) {
        Ok(s) => s,
        Err(err) => {
            let resp = error_json(
                serde_json::Value::Null,
                -32700,
                &format!("Parse error: invalid UTF-8: {err}"),
            );
            respond_json(request, resp);
            return;
        }
    };

    match handle_message(ctx, body_text) {
        None => {
            let _ = request.respond(Response::empty(202));
        }
        Some(resp) => {
            respond_json(request, resp);
        }
    }
}

fn respond_json(request: Request, body: String) {
    let mut response = Response::from_string(body).with_status_code(200);
    if let Ok(header) = Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..]) {
        response = response.with_header(header);
    }
    let _ = request.respond(response);
}

/// Compare two byte slices in constant time with no early exit on byte mismatches.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn is_allowed_origin(origin: &str) -> bool {
    let trimmed = origin.trim();
    let after_scheme = if trimmed.len() >= 7 && trimmed[..7].eq_ignore_ascii_case("http://") {
        &trimmed[7..]
    } else if trimmed.len() >= 8 && trimmed[..8].eq_ignore_ascii_case("https://") {
        &trimmed[8..]
    } else {
        return false;
    };

    let authority = match after_scheme.find(['/', '?', '#']) {
        Some(idx) => &after_scheme[..idx],
        None => after_scheme,
    };
    if authority.is_empty() || authority.contains('@') {
        return false;
    }

    let host = if authority.starts_with('[') {
        let Some(end) = authority.find(']') else {
            return false;
        };
        let rest = &authority[end + 1..];
        if !rest.is_empty() {
            let Some(port) = rest.strip_prefix(':') else {
                return false;
            };
            if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
                return false;
            }
        }
        &authority[..=end]
    } else if let Some((h, port)) = authority.split_once(':') {
        if port.is_empty() || port.contains(':') || !port.bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
        h
    } else {
        authority
    };

    host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "[::1]"
}
