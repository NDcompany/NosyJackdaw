//! Model Context Protocol (MCP) JSON-RPC 2.0 server, tools, and transports.

pub mod tools;
pub mod transport;

use std::path::PathBuf;

use serde_json::{json, Map, Value};

const SUPPORTED_VERSIONS: &[&str] = &["2024-11-05", "2025-03-26", "2025-06-18"];
const DEFAULT_PROTOCOL_VERSION: &str = "2025-06-18";

/// Directories used by MCP tools to derive safe filesystem paths.
#[derive(Debug, Clone)]
pub struct McpContext {
    /// Directory containing job TOML files.
    pub jobs_dir: PathBuf,
    /// Directory containing queue state, requests, controls, and logs.
    pub state_dir: PathBuf,
    /// Base directory where job datasets and outputs are stored.
    pub data_dir: PathBuf,
    /// Directory containing job template TOML files.
    pub templates_dir: PathBuf,
    /// Directory containing report specification TOML files.
    pub reports_dir: PathBuf,
}

/// Handle one JSON-RPC 2.0 message, returning `None` for notifications.
pub fn handle_message(ctx: &McpContext, line: &str) -> Option<String> {
    let parsed: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(err) => {
            return Some(error_json(
                Value::Null,
                -32700,
                &format!("Parse error: {err}"),
            ));
        }
    };

    if parsed.is_array() {
        return Some(error_json(
            Value::Null,
            -32600,
            "Invalid Request: batch requests are not supported",
        ));
    }

    let Some(obj) = parsed.as_object() else {
        return Some(error_json(
            Value::Null,
            -32600,
            "Invalid Request: message must be a JSON object",
        ));
    };

    let has_id = obj.contains_key("id");
    let raw_id = obj.get("id").cloned();
    if let Some(ref id) = raw_id {
        if !matches!(id, Value::Null | Value::String(_) | Value::Number(_)) {
            return Some(error_json(
                Value::Null,
                -32600,
                "Invalid Request: id must be string, number, or null",
            ));
        }
    }

    let err_id = raw_id.clone().unwrap_or(Value::Null);
    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Some(error_json(
            err_id,
            -32600,
            "Invalid Request: jsonrpc must be \"2.0\"",
        ));
    }

    let Some(method) = obj.get("method").and_then(Value::as_str) else {
        return Some(error_json(
            err_id,
            -32600,
            "Invalid Request: missing method string",
        ));
    };

    // Notifications omit `id` and receive no JSON-RPC response.
    if !has_id {
        return None;
    }

    let req_id = raw_id.unwrap_or(Value::Null);
    let params = obj.get("params");

    match method {
        "initialize" => Some(handle_initialize(req_id, params)),
        "ping" => Some(handle_ping(req_id, params)),
        "tools/list" => Some(handle_tools_list(req_id, params)),
        "tools/call" => Some(handle_tools_call(ctx, req_id, params)),
        _ => Some(error_json(
            req_id,
            -32601,
            &format!("Method not found: {method}"),
        )),
    }
}

fn handle_initialize(id: Value, params: Option<&Value>) -> String {
    let client_version = match params {
        None | Some(Value::Null) => None,
        Some(Value::Object(map)) => match map.get("protocolVersion") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.as_str()),
            Some(_) => {
                return error_json(
                    id,
                    -32602,
                    "Invalid params: protocolVersion must be a string",
                );
            }
        },
        Some(_) => return error_json(id, -32602, "Invalid params: expected object"),
    };

    let negotiated = match client_version {
        Some(v) if SUPPORTED_VERSIONS.contains(&v) => v,
        _ => DEFAULT_PROTOCOL_VERSION,
    };

    result_json(
        id,
        json!({
            "protocolVersion": negotiated,
            "capabilities": {
                "tools": {}
            },
            "serverInfo": {
                "name": "nosyjackdaw",
                "version": env!("CARGO_PKG_VERSION")
            }
        }),
    )
}

fn handle_ping(id: Value, params: Option<&Value>) -> String {
    if let Some(p) = params {
        if !p.is_object() && !p.is_null() {
            return error_json(id, -32602, "Invalid params: expected object");
        }
    }
    result_json(id, json!({}))
}

fn handle_tools_list(id: Value, params: Option<&Value>) -> String {
    if let Some(p) = params {
        if !p.is_object() && !p.is_null() {
            return error_json(id, -32602, "Invalid params: expected object");
        }
    }
    result_json(
        id,
        json!({
            "tools": tools::tool_definitions()
        }),
    )
}

fn handle_tools_call(ctx: &McpContext, id: Value, params: Option<&Value>) -> String {
    let Some(params_obj) = params.and_then(Value::as_object) else {
        return error_json(id, -32602, "Invalid params: expected object");
    };

    let Some(name) = params_obj.get("name").and_then(Value::as_str) else {
        return error_json(id, -32602, "Invalid params: missing tool name");
    };

    let args = match params_obj.get("arguments") {
        None | Some(Value::Null) => Value::Object(Map::new()),
        Some(Value::Object(m)) => Value::Object(m.clone()),
        Some(_) => {
            return error_json(id, -32602, "Invalid params: arguments must be an object");
        }
    };

    match tools::call_tool(ctx, name, args) {
        None => error_json(
            id,
            -32602,
            &format!("Invalid params: unknown tool '{name}'"),
        ),
        Some(Ok(text)) => result_json(
            id,
            json!({
                "content": [{ "type": "text", "text": text }],
                "isError": false
            }),
        ),
        Some(Err(msg)) => result_json(
            id,
            json!({
                "content": [{ "type": "text", "text": msg }],
                "isError": true
            }),
        ),
    }
}

pub(crate) fn result_json(id: Value, result: Value) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result
    })
    .to_string()
}

pub(crate) fn error_json(id: Value, code: i64, message: &str) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message
        }
    })
    .to_string()
}
