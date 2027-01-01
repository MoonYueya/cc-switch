//! Codex `namespace` tool flattening for native Responses upstreams.
//!
//! Codex 0.142+ declares its plugin/MCP tools with a private Responses
//! extension shape — `{"type":"namespace","name":"mcp__x__","tools":[…]}` plus
//! `tool_search` — that the OpenAI ChatGPT backend understands but strict
//! third-party gateways (e.g. xAI's `api.x.ai/v1/responses`) reject with
//! `422 unknown variant "namespace"`. cc-switch's Chat/Anthropic transforms
//! already unwrap these, but the *native* Responses passthrough sends them
//! verbatim.
//!
//! This module implements the request-side flatten + response-side restore for
//! that native path, mirroring the proven design of sub2api
//! (`pkg/apicompat/responses_namespace.go`):
//!
//! - **Request**: lift every `namespace` child into a top-level `function` tool
//!   whose name is the deterministic flat name `<namespace>__<child>` (with the
//!   same sha256 truncation used by the Chat path, so both layers agree), then
//!   rewrite namespace-qualified `function_call` items in the replayed `input`
//!   history to the flat name and drop a `namespace`-typed `tool_choice`.
//! - **Response**: restore the flat `function_call` names back to
//!   `{name, namespace}` so the Codex client can match the call against its own
//!   namespaced tool registry (streaming and non-streaming).
//!
//! Flatten and restore both derive their name map from the *same* request tools
//! via [`flatten_namespace_tool_name`], so the forwarder (flatten) and the
//! response handler (restore) stay consistent without threading state between
//! them.

use std::collections::HashMap;

use serde_json::{json, Value};

use super::transform_codex_chat::flatten_namespace_tool_name;
use crate::proxy::error::ProxyError;

/// Reverse map entry: a flattened tool name resolves back to its original
/// namespace and bare child name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NamespacedName {
    pub namespace: String,
    pub name: String,
}

// Logical expanded identity bytes, not wire bytes. Charge even duplicate children
// before formatting/hashing, and allow for a flat key and per-entry bookkeeping.
pub(super) const NAMESPACE_BUDGET: usize = 4 * 1024 * 1024;

pub(super) fn charge_namespace(
    remaining: &mut usize,
    namespace_len: usize,
    name_len: usize,
) -> Result<(), ProxyError> {
    *remaining = namespace_len
        .checked_add(name_len)
        // A single flat key may recur many times in a response.
        .filter(|&len| len <= 4096)
        .and_then(|len| len.checked_add(128))
        .and_then(|cost| remaining.checked_sub(cost))
        .ok_or_else(|| ProxyError::TransformError("namespace expansion limit exceeded".into()))?;
    Ok(())
}

// Routing can change during forwarding. Retain only grouped names, not schemas,
// and defer hashing and the reverse index until we know the winning route.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct NamespaceDeclarations(Vec<(String, Vec<String>)>);

impl NamespaceDeclarations {
    pub(crate) fn capture(body: &Value) -> Result<Self, ProxyError> {
        Self::with_budget(body, NAMESPACE_BUDGET)
    }

    fn with_budget(body: &Value, mut remaining: usize) -> Result<Self, ProxyError> {
        let mut groups = Vec::new();
        for tool in body.get("tools").and_then(Value::as_array).into_iter().flatten() {
            if tool.get("type").and_then(Value::as_str) != Some("namespace") {
                continue;
            }
            let Some(namespace) = tool_name(tool) else {
                continue;
            };
            let mut names = Vec::new();
            for child in namespace_children(tool) {
                if let Some(name) = function_name(child) {
                    charge_namespace(&mut remaining, namespace.len(), name.len())?;
                    names.push(name.to_owned());
                }
            }
            if !names.is_empty() {
                groups.push((namespace.to_owned(), names));
            }
        }
        Ok(Self(groups))
    }

    pub(crate) fn into_restore_map(self) -> Result<HashMap<String, NamespacedName>, ProxyError> {
        let mut owners: HashMap<String, NamespacedName> = HashMap::new();
        for (namespace, names) in self.0 {
            for name in names {
                let flat = flatten_namespace_tool_name(&namespace, &name);
                if let Some(prev) = owners.get(&flat) {
                    if prev.namespace != namespace || prev.name != name {
                        return Err(ProxyError::TransformError(format!(
                            "namespace tools both flatten to {flat:?}; rename one of them"
                        )));
                    }
                } else {
                    owners.insert(flat, NamespacedName { namespace: namespace.clone(), name });
                }
            }
        }
        Ok(owners)
    }
}

fn tool_name(tool: &Value) -> Option<&str> {
    tool.get("name")?.as_str().map(str::trim).filter(|s| !s.is_empty())
}

fn function_name(child: &Value) -> Option<&str> {
    if child.get("type").and_then(Value::as_str) == Some("function") {
        tool_name(child)
    } else {
        None
    }
}

/// Flatten Codex `namespace` tool declarations in a native Responses request
/// body into top-level `function` tools, rewrite namespace-qualified calls in
/// the `input` history, and neutralize a `namespace` `tool_choice`.
///
/// Returns `Ok(true)` when the body was rewritten. Returns a `TransformError`
/// when two distinct namespace children (or a child and a top-level tool)
/// collapse to the same flat name — the upstream could not disambiguate them,
/// so failing loudly beats silently dropping a tool (matches sub2api).
pub(crate) fn flatten_request_namespaces(body: &mut Value) -> Result<bool, ProxyError> {
    flatten_with_budget(body, NAMESPACE_BUDGET)
}

fn flatten_with_budget(body: &mut Value, budget: usize) -> Result<bool, ProxyError> {
    let Some(tools) = body.get("tools").and_then(Value::as_array) else {
        return Ok(false);
    };
    if !tools
        .iter()
        .any(|tool| tool.get("type").and_then(Value::as_str) == Some("namespace"))
    {
        return Ok(false);
    }

    // Validate all names before touching the body, including on retries.
    let owners = NamespaceDeclarations::with_budget(body, budget)?.into_restore_map()?;
    for tool in tools {
        if matches!(tool.get("type").and_then(Value::as_str), Some("function" | "custom")) {
            if let Some(flat) = tool_name(tool).filter(|name| owners.contains_key(*name)) {
                return Err(ProxyError::TransformError(format!(
                    "namespace tool collides with a top-level tool {flat:?}; rename one of them"
                )));
            }
        }
    }

    // Reuse the validated key for every replay, without concatenating or
    // hashing a potentially long namespace again for each function call.
    let flat_names: FlatNames<'_> = owners
        .iter()
        .map(|(flat, entry)| ((entry.namespace.as_str(), entry.name.as_str()), flat.as_str()))
        .collect();
    let Value::Array(tools) = body["tools"].take() else {
        unreachable!("checked tools array above")
    };
    let mut flattened: Vec<Value> = Vec::with_capacity(tools.len());
    let mut seen_flat = std::collections::HashSet::new();
    for tool in tools {
        if tool.get("type").and_then(Value::as_str) != Some("namespace") {
            flattened.push(tool);
            continue;
        }
        let Some(namespace) = tool_name(&tool) else {
            continue;
        };
        for child in namespace_children(&tool) {
            let Some(name) = function_name(child) else {
                continue;
            };
            let flat = flat_names[&(namespace, name)];
            if !seen_flat.insert(flat.to_owned()) {
                continue;
            }
            let mut lifted = child.clone();
            if let Some(obj) = lifted.as_object_mut() {
                obj.insert("name".to_string(), json!(flat));
            }
            flattened.push(lifted);
        }
    }
    body["tools"] = Value::Array(flattened);

    // Rewrite namespace-qualified function_call items in the replayed history.
    if let Some(input) = body.get_mut("input") {
        rewrite_namespace_qualified_calls(input, &flat_names);
    }

    // A namespace-typed tool_choice cannot survive flattening: degrade to auto.
    if let Some(choice) = body.get_mut("tool_choice") {
        if choice.get("type").and_then(Value::as_str) == Some("namespace") {
            *choice = json!("auto");
        } else {
            rewrite_namespace_qualified_call(choice, &flat_names);
        }
    }

    Ok(true)
}

/// Restore flattened `function_call` names in a full (non-streaming) Responses
/// payload back to their `{name, namespace}` identity. Returns whether anything
/// changed.
pub(crate) fn restore_response_namespaces(
    value: &mut Value,
    map: &HashMap<String, NamespacedName>,
) -> bool {
    if map.is_empty() {
        return false;
    }
    restore_value(value, map)
}

/// Restore a single parsed SSE event (e.g. `response.output_item.added` /
/// `.done` carrying a `function_call`). Returns whether anything changed.
pub(crate) fn restore_sse_event_namespaces(
    event: &mut Value,
    map: &HashMap<String, NamespacedName>,
) -> bool {
    if map.is_empty() {
        return false;
    }
    restore_value(event, map)
}

fn namespace_children(tool: &Value) -> &[Value] {
    tool.get("tools")
        .or_else(|| tool.get("children"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
}

type FlatNames<'a> = HashMap<(&'a str, &'a str), &'a str>;

fn rewrite_namespace_qualified_calls(value: &mut Value, owners: &FlatNames<'_>) {
    match value {
        Value::Array(items) => {
            for item in items {
                rewrite_namespace_qualified_calls(item, owners);
            }
        }
        Value::Object(obj) => {
            if obj.get("type").and_then(Value::as_str) == Some("function_call") {
                rewrite_namespace_qualified_call(value, owners);
                return;
            }
            for child in obj.values_mut() {
                rewrite_namespace_qualified_calls(child, owners);
            }
        }
        _ => {}
    }
}

fn rewrite_namespace_qualified_call(item: &mut Value, owners: &FlatNames<'_>) -> bool {
    let Some(namespace) = item.get("namespace").and_then(Value::as_str).map(str::trim) else {
        return false;
    };
    let Some(name) = tool_name(item) else {
        return false;
    };
    let Some(flat) = owners.get(&(namespace, name)) else {
        return false;
    };
    let replacement = Value::String((*flat).to_owned());
    if let Some(obj) = item.as_object_mut() {
        obj.insert("name".to_string(), replacement);
        obj.remove("namespace");
    }
    true
}

fn restore_value(value: &mut Value, map: &HashMap<String, NamespacedName>) -> bool {
    let mut changed = false;
    match value {
        Value::Array(items) => {
            for item in items {
                changed |= restore_value(item, map);
            }
        }
        Value::Object(obj) => {
            if obj.get("type").and_then(Value::as_str) == Some("function_call") {
                if let Some(flat) = obj.get("name").and_then(Value::as_str) {
                    if let Some(entry) = map.get(flat) {
                        obj.insert("name".to_string(), json!(entry.name));
                        obj.insert("namespace".to_string(), json!(entry.namespace));
                        changed = true;
                    }
                }
            }
            for child in obj.values_mut() {
                changed |= restore_value(child, map);
            }
        }
        _ => {}
    }
    changed
}

#[cfg(test)]
pub(crate) fn namespace_restore_map(body: &Value) -> HashMap<String, NamespacedName> {
    NamespaceDeclarations::capture(body).unwrap().into_restore_map().unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn checked_budget_precedes_flatten_and_restore_even_for_duplicates() {
        let mut remaining = usize::MAX;
        assert!(charge_namespace(&mut remaining, usize::MAX, 1).is_err());
        let mut body = json!({"tools":[{"type":"namespace","name":"fs","children":[
            {"type":"function","name":"read"}, {"type":"function","name":"read"}
        ]}]});
        let before = body.clone();
        assert!(NamespaceDeclarations::with_budget(&body, 267).is_err());
        assert!(flatten_with_budget(&mut body, 267).is_err());
        assert_eq!(body, before);
        let map = NamespaceDeclarations::with_budget(&body, 268).unwrap().into_restore_map().unwrap();
        assert!(flatten_with_budget(&mut body, 268).unwrap());
        assert_eq!(body["tools"].as_array().unwrap().len(), 1);
        assert_eq!(body["tools"][0]["name"], "fs__read");
        assert_eq!(map["fs__read"].namespace, "fs");
    }

    #[test]
    fn repeated_history_references_preserve_identity() {
        let mut body = namespace_request();
        let call = body["input"][0].clone();
        body["input"] = json!([call, {"nested":[call]}]);
        flatten_request_namespaces(&mut body).unwrap();
        assert_eq!(body["input"][0]["name"], "mcp__files____read");
        assert_eq!(body["input"][1]["nested"][0]["name"], "mcp__files____read");
    }

    fn namespace_request() -> Value {
        json!({
            "model": "grok-4.5",
            "tools": [
                { "type": "function", "name": "plain_tool", "parameters": {} },
                {
                    "type": "namespace",
                    "name": "mcp__files__",
                    "tools": [
                        { "type": "function", "name": "read", "description": "read a file", "parameters": {} },
                        { "type": "function", "name": "write", "parameters": {} }
                    ]
                }
            ],
            "input": [
                {
                    "type": "function_call",
                    "name": "read",
                    "namespace": "mcp__files__",
                    "call_id": "c1",
                    "arguments": "{}"
                }
            ],
            "tool_choice": { "type": "namespace", "name": "mcp__files__" }
        })
    }

    #[test]
    fn flatten_lifts_namespace_children_to_top_level_functions() {
        let mut body = namespace_request();
        assert!(flatten_request_namespaces(&mut body).unwrap());

        let tools = body["tools"].as_array().unwrap();
        // plain + read + write, all top-level function tools; no namespace left.
        assert_eq!(tools.len(), 3);
        assert!(tools.iter().all(|t| t["type"] == "function"));
        let names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
        assert!(names.contains(&"plain_tool"));
        assert!(names.contains(&"mcp__files____read"));
        assert!(names.contains(&"mcp__files____write"));
        // Child metadata is preserved on the lifted tool.
        let read = tools
            .iter()
            .find(|t| t["name"] == "mcp__files____read")
            .unwrap();
        assert_eq!(read["description"], "read a file");
    }

    #[test]
    fn flatten_rewrites_input_history_calls_and_tool_choice() {
        let mut body = namespace_request();
        flatten_request_namespaces(&mut body).unwrap();

        let call = &body["input"][0];
        assert_eq!(call["name"], "mcp__files____read");
        assert!(call.get("namespace").is_none());
        assert_eq!(call["call_id"], "c1");
        // A namespace-typed tool_choice degrades to "auto".
        assert_eq!(body["tool_choice"], json!("auto"));
    }

    #[test]
    fn flatten_is_noop_without_namespace_tools() {
        let mut body = json!({
            "tools": [ { "type": "function", "name": "plain", "parameters": {} } ]
        });
        assert!(!flatten_request_namespaces(&mut body).unwrap());
    }

    #[test]
    fn flatten_errors_on_flat_name_collision_with_top_level() {
        let mut body = json!({
            "tools": [
                { "type": "function", "name": "mcp__files____read", "parameters": {} },
                {
                    "type": "namespace",
                    "name": "mcp__files__",
                    "tools": [ { "type": "function", "name": "read", "parameters": {} } ]
                }
            ]
        });
        assert!(flatten_request_namespaces(&mut body).is_err());
    }

    #[test]
    fn restore_map_inverts_flatten_naming() {
        let body = namespace_request();
        let map = namespace_restore_map(&body);
        let entry = map.get("mcp__files____read").unwrap();
        assert_eq!(entry.namespace, "mcp__files__");
        assert_eq!(entry.name, "read");
        // Plain top-level tools are not in the restore map.
        assert!(!map.contains_key("plain_tool"));
    }

    #[test]
    fn round_trip_flatten_then_restore_recovers_namespace() {
        let request = namespace_request();
        let map = namespace_restore_map(&request);

        // Upstream returns a function_call using the flattened name.
        let mut response = json!({
            "type": "response",
            "output": [
                {
                    "type": "function_call",
                    "name": "mcp__files____read",
                    "call_id": "c1",
                    "arguments": "{}"
                }
            ]
        });
        assert!(restore_response_namespaces(&mut response, &map));
        let call = &response["output"][0];
        assert_eq!(call["name"], "read");
        assert_eq!(call["namespace"], "mcp__files__");
    }

    #[test]
    fn restore_leaves_unmapped_calls_untouched() {
        let map = namespace_restore_map(&namespace_request());
        let mut response = json!({
            "output": [
                { "type": "function_call", "name": "plain_tool", "call_id": "x" }
            ]
        });
        assert!(!restore_response_namespaces(&mut response, &map));
        assert_eq!(response["output"][0]["name"], "plain_tool");
        assert!(response["output"][0].get("namespace").is_none());
    }

    #[test]
    fn long_flat_names_stay_consistent_between_flatten_and_restore() {
        let long_child = "a".repeat(80);
        let body = json!({
            "tools": [{
                "type": "namespace",
                "name": "mcp__srv__",
                "tools": [ { "type": "function", "name": long_child, "parameters": {} } ]
            }]
        });
        let mut flattened = body.clone();
        flatten_request_namespaces(&mut flattened).unwrap();
        let flat_name = flattened["tools"][0]["name"].as_str().unwrap().to_string();
        // Truncation kicks in past the 64-char chat tool-name limit.
        assert!(flat_name.len() <= 64);

        let map = namespace_restore_map(&body);
        // The truncated name from flatten must be a restore-map key.
        let entry = map.get(&flat_name).unwrap();
        assert_eq!(entry.namespace, "mcp__srv__");
        assert_eq!(entry.name, long_child);
    }
}
