mod protocol;
mod server;
mod tools;

#[cfg(test)]
mod tests;

pub use server::run_stdio_server;

#[cfg(test)]
use protocol::read_jsonrpc_message;
#[cfg(test)]
use tools::{call_tool, tool_success};

pub(crate) use protocol::{http_request, jsonrpc_error};
pub(crate) use server::{dispatch, negotiate_version, tool_scope, SUPPORTED_VERSIONS};
