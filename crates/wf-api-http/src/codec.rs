//! The wire forms of the HTTP API's values (ADR-038): standard base64,
//! JSON and `MessagePack`, each to and from the node's terms.

pub(crate) mod base64;
pub(crate) mod json;
pub(crate) mod marker;
pub(crate) mod msgpack;
