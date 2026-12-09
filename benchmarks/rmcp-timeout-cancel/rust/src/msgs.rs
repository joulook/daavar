//! The message vocabulary: one `tools/call` of an MCP client with a request timeout. Every tag, field
//! name and field order is a join key.

/// Everything the client sends to the server.
#[derive(Clone, PartialEq, Debug)]
pub enum ToServer {
    /// Request `tools/call`.
    CallTool { id: i64 },
    /// Notification `notifications/cancelled` for request `request_id`.
    Cancelled { request_id: i64 },
    /// The client closes the connection (not a JSON-RPC message).
    CloseStdin,
}

/// Everything the server sends to the client.
#[derive(Clone, PartialEq, Debug)]
pub enum ToClient {
    /// Success response for request `id`.
    Result { id: i64 },
    /// JSON-RPC error response for request `id` (codes merged).
    Error { id: i64 },
    /// End of the server's output (EOF). Last. Not a protocol message.
    Close,
}
