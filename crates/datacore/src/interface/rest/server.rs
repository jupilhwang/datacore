// @generated from src/interface/rest/server.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl RestServer {
    pub fn set_schema_api(&mut self, api: Box<crate::interface::rest::SchemaAPI>) {
        todo!()
    }
    pub fn set_iceberg_catalog_api(&mut self, api: Box<crate::interface::rest::IcebergCatalogAPI>) {
        todo!()
    }
    pub fn start(&mut self) -> Result<(), String> {
        todo!()
    }
    pub fn start_background(&mut self) {
        todo!()
    }
    pub fn stop(&mut self) {
        todo!()
    }
    pub fn handle_connection(&mut self, conn: std::net::TcpStream) {
        todo!()
    }
    pub fn route_request(
        &mut self,
        parsed: ParsedRequest,
        client_ip: String,
        conn: std::net::TcpStream,
    ) {
        todo!()
    }
    pub fn get_content_length(
        &self,
        headers: std::collections::HashMap<String, String>,
    ) -> Result<isize, String> {
        todo!()
    }
    pub fn send_json(&self, conn: std::net::TcpStream, status: isize, body: String) {
        todo!()
    }
    pub fn send_error(
        &self,
        conn: std::net::TcpStream,
        status: isize,
        error_code: isize,
        message: String,
    ) {
        todo!()
    }
}

pub const max_rest_body_size: i64 = 1048576;

pub trait SSEHandlerPort {
    fn handle_sse_request(
        &mut self,
        request: serde_json::Value,
        arg1: std::collections::HashMap<String, String>,
        arg2: bool,
    ) where
        Self: Sized;
    fn start_streaming(
        &mut self,
        conn_id: String,
        writer: crate::infra::protocol::http::SSEResponseWriter,
    ) where
        Self: Sized;
    fn get_stats(&mut self) -> crate::service::port::StreamingStats
    where
        Self: Sized;
    fn unregister_connection(&mut self, conn_id: String) -> Result<(), String>
    where
        Self: Sized;
}

pub trait WebSocketHandlerPort {
    fn handle_upgrade(
        &mut self,
        conn: std::net::TcpStream,
        headers: std::collections::HashMap<String, String>,
        client_ip: String,
    ) -> Result<String, String>
    where
        Self: Sized;
    fn start_connection(&mut self, conn_id: String, conn: std::net::TcpStream)
    where
        Self: Sized;
    fn get_stats(&mut self) -> crate::service::port::WebSocketServiceStats
    where
        Self: Sized;
}

pub struct RestServerConfig {
    pub host: String,
    pub port: isize,
    pub max_connections: isize,
    pub static_dir: String,
    pub sse_config: crate::domain::SSEConfig,
    pub ws_config: crate::domain::WebSocketConfig,
}

pub struct RestServer {
    pub config: RestServerConfig,
    pub storage: Box<dyn crate::service::port::StoragePort>,
    pub sse_handler: Box<dyn SSEHandlerPort>,
    pub ws_handler: Box<dyn WebSocketHandlerPort>,
    pub schema_api: Box<crate::interface::rest::SchemaAPI>,
    pub iceberg_catalog_api: Box<crate::interface::rest::IcebergCatalogAPI>,
    pub start_time: i64,
    pub running: bool,
    pub ready: bool,
}

pub struct ParsedRequest {
    pub method: String,
    pub path: String,
    pub query: std::collections::HashMap<String, String>,
    pub headers: std::collections::HashMap<String, String>,
    pub body: String,
}

pub struct RestErrorResponse {
    pub error_code: isize,
    pub message: String,
}

pub fn new_rest_server(
    config: RestServerConfig,
    storage: Box<dyn crate::service::port::StoragePort>,
    sse_handler: Box<dyn SSEHandlerPort>,
    ws_handler: Box<dyn WebSocketHandlerPort>,
) -> Box<RestServer> {
    todo!()
}

pub fn default_rest_config() -> RestServerConfig {
    todo!()
}

pub fn parse_query_string(query: String) -> std::collections::HashMap<String, String> {
    todo!()
}
