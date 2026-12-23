// @generated from src/infra/protocol/kafka/frame.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl Frame {
    pub fn response_to_bytes(
        &self,
        api_key: crate::infra::protocol::kafka::ApiKey,
        version: i16,
    ) -> Vec<u8> {
        todo!()
    }
}

impl FrameHeader {
    pub fn correlation_id(&self) -> i32 {
        todo!()
    }
}

pub struct Frame {
    pub size: i32,
    pub header: FrameHeader,
    pub body: Body,
}

pub enum FrameHeader {
    Framerequestheader(FrameRequestHeader),
    Frameresponseheader(FrameResponseHeader),
}

pub struct FrameRequestHeader {
    pub api_key: crate::infra::protocol::kafka::ApiKey,
    pub api_version: i16,
    pub correlation_id: i32,
    pub client_id: Option<String>,
}

pub struct FrameResponseHeader {
    pub correlation_id: i32,
}

pub type Body = crate::infra::protocol::kafka::ApiVersionsRequest;

pub trait ApiKeyProvider {
    fn api_key(&mut self) -> crate::infra::protocol::kafka::ApiKey
    where
        Self: Sized;
}

pub fn frame_from_bytes(data: Vec<u8>) -> Result<Frame, String> {
    todo!()
}

pub fn parse_body(
    api_key: crate::infra::protocol::kafka::ApiKey,
    version: i16,
    data: Vec<u8>,
) -> Result<Body, String> {
    todo!()
}

pub fn frame_response(
    correlation_id: i32,
    api_key: crate::infra::protocol::kafka::ApiKey,
    version: i16,
    body: Body,
) -> Frame {
    todo!()
}

pub fn encode_body(body: Body, version: i16) -> Vec<u8> {
    todo!()
}
