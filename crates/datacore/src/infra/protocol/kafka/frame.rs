// Kafka request/response frame helpers.

impl Frame {
    pub fn response_to_bytes(
        &self,
        api_key: crate::infra::protocol::kafka::ApiKey,
        version: i16,
    ) -> Vec<u8> {
        let corr = self.header.correlation_id();
        let body = encode_body(self.body.clone(), version);
        let mut out =
            if crate::infra::protocol::kafka::request::is_flexible_version(api_key, version) {
                crate::infra::protocol::kafka::response::build_flexible_response(corr, body)
            } else {
                crate::infra::protocol::kafka::response::build_response(corr, body)
            };
        let _ = &mut out;
        out
    }
}

impl FrameHeader {
    pub fn correlation_id(&self) -> i32 {
        match self {
            FrameHeader::Framerequestheader(h) => h.correlation_id,
            FrameHeader::Frameresponseheader(h) => h.correlation_id,
        }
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
    fn api_key(&mut self) -> crate::infra::protocol::kafka::ApiKey;
}

pub fn frame_from_bytes(data: Vec<u8>) -> Result<Frame, String> {
    let size = data.len() as i32;
    let req = crate::infra::protocol::kafka::request::parse_request(data)?;
    let api_key = crate::infra::protocol::kafka::ApiKey::from_i16(req.header.api_key)?;
    let body = parse_body(api_key, req.header.api_version, req.body)?;
    Ok(Frame {
        size,
        header: FrameHeader::Framerequestheader(FrameRequestHeader {
            api_key,
            api_version: req.header.api_version,
            correlation_id: req.header.correlation_id,
            client_id: if req.header.client_id.is_empty() {
                None
            } else {
                Some(req.header.client_id)
            },
        }),
        body,
    })
}

pub fn parse_body(
    _api_key: crate::infra::protocol::kafka::ApiKey,
    version: i16,
    data: Vec<u8>,
) -> Result<Body, String> {
    let flexible = version >= 3;
    let reader = crate::infra::protocol::kafka::codec::new_reader(data);
    crate::infra::protocol::kafka::handler_api_versions::parse_api_versions_request(
        reader, version, flexible,
    )
}

pub fn frame_response(
    correlation_id: i32,
    api_key: crate::infra::protocol::kafka::ApiKey,
    version: i16,
    body: Body,
) -> Frame {
    let encoded = encode_body(body.clone(), version);
    let bytes = if crate::infra::protocol::kafka::request::is_flexible_version(api_key, version) {
        crate::infra::protocol::kafka::response::build_flexible_response(correlation_id, encoded)
    } else {
        crate::infra::protocol::kafka::response::build_response(correlation_id, encoded)
    };
    Frame {
        size: bytes.len() as i32,
        header: FrameHeader::Frameresponseheader(FrameResponseHeader { correlation_id }),
        body,
    }
}

pub fn encode_body(body: Body, version: i16) -> Vec<u8> {
    let mut w = crate::infra::protocol::kafka::codec::new_writer();
    if version >= 3 {
        w.write_compact_string(body.client_software_name);
        w.write_compact_string(body.client_software_version);
        w.write_tagged_fields();
    }
    w.bytes()
}
