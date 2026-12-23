// Kafka response header framing.

pub fn build_response(correlation_id: i32, body: Vec<u8>) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + body.len());
    out.extend_from_slice(&correlation_id.to_be_bytes());
    out.extend_from_slice(&body);
    out
}

pub fn build_flexible_response(correlation_id: i32, body: Vec<u8>) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.extend_from_slice(&correlation_id.to_be_bytes());
    out.push(0); // empty tagged fields
    out.extend_from_slice(&body);
    out
}
