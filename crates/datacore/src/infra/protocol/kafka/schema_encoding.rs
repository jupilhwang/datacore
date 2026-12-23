// Confluent wire format and schema encode/decode helpers.

pub const confluent_wire_magic: i64 = 0;
pub const confluent_wire_header_size: i64 = 5;

pub fn wrap_confluent_wire_format(payload: Vec<u8>, schema_id: isize) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(0u8);
    out.extend_from_slice(&(schema_id as i32).to_be_bytes());
    out.extend_from_slice(&payload);
    out
}

pub fn unwrap_confluent_wire_format(data: Vec<u8>) -> Result<(isize, Vec<u8>), String> {
    if data.len() < 5 {
        return Err("data too short for confluent wire format".to_string());
    }
    if data[0] != 0 {
        return Err(format!("invalid confluent wire magic byte: {}", data[0]));
    }
    let schema_id = i32::from_be_bytes([data[1], data[2], data[3], data[4]]) as isize;
    Ok((schema_id, data[5..].to_vec()))
}

pub struct EncoderCacheHolder {
    pub mu: std::sync::Mutex<()>,
    pub avro_encoder: Option<Box<dyn crate::service::port::SchemaEncoderPort>>,
    pub json_encoder: Option<Box<dyn crate::service::port::SchemaEncoderPort>>,
    pub protobuf_encoder: Option<Box<dyn crate::service::port::SchemaEncoderPort>>,
    pub cached: bool,
}

pub const g_encoder_cache_holder: &'static str = "";

pub fn ensure_encoders_cached() -> Result<(), String> {
    Ok(())
}

pub fn get_or_create_avro_encoder(
) -> Result<Box<dyn crate::service::port::SchemaEncoderPort>, String> {
    crate::infra::protocol::kafka::schema_encoding_factory::new_avro_encoder_port()
}

pub fn get_or_create_json_encoder(
) -> Result<Box<dyn crate::service::port::SchemaEncoderPort>, String> {
    crate::infra::protocol::kafka::schema_encoding_factory::new_json_encoder_port()
}

pub fn get_or_create_protobuf_encoder(
) -> Result<Box<dyn crate::service::port::SchemaEncoderPort>, String> {
    crate::infra::protocol::kafka::schema_encoding_factory::new_protobuf_encoder_port()
}

pub fn encode_with_schema(
    data: Vec<u8>,
    schema_str: String,
    schema_type: crate::domain::SchemaType,
) -> Result<Vec<u8>, String> {
    let mut encoder: Box<dyn crate::service::port::SchemaEncoderPort> = match schema_type {
        crate::domain::SchemaType::avro => get_or_create_avro_encoder()?,
        crate::domain::SchemaType::json => get_or_create_json_encoder()?,
        crate::domain::SchemaType::protobuf => get_or_create_protobuf_encoder()?,
    };
    encoder.encode(data, schema_str)
}

pub fn decode_with_schema(
    data: Vec<u8>,
    schema_str: String,
    schema_type: crate::domain::SchemaType,
) -> Result<Vec<u8>, String> {
    let mut decoder: Box<dyn crate::service::port::SchemaEncoderPort> = match schema_type {
        crate::domain::SchemaType::avro => get_or_create_avro_encoder()?,
        crate::domain::SchemaType::json => get_or_create_json_encoder()?,
        crate::domain::SchemaType::protobuf => get_or_create_protobuf_encoder()?,
    };
    decoder.decode(data, schema_str)
}
