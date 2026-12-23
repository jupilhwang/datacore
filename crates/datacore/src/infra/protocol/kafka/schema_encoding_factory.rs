// Schema encoder port factories.

impl crate::service::port::SchemaEncoderPort for crate::service::schema::AvroEncoder {
    fn encode(&mut self, data: Vec<u8>, schema_str: String) -> Result<Vec<u8>, String> {
        crate::service::schema::AvroEncoder::encode(self, data, schema_str)
    }
    fn decode(&mut self, data: Vec<u8>, schema_str: String) -> Result<Vec<u8>, String> {
        crate::service::schema::AvroEncoder::decode(self, data, schema_str)
    }
}

impl crate::service::port::SchemaEncoderPort for crate::service::schema::JsonEncoder {
    fn encode(&mut self, data: Vec<u8>, schema_str: String) -> Result<Vec<u8>, String> {
        crate::service::schema::JsonEncoder::encode(self, data, schema_str)
    }
    fn decode(&mut self, data: Vec<u8>, schema_str: String) -> Result<Vec<u8>, String> {
        crate::service::schema::JsonEncoder::decode(self, data, schema_str)
    }
}

impl crate::service::port::SchemaEncoderPort for crate::service::schema::ProtobufEncoder {
    fn encode(&mut self, data: Vec<u8>, schema_str: String) -> Result<Vec<u8>, String> {
        crate::service::schema::ProtobufEncoder::encode(self, data, schema_str)
    }
    fn decode(&mut self, data: Vec<u8>, schema_str: String) -> Result<Vec<u8>, String> {
        crate::service::schema::ProtobufEncoder::decode(self, data, schema_str)
    }
}

pub fn new_avro_encoder_port() -> Result<Box<dyn crate::service::port::SchemaEncoderPort>, String> {
    Ok(Box::new(crate::service::schema::new_avro_encoder()?))
}

pub fn new_json_encoder_port() -> Result<Box<dyn crate::service::port::SchemaEncoderPort>, String> {
    Ok(Box::new(crate::service::schema::new_json_encoder()?))
}

pub fn new_protobuf_encoder_port(
) -> Result<Box<dyn crate::service::port::SchemaEncoderPort>, String> {
    Ok(Box::new(crate::service::schema::new_protobuf_encoder()?))
}
