// Produce helper methods.

use crate::infra::protocol::kafka::codec::parse_record_batch;

impl crate::infra::protocol::kafka::Handler {
    pub fn resolve_produce_topic(
        &mut self,
        t: crate::infra::protocol::kafka::ProduceRequestTopic,
        _version: i16,
    ) -> Option<ResolvedTopic> {
        match self.resolve_or_create_topic(t.name.clone(), true) {
            Ok(meta) => Some(ResolvedTopic {
                name: meta.name,
                id: meta.topic_id,
            }),
            Err(_) => None,
        }
    }
    pub fn decompress_and_parse_partition(
        &mut self,
        _topic_name: String,
        _partition_index: i32,
        raw_records: Vec<u8>,
    ) -> Result<DecompressParseResult, String> {
        let parsed = parse_record_batch(raw_records)?;
        let original_compression_type = parsed.attributes as u8 & 0x07;
        Ok(DecompressParseResult {
            parsed,
            original_compression_type,
        })
    }
    pub fn parse_v2_record_batch_body(
        &mut self,
        _topic_name: String,
        _partition_index: i32,
        records_to_parse: Vec<u8>,
        _header_reader: crate::infra::protocol::kafka::BinaryReader,
    ) -> Result<(Vec<u8>, bool, u8), String> {
        let batch = parse_record_batch(records_to_parse)?;
        let data = crate::infra::protocol::kafka::codec::encode_record_batch(
            batch.records,
            batch.base_offset,
        );
        Ok((data, false, 0))
    }
    pub fn decompress_record_data(
        &mut self,
        _topic_name: String,
        _partition_index: i32,
        records_to_parse: Vec<u8>,
        _compression_type_val: isize,
    ) -> Result<(Vec<u8>, u8), String> {
        Ok((records_to_parse, 0))
    }
    pub fn store_with_auto_create(
        &mut self,
        topic_name: String,
        partition_index: i32,
        records: Vec<crate::domain::Record>,
        acks: i16,
    ) -> Result<crate::domain::AppendResult, String> {
        let _ = self.resolve_or_create_topic(topic_name.clone(), true)?;
        self.storage
            .append(topic_name, partition_index as isize, records, acks)
    }
}

pub struct ResolvedTopic {
    pub name: String,
    pub id: Vec<u8>,
}

pub struct DecompressParseResult {
    pub parsed: crate::infra::protocol::kafka::ParsedRecordBatch,
    pub original_compression_type: u8,
}

pub fn new_error_partition(
    index: i32,
    code: crate::infra::protocol::kafka::ErrorCode,
) -> crate::infra::protocol::kafka::ProduceResponsePartition {
    crate::infra::protocol::kafka::ProduceResponsePartition {
        index,
        error_code: code as i16,
        base_offset: -1,
        log_append_time: -1,
        log_start_offset: -1,
    }
}
