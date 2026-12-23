// Kafka request header parsing and flexibility rules.

pub struct RequestHeader {
    pub api_key: i16,
    pub api_version: i16,
    pub correlation_id: i32,
    pub client_id: String,
}

pub struct TaggedField {
    pub tag: u64,
    pub data: Vec<u8>,
}

pub struct Request {
    pub header: RequestHeader,
    pub body: Vec<u8>,
}

pub fn is_flexible_version(api_key: crate::infra::protocol::kafka::ApiKey, version: i16) -> bool {
    use crate::infra::protocol::kafka::ApiKey::*;
    let min = match api_key {
        produce => 9,
        fetch => 12,
        list_offsets => 6,
        metadata => 9,
        offset_commit => 8,
        offset_fetch => 6,
        find_coordinator => 3,
        join_group => 6,
        heartbeat => 4,
        leave_group => 4,
        sync_group => 4,
        describe_groups => 5,
        list_groups => 3,
        sasl_handshake => 1,
        api_versions => 3,
        create_topics => 5,
        delete_topics => 4,
        delete_records => 2,
        init_producer_id => 2,
        add_partitions_to_txn => 3,
        add_offsets_to_txn => 3,
        end_txn => 3,
        write_txn_markers => 1,
        txn_offset_commit => 3,
        describe_acls => 2,
        create_acls => 2,
        delete_acls => 2,
        describe_configs => 4,
        alter_configs => 2,
        alter_replica_log_dirs => 2,
        describe_log_dirs => 2,
        sasl_authenticate => 2,
        create_partitions => 2,
        delete_groups => 2,
        incremental_alter_configs => 1,
        consumer_group_heartbeat => 0,
        consumer_group_describe => 0,
        describe_topic_partitions => 0,
        share_group_heartbeat => 0,
        share_group_describe => 0,
        share_fetch => 0,
        share_acknowledge => 0,
        initialize_share_group_state => 0,
        read_share_group_state => 0,
        write_share_group_state => 0,
        delete_share_group_state => 0,
        describe_cluster => 0,
        _ => i16::MAX,
    };
    version >= min
}

pub fn get_request_header_version(
    api_key: crate::infra::protocol::kafka::ApiKey,
    api_version: i16,
) -> i16 {
    if is_flexible_version(api_key, api_version) {
        2
    } else {
        1
    }
}

pub fn get_response_header_version(
    api_key: crate::infra::protocol::kafka::ApiKey,
    api_version: i16,
) -> i16 {
    if is_flexible_version(api_key, api_version) {
        1
    } else {
        0
    }
}

pub fn parse_request(data: Vec<u8>) -> Result<Request, String> {
    let mut r = crate::infra::protocol::kafka::codec::new_reader(data);
    let api_key_i16 = r.read_i16()?;
    let api_version = r.read_i16()?;
    let correlation_id = r.read_i32()?;
    let client_id = if r.remaining() >= 2 {
        r.read_nullable_string()?
    } else {
        String::new()
    };
    let api_key = crate::infra::protocol::kafka::ApiKey::from_i16(api_key_i16)?;
    if is_flexible_version(api_key, api_version) && r.remaining() > 0 {
        r.skip_tagged_fields()?;
    }
    let body = r.remaining_view().bytes();
    Ok(Request {
        header: RequestHeader {
            api_key: api_key_i16,
            api_version,
            correlation_id,
            client_id,
        },
        body,
    })
}
