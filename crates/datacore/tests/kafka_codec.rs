use datacore::domain::*;
use datacore::infra::protocol::kafka::*;
use std::collections::HashMap;

fn sample_record(i: usize) -> Record {
    let mut headers = HashMap::new();
    headers.insert("h".to_string(), b"v".to_vec());
    Record {
        key: format!("k{}", i).into_bytes(),
        value: format!("value-{}", i).into_bytes(),
        headers,
        timestamp: 1000 + i as i64,
        compression_type: 0,
        is_control_record: false,
        control_type: ControlRecordType::none,
        producer_id: -1,
        producer_epoch: -1,
    }
}

#[test]
fn test_binary_reader_writer_primitives() {
    let mut w = new_writer_with_capacity(64);
    w.write_i8(-5);
    w.write_i16(1234);
    w.write_i32(-99999);
    w.write_i64(1234567890123);
    w.write_uvarint(300);
    w.write_varint(-123456);
    w.write_string("hello".to_string());
    w.write_nullable_string(None);
    w.write_nullable_string(Some("world".to_string()));
    w.write_compact_string("compact".to_string());
    w.write_compact_nullable_string(None);
    w.write_bytes(vec![1, 2, 3]);
    w.write_compact_bytes(vec![4, 5]);
    w.write_uuid(vec![9u8; 16]);
    w.write_array_len(2);
    w.write_compact_array_len(3);
    w.write_tagged_fields();
    let len = w.len();
    assert_eq!(len, w.bytes().len() as isize);
    let mut r = new_reader(w.bytes());
    assert_eq!(r.read_i8().unwrap(), -5);
    assert_eq!(r.read_i16().unwrap(), 1234);
    assert_eq!(r.read_i32().unwrap(), -99999);
    assert_eq!(r.read_i64().unwrap(), 1234567890123);
    assert_eq!(r.read_uvarint().unwrap(), 300);
    assert_eq!(r.read_varint().unwrap(), -123456);
    assert_eq!(r.read_string().unwrap(), "hello");
    assert_eq!(r.read_nullable_string().unwrap(), "");
    assert_eq!(r.read_nullable_string().unwrap(), "world");
    assert_eq!(r.read_compact_string().unwrap(), "compact");
    assert_eq!(r.read_compact_nullable_string().unwrap(), "");
    assert_eq!(r.read_bytes().unwrap(), vec![1, 2, 3]);
    assert_eq!(r.read_compact_bytes().unwrap(), vec![4, 5]);
    assert_eq!(r.read_uuid().unwrap(), vec![9u8; 16]);
    assert_eq!(r.read_array_len().unwrap(), 2);
    assert_eq!(r.read_compact_array_len().unwrap(), 3);
    r.skip_tagged_fields().unwrap();
    assert_eq!(r.remaining(), 0);
    assert_eq!(r.position(), len);
    assert!(r.read_i32().is_err());
}

#[test]
fn test_byte_views_and_flexible_fields() {
    let mut w = new_writer();
    w.write_bytes(vec![10, 20, 30, 40]);
    let data = w.bytes();
    let mut r = new_reader(data);
    let view = r.read_bytes_as_view().unwrap();
    assert_eq!(view.len(), 4);
    assert!(!view.is_empty());
    assert_eq!(view.bytes(), vec![10, 20, 30, 40]);
    assert_eq!(view.to_owned(), vec![10, 20, 30, 40]);
    let sub = view.slice(1, 3).unwrap();
    assert_eq!(sub.bytes(), vec![20, 30]);
    assert!(view.slice(0, 10).is_err());
    let mut w2 = new_writer();
    w2.write_compact_bytes(vec![7, 8]);
    let mut r2 = new_reader(w2.bytes());
    assert_eq!(r2.peek_bytes_view(1).unwrap().bytes(), vec![3]);
    let cv = r2.read_compact_bytes_view().unwrap();
    assert_eq!(cv.bytes(), vec![7, 8]);
    assert_eq!(r2.remaining_view().len(), 0);
    let mut w3 = new_writer();
    w3.write_string("abc".to_string());
    w3.write_bytes(vec![1]);
    w3.write_array_len(1);
    let mut r3 = new_reader(w3.bytes());
    assert_eq!(r3.read_flex_string(false).unwrap(), "abc");
    assert_eq!(r3.read_flex_bytes(false).unwrap(), vec![1]);
    assert_eq!(r3.read_flex_array_len(false).unwrap(), 1);
    r3.skip_flex_tagged_fields(false).unwrap();
    assert_eq!(r3.position(), 14);
    let mut w4 = new_writer();
    w4.write_compact_string("xyz".to_string());
    w4.write_tagged_field_header(1, 2);
    w4.write_raw(vec![0, 0]);
    w4.write_tagged_fields();
    let mut r4 = new_reader(w4.bytes());
    assert_eq!(r4.read_flex_string(true).unwrap(), "xyz");
    r4.skip_flex_tagged_fields(true).unwrap();
    assert_eq!(r4.remaining(), 2);
    let mut w5 = new_writer();
    w5.write_uvarint(1);
    w5.write_tagged_field_header(1, 2);
    w5.write_raw(vec![0, 0]);
    let mut r5 = new_reader(w5.bytes());
    r5.skip_tagged_fields().unwrap();
    assert_eq!(r5.remaining(), 0);
}

#[test]
fn test_record_batch_roundtrip() {
    let records: Vec<Record> = (0..3).map(sample_record).collect();
    let batch = encode_record_batch(records.clone(), 10);
    let parsed = parse_record_batch(batch.clone()).unwrap();
    assert_eq!(parsed.base_offset, 10);
    assert_eq!(parsed.magic, 2);
    assert_eq!(parsed.records.len(), 3);
    assert_eq!(parsed.last_offset_delta, 2);
    assert_eq!(parsed.records[0].key, b"k0");
    assert_eq!(parsed.records[1].value, b"value-1");
    assert_eq!(parsed.records[2].headers.get("h").unwrap(), b"v");
    assert_eq!(parsed.records[1].timestamp, 1001);
    assert_eq!(
        parse_nested_record_batch(batch.clone())
            .unwrap()
            .records
            .len(),
        3
    );
    assert_eq!(parse_message_set(batch.clone()).unwrap().records.len(), 3);
    let mut corrupted = batch.clone();
    corrupted[30] ^= 0xff;
    assert!(parse_record_batch(corrupted).is_err());
    assert_eq!(
        crc32c_checksum(vec![1, 2, 3]),
        calculate_crc32c(vec![1, 2, 3])
    );
    assert_eq!(
        encode_record_batch_zerocopy(records.clone(), 10).len(),
        batch.len()
    );
    let size = calculate_record_size(0, 0, Box::new(sample_record(0)));
    assert!(size > 0);
    assert!(estimate_batch_size(records) > 61);
    let w = new_writer();
    encode_record(w, sample_record(0), 0, 1000);
}

#[test]
fn test_legacy_message_set_parse() {
    let mut w = new_writer();
    w.write_i64(0); // offset
    let mut msg = new_writer();
    msg.write_i32(0); // crc
    msg.write_i8(1); // magic
    msg.write_i8(0); // attrs
    msg.write_i64(1234); // timestamp
    msg.write_bytes(b"key".to_vec());
    msg.write_bytes(b"val".to_vec());
    let body = msg.bytes();
    w.write_i32(body.len() as i32);
    w.write_raw(body);
    let parsed = parse_message_set(w.bytes()).unwrap();
    assert_eq!(parsed.records.len(), 1);
    assert_eq!(parsed.records[0].value, b"val");
    assert_eq!(parsed.records[0].timestamp, 1234);
    let v2 = encode_record_batch(vec![sample_record(0)], 0);
    let mut r = new_reader(v2);
    r.skip(61).unwrap();
    let rec = parse_record(r, 1000).unwrap();
    assert_eq!(rec.value, b"value-0");
    assert_eq!(rec.timestamp, 1000);
}
