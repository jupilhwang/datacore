use datacore::domain::*;
use datacore::infra::encoding::*;
use std::collections::HashMap;

fn rec(i: i64) -> Record {
    let mut headers = HashMap::new();
    headers.insert("h".to_string(), b"v".to_vec());
    Record {
        key: format!("k{}", i).into_bytes(),
        value: format!("v{}", i).into_bytes(),
        headers,
        timestamp: 1000 + i,
        compression_type: 0,
        is_control_record: false,
        control_type: ControlRecordType::none,
        producer_id: -1,
        producer_epoch: -1,
    }
}

#[test]
fn test_thrift_roundtrip() {
    let mut w = new_thrift_writer();
    w.write_struct_begin();
    w.write_i32(1, 42);
    w.write_i64(2, -1234567890123);
    w.write_string(3, "hello".to_string());
    w.write_bool(4, true);
    w.write_list_begin(5, 5, 2);
    w.write_raw_i32(7);
    w.write_raw_i32(-9);
    w.write_struct_end();
    let bytes = w.bytes();
    let mut r = new_thrift_reader(bytes);
    r.read_struct_begin();
    let (ft, fid) = r.read_field_header().unwrap();
    assert_eq!((ft, fid), (5, 1));
    assert_eq!(r.read_i32().unwrap(), 42);
    let (ft, fid) = r.read_field_header().unwrap();
    assert_eq!((ft, fid), (6, 2));
    assert_eq!(r.read_i64().unwrap(), -1234567890123);
    let (ft, fid) = r.read_field_header().unwrap();
    assert_eq!((ft, fid), (8, 3));
    assert_eq!(r.read_string().unwrap(), "hello");
    let (ft, fid) = r.read_field_header().unwrap();
    assert_eq!((ft, fid), (1, 4));
    let (ft, fid) = r.read_field_header().unwrap();
    assert_eq!((ft, fid), (9, 5));
    let (et, count) = r.read_list_begin().unwrap();
    assert_eq!(et, 5);
    assert_eq!(count, 2);
    assert_eq!(r.read_raw_i32().unwrap(), 7);
    assert_eq!(r.read_raw_i32().unwrap(), -9);
    let (ft, _) = r.read_field_header().unwrap();
    assert_eq!(ft, 0);
    r.read_struct_end().unwrap();
    assert_eq!(zigzag32(-1), 1);
    assert_eq!(zigzag64(-1), 1);
    assert_eq!(unzigzag32(1), -1);
    assert_eq!(unzigzag64(1), -1);
}

#[test]
fn test_rle_dict_le() {
    let levels = decode_rle_definition_levels(vec![6, 1], 1).unwrap();
    assert_eq!(levels, vec![1, 1, 1]);
    let packed = decode_bit_packed_values(vec![0b10101010, 0b00000010], 3, 4);
    assert_eq!(packed.len(), 4);
    assert_eq!(bits_required(1), 1);
    assert_eq!(bits_required(5), 3);
    assert_eq!(bits_required(0), 0);
    let (v, pos) = read_varint(vec![0xac, 0x02], 0);
    assert_eq!(v, 300);
    assert_eq!(pos, 2);
    assert_eq!(
        apply_int32_dictionary(vec![10, 20], vec![1, 0, 1]),
        vec![20, 10, 20]
    );
    assert_eq!(apply_int64_dictionary(vec![1, 2], vec![0]), vec![1]);
    assert_eq!(
        apply_byte_array_dictionary(vec![b"a".to_vec()], vec![0]),
        vec![b"a".to_vec()]
    );
    assert!(apply_int32_dictionary_safe(vec![1], vec![5]).is_err());
    assert_eq!(read_le_u32(vec![1, 0, 0, 0], 0), 1);
    assert_eq!(read_le_i64(vec![0xff; 8], 0), -1);
    assert_eq!(read_le_u32(vec![], 0), 0);
}

#[test]
fn test_parquet_encoder_decoder() {
    let mut enc = new_parquet_encoder("uncompressed".to_string(), 1).unwrap();
    assert_eq!(enc.record_count(), 0);
    enc.add_records("t".to_string(), 0, vec![rec(1), rec(2), rec(3)], 10)
        .unwrap();
    assert_eq!(enc.record_count(), 3);
    assert!(enc.should_flush(3));
    assert!(!enc.should_flush(10));
    let (bytes, meta) = enc.encode().unwrap();
    assert_eq!(&bytes[0..4], b"PAR1");
    assert_eq!(&bytes[bytes.len() - 4..], b"PAR1");
    assert_eq!(meta.num_rows, 3);
    assert_eq!(meta.row_groups.len(), 1);
    assert_eq!(meta.schema.columns.len(), 7);
    assert_eq!(meta.file_size, bytes.len() as i64);
    let mut dec = new_parquet_decoder(bytes).unwrap();
    assert_eq!(dec.row_count(), 3);
    let schema = dec.schema();
    assert_eq!(schema.columns.len(), 7);
    assert_eq!(schema.columns[0].name, "offset");
    let rows = dec.read_all().unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].offset, 10);
    assert_eq!(rows[1].topic, "t");
    assert_eq!(rows[2].key, b"k3");
    assert_eq!(rows[2].value, b"v3");
    assert_eq!(rows[0].timestamp, 1001);
    assert!(rows[0].headers.contains("\"h\""));
    assert!(new_parquet_decoder(b"BAD!".to_vec()).is_err());
    enc.reset();
    assert_eq!(enc.record_count(), 0);
    let schema = default_parquet_schema();
    assert_eq!(schema.columns.len(), 7);
    assert_eq!(
        parquet_compression_from_string("zstd".to_string()).unwrap(),
        ParquetCompression::zstd
    );
    assert_eq!(ParquetCompression::snappy.str(), "snappy");
    assert_eq!(ParquetCompression::snappy.to_thrift_codec(), 1);
    assert_eq!(ParquetDataType::int64.to_physical_type(), 2);
    assert!(ParquetDataType::string.has_converted_type());
    assert_eq!(ParquetDataType::string.converted_type(), 0);
    assert_eq!(encode_plain_int64_page(vec![1, 2], 0, 0).len(), 16);
    assert_eq!(
        decode_plain_int64_page(vec![1, 0, 0, 0, 0, 0, 0, 0]).unwrap(),
        vec![1]
    );
    assert_eq!(decode_plain_int32_page(vec![2, 0, 0, 0]).unwrap(), vec![2]);
    let ba = encode_plain_byte_array_page(vec![b"hi".to_vec()], 0, 0);
    assert_eq!(
        decode_plain_byte_array_page(ba).unwrap(),
        vec![b"hi".to_vec()]
    );
    let page = encode_data_page_v1(vec![1, 2], 2, 2, false, 0);
    let (nv, hdr) = parse_page_header_num_values(page).unwrap();
    assert_eq!(nv, 2);
    assert!(hdr > 0);
    let range = compute_record_range(vec![ParquetRecord {
        offset: 5,
        timestamp: 9,
        topic: "t".to_string(),
        partition: 0,
        key: vec![],
        value: vec![],
        headers: String::new(),
    }]);
    assert_eq!(range.min_offset, 5);
    assert_eq!(range.max_timestamp, 9);
    assert_eq!(i64_min_bytes(vec![3, 1, 2]), 1i64.to_le_bytes().to_vec());
    assert_eq!(i32_max_bytes(vec![3, 1, 2]), 3i32.to_le_bytes().to_vec());
    assert_eq!(encode_rle_definition_levels(3), vec![6, 1]);
    let _ = encode_plain_int64_page_opt(vec![1], 0, true, 0);
    let _ = encode_plain_int32_page_opt(vec![1], 0, true, 0);
    let _ = encode_plain_byte_array_page_opt(vec![b"x".to_vec()], 0, true, 0);
    let mut parser = new_parquet_metadata_parser();
    assert!(parser.parse(vec![0]).is_ok());
    assert_eq!(physical_type_to_data_type(2), ParquetDataType::int64);
}
