use datacore::infra::compression::*;

#[test]
fn test_compression_type_helpers() {
    assert_eq!(CompressionType::gzip.str(), "gzip");
    assert_eq!(
        compression_type_from_string("ZSTD".to_string()).unwrap(),
        CompressionType::zstd
    );
    assert!(compression_type_from_string("bad".to_string()).is_err());
    assert_eq!(
        compression_type_from_i16(2).unwrap(),
        CompressionType::snappy
    );
    assert!(compression_type_from_i16(9).is_err());
    let err = new_compressor_error("bad".to_string(), "compression_failed".to_string());
    assert_eq!(err.msg(), "compression_failed: bad");
    assert_eq!(err.code(), 2);
}

#[test]
fn test_all_compressors_roundtrip() {
    let payload = b"datacore kafka compression test payload ".repeat(100);
    for ct in list_available_compressors() {
        let mut c = new_compressor(ct).unwrap();
        let compressed = c.compress(payload.clone()).unwrap();
        if ct != CompressionType::none {
            assert!(!compressed.is_empty());
        }
        let decompressed = c.decompress(compressed).unwrap();
        assert_eq!(decompressed, payload, "roundtrip failed for {:?}", ct);
    }
}

#[test]
fn test_gzip_kafka_prefix() {
    let payload = b"hello gzip".to_vec();
    let c = new_gzip_compressor();
    let mut compressed = c.compress(payload.clone()).unwrap();
    assert_eq!(compressed[0], 0x1f);
    assert_eq!(compressed[1], 0x8b);
    let mut prefixed = (payload.len() as u32).to_be_bytes().to_vec();
    prefixed.extend_from_slice(&compressed);
    assert!(has_kafka_gzip_prefix(prefixed.clone()));
    assert_eq!(c.decompress(prefixed).unwrap(), payload);
    compressed.clear();
}

#[test]
fn test_snappy_xerial_and_raw() {
    let payload = b"snappy data ".repeat(50);
    let raw = new_snappy_compressor();
    let raw_compressed = raw.compress(payload.clone()).unwrap();
    assert_eq!(raw.decompress(raw_compressed).unwrap(), payload);

    let c = new_snappy_compressor_c();
    let xerial = c.compress(payload.clone()).unwrap();
    assert!(is_xerial_snappy(xerial.clone()));
    assert_eq!(&xerial[..8], xerial_snappy_magic);
    assert_eq!(c.decompress(xerial.clone()).unwrap(), payload);
    assert_eq!(c.decompress_xerial(xerial).unwrap(), payload);

    // PPY framed variant
    let raw2 = new_snappy_compressor().compress(payload.clone()).unwrap();
    let mut ppy = Vec::new();
    ppy.extend_from_slice(&[b'P', b'P', b'Y', 0]);
    ppy.extend_from_slice(&1i32.to_be_bytes());
    ppy.extend_from_slice(&1i32.to_be_bytes());
    ppy.extend_from_slice(&(raw2.len() as i32).to_be_bytes());
    ppy.extend_from_slice(&raw2);
    assert!(is_ppy_snappy(ppy.clone()));
    assert_eq!(c.decompress(ppy).unwrap(), payload);
}

#[test]
fn test_lz4_and_zstd_frames() {
    let payload = b"lz4 zstd payload ".repeat(3000);
    let lz4 = new_lz4_compressor();
    let lz4_data = lz4.compress(payload.clone()).unwrap();
    assert_eq!(&lz4_data[..4], &[0x04, 0x22, 0x4d, 0x18]);
    assert_eq!(lz4.decompress(lz4_data.clone()).unwrap(), payload);
    let mut prefixed = (payload.len() as u32).to_be_bytes().to_vec();
    prefixed.extend_from_slice(&lz4_data);
    let lz4c = new_lz4_compressor_c();
    assert!(has_kafka_lz4_prefix(prefixed.clone()));
    assert_eq!(lz4c.decompress(prefixed).unwrap(), payload);
    assert_eq!(lz4c.compression_type(), CompressionType::lz4);

    let zstd = new_zstd_compressor_with_level(3);
    let zdata = zstd.compress(payload.clone()).unwrap();
    assert_eq!(&zdata[..4], &[0x28, 0xb5, 0x2f, 0xfd]);
    assert_eq!(zstd.decompress(zdata.clone()).unwrap(), payload);
    let zc = new_zstd_compressor_c();
    assert_eq!(zc.decompress(zdata).unwrap(), payload);
}

#[test]
fn test_compression_service() {
    let mut svc = new_default_compression_service().unwrap();
    let payload = b"service payload ".repeat(20);
    let gz = svc
        .compress(payload.clone(), CompressionType::gzip)
        .unwrap();
    assert_eq!(svc.decompress(gz, CompressionType::gzip).unwrap(), payload);
    let z = svc
        .compress(payload.clone(), CompressionType::zstd)
        .unwrap();
    assert_eq!(svc.decompress(z, CompressionType::zstd).unwrap(), payload);
    svc.set_default_compression(CompressionType::snappy);
    assert_eq!(svc.default_compression, CompressionType::snappy);
    let s = svc.compress_with_default(payload.clone()).unwrap();
    assert_eq!(svc.decompress_with_default(s).unwrap(), payload);
    let _ = svc.get_metrics();
    let _ = svc.get_compressor(CompressionType::lz4).unwrap();
}
