// Parquet encoder (v1 pages + Thrift compact FileMetaData footer).

use crate::infra::encoding::{
    new_thrift_writer, zigzag32, zigzag64, ParquetColumn, ParquetColumnChunk, ParquetCompression,
    ParquetDataType, ParquetMetadata, ParquetRecord, ParquetRowGroup, ParquetSchema, ThriftWriter,
};

fn write_varint32(w: &mut ThriftWriter, mut n: u32) {
    loop {
        if n < 0x80 {
            w.buf.push(n as u8);
            break;
        }
        w.buf.push(((n & 0x7f) as u8) | 0x80);
        n >>= 7;
    }
}

fn write_varint64(w: &mut ThriftWriter, mut n: u64) {
    loop {
        if n < 0x80 {
            w.buf.push(n as u8);
            break;
        }
        w.buf.push(((n & 0x7f) as u8) | 0x80);
        n >>= 7;
    }
}

impl ParquetEncoder {
    pub fn add_record(
        &mut self,
        topic: String,
        partition: isize,
        record: crate::domain::Record,
        offset: i64,
    ) -> Result<(), String> {
        let headers = serde_json::to_string(&record.headers).map_err(|e| e.to_string())?;
        let size = (record.key.len() + record.value.len() + headers.len() + 32) as i64;
        self.records.push(ParquetRecord {
            offset,
            timestamp: record.timestamp,
            topic,
            partition,
            key: record.key,
            value: record.value,
            headers,
        });
        self.current_size += size;
        Ok(())
    }
    pub fn add_records(
        &mut self,
        topic: String,
        partition: isize,
        records: Vec<crate::domain::Record>,
        start_offset: i64,
    ) -> Result<(), String> {
        for (i, record) in records.into_iter().enumerate() {
            self.add_record(topic.clone(), partition, record, start_offset + i as i64)?;
        }
        Ok(())
    }
    pub fn should_flush(&self, max_rows: isize) -> bool {
        max_rows > 0 && self.records.len() as isize >= max_rows
    }
    pub fn record_count(&self) -> isize {
        self.records.len() as isize
    }
    pub fn reset(&mut self) {
        self.buffer.clear();
        self.records.clear();
        self.current_size = 0;
    }
    pub fn encode(&mut self) -> Result<(Vec<u8>, ParquetMetadata), String> {
        let (bytes, meta) = encode_batch(self.records.clone(), self.compression)?;
        self.buffer = bytes.clone();
        Ok((bytes, meta))
    }
}

#[derive(Clone, Debug)]
pub struct ColumnData {
    pub name: String,
    pub dtype: ParquetDataType,
    pub required: bool,
    pub i64_values: Vec<i64>,
    pub i32_values: Vec<i32>,
    pub bytes_values: Vec<Vec<u8>>,
    pub null_count: i64,
}

pub struct ParquetEncoder {
    pub compression: ParquetCompression,
    pub buffer: Vec<u8>,
    pub records: Vec<ParquetRecord>,
    pub current_size: i64,
    pub max_file_size: i64,
}

pub fn new_parquet_encoder(
    compression: String,
    max_file_size_mb: isize,
) -> Result<Box<ParquetEncoder>, String> {
    let comp = crate::infra::encoding::parquet_compression_from_string(compression)?;
    let max_size = if max_file_size_mb > 0 {
        max_file_size_mb as i64 * 1024 * 1024
    } else {
        i64::MAX
    };
    Ok(Box::new(ParquetEncoder {
        compression: comp,
        buffer: Vec::new(),
        records: Vec::new(),
        current_size: 0,
        max_file_size: max_size,
    }))
}

pub fn default_parquet_schema() -> ParquetSchema {
    ParquetSchema {
        columns: vec![
            ParquetColumn {
                name: "offset".to_string(),
                typ: ParquetDataType::int64,
                required: true,
            },
            ParquetColumn {
                name: "timestamp".to_string(),
                typ: ParquetDataType::int64,
                required: true,
            },
            ParquetColumn {
                name: "topic".to_string(),
                typ: ParquetDataType::string,
                required: true,
            },
            ParquetColumn {
                name: "partition".to_string(),
                typ: ParquetDataType::int32,
                required: true,
            },
            ParquetColumn {
                name: "key".to_string(),
                typ: ParquetDataType::binary,
                required: false,
            },
            ParquetColumn {
                name: "value".to_string(),
                typ: ParquetDataType::binary,
                required: false,
            },
            ParquetColumn {
                name: "headers".to_string(),
                typ: ParquetDataType::string,
                required: false,
            },
        ],
    }
}

pub fn encode_plain_int64_page(values: Vec<i64>, _null_count: i64, _codec: i32) -> Vec<u8> {
    let mut out = Vec::with_capacity(values.len() * 8);
    for v in values {
        out.extend_from_slice(&v.to_le_bytes());
    }
    out
}

pub fn encode_plain_int64_page_opt(
    values: Vec<i64>,
    null_count: i64,
    is_optional: bool,
    codec: i32,
) -> Vec<u8> {
    let data = encode_plain_int64_page(values, null_count, codec);
    if is_optional {
        let mut out = encode_rle_definition_levels(0);
        out.extend_from_slice(&data);
        out
    } else {
        data
    }
}

pub fn encode_plain_int32_page(values: Vec<i32>, _null_count: i64, _codec: i32) -> Vec<u8> {
    let mut out = Vec::with_capacity(values.len() * 4);
    for v in values {
        out.extend_from_slice(&v.to_le_bytes());
    }
    out
}

pub fn encode_plain_int32_page_opt(
    values: Vec<i32>,
    null_count: i64,
    is_optional: bool,
    codec: i32,
) -> Vec<u8> {
    let data = encode_plain_int32_page(values, null_count, codec);
    if is_optional {
        let mut out = encode_rle_definition_levels(0);
        out.extend_from_slice(&data);
        out
    } else {
        data
    }
}

pub fn encode_plain_byte_array_page(
    values: Vec<Vec<u8>>,
    _null_count: i64,
    _codec: i32,
) -> Vec<u8> {
    let mut out = Vec::new();
    for v in values {
        out.extend_from_slice(&(v.len() as i32).to_le_bytes());
        out.extend_from_slice(&v);
    }
    out
}

pub fn encode_plain_byte_array_page_opt(
    values: Vec<Vec<u8>>,
    null_count: i64,
    is_optional: bool,
    codec: i32,
) -> Vec<u8> {
    let data = encode_plain_byte_array_page(values, null_count, codec);
    if is_optional {
        let mut out = encode_rle_definition_levels(0);
        out.extend_from_slice(&data);
        out
    } else {
        data
    }
}

pub fn encode_rle_definition_levels(count: isize) -> Vec<u8> {
    let mut out = Vec::new();
    if count <= 0 {
        return out;
    }
    // RLE run of `count` ones for bit width 1.
    let mut header = (count as u64) << 1;
    loop {
        if header < 0x80 {
            out.push(header as u8);
            break;
        }
        out.push(((header & 0x7f) as u8) | 0x80);
        header >>= 7;
    }
    out.push(1);
    out
}

pub fn encode_data_page_v1(
    data: Vec<u8>,
    num_values: isize,
    _uncompressed_size: i64,
    _is_optional: bool,
    _codec: i32,
) -> Vec<u8> {
    let mut w = new_thrift_writer();
    w.write_struct_begin();
    w.write_i32(1, 0); // DATA_PAGE
    w.write_i32(2, data.len() as i32);
    w.write_i32(3, data.len() as i32);
    w.write_field_header(12, 5);
    w.write_raw_struct_begin();
    w.write_i32(1, num_values as i32);
    w.write_i32(2, 0); // PLAIN
    w.write_i32(3, 3); // RLE definition levels
    w.write_i32(4, 3); // RLE repetition levels
    w.write_raw_struct_end();
    w.write_struct_end();
    let mut out = w.bytes();
    out.extend_from_slice(&data);
    out
}

pub fn collect_column_data(records: Vec<ParquetRecord>, schema: ParquetSchema) -> Vec<ColumnData> {
    schema
        .columns
        .iter()
        .map(|col| {
            let mut cd = ColumnData {
                name: col.name.clone(),
                dtype: col.typ,
                required: col.required,
                i64_values: Vec::new(),
                i32_values: Vec::new(),
                bytes_values: Vec::new(),
                null_count: 0,
            };
            for r in &records {
                match col.name.as_str() {
                    "offset" => cd.i64_values.push(r.offset),
                    "timestamp" => cd.i64_values.push(r.timestamp),
                    "partition" => cd.i32_values.push(r.partition as i32),
                    "topic" => cd.bytes_values.push(r.topic.as_bytes().to_vec()),
                    "key" => cd.bytes_values.push(r.key.clone()),
                    "value" => cd.bytes_values.push(r.value.clone()),
                    "headers" => cd.bytes_values.push(r.headers.as_bytes().to_vec()),
                    _ => {
                        if matches!(
                            col.typ,
                            ParquetDataType::int64
                                | ParquetDataType::timestamp_millis
                                | ParquetDataType::timestamp_micros
                        ) {
                            cd.i64_values.push(0);
                        } else if col.typ == ParquetDataType::int32 {
                            cd.i32_values.push(0);
                        } else {
                            cd.bytes_values.push(Vec::new());
                        }
                    }
                }
            }
            cd
        })
        .collect()
}

pub fn encode_column_chunk(col: ColumnData, codec: i32) -> (Vec<u8>, i64) {
    let (plain, num_values) = match col.dtype {
        ParquetDataType::int64
        | ParquetDataType::timestamp_millis
        | ParquetDataType::timestamp_micros => {
            let n = col.i64_values.len() as isize;
            (
                encode_plain_int64_page(col.i64_values, col.null_count, codec),
                n,
            )
        }
        ParquetDataType::int32 => {
            let n = col.i32_values.len() as isize;
            (
                encode_plain_int32_page(col.i32_values, col.null_count, codec),
                n,
            )
        }
        _ => {
            let n = col.bytes_values.len() as isize;
            (
                encode_plain_byte_array_page(col.bytes_values, col.null_count, codec),
                n,
            )
        }
    };
    let size = plain.len() as i64;
    (
        encode_data_page_v1(plain, num_values, size, false, codec),
        size,
    )
}

pub fn i64_min_bytes(values: Vec<i64>) -> Vec<u8> {
    values
        .iter()
        .min()
        .map(|v| v.to_le_bytes().to_vec())
        .unwrap_or_default()
}
pub fn i64_max_bytes(values: Vec<i64>) -> Vec<u8> {
    values
        .iter()
        .max()
        .map(|v| v.to_le_bytes().to_vec())
        .unwrap_or_default()
}
pub fn i32_min_bytes(values: Vec<i32>) -> Vec<u8> {
    values
        .iter()
        .min()
        .map(|v| v.to_le_bytes().to_vec())
        .unwrap_or_default()
}
pub fn i32_max_bytes(values: Vec<i32>) -> Vec<u8> {
    values
        .iter()
        .max()
        .map(|v| v.to_le_bytes().to_vec())
        .unwrap_or_default()
}

fn write_schema_elements(w: &mut ThriftWriter, schema: &ParquetSchema) {
    w.write_list_begin(2, 12, schema.columns.len() as isize + 1);
    w.write_raw_struct_begin();
    w.write_string(4, "schema".to_string());
    w.write_i32(5, schema.columns.len() as i32);
    w.write_raw_struct_end();
    for col in &schema.columns {
        w.write_raw_struct_begin();
        w.write_i32(1, col.typ.to_physical_type());
        w.write_i32(3, if col.required { 0 } else { 1 });
        w.write_string(4, col.name.clone());
        if col.typ.has_converted_type() {
            w.write_i32(6, col.typ.converted_type());
        }
        w.write_raw_struct_end();
    }
}

pub fn encode_schema_elements(mut w: ThriftWriter, schema: ParquetSchema) {
    write_schema_elements(&mut w, &schema);
}

fn write_column_statistics(w: &mut ThriftWriter, cm: &ColChunkMeta) {
    w.write_field_header(12, 12);
    w.write_raw_struct_begin();
    w.write_i64(3, cm.null_count);
    w.write_binary(5, cm.max_val.clone());
    w.write_binary(6, cm.min_val.clone());
    w.write_raw_struct_end();
}

pub fn encode_column_statistics(mut w: ThriftWriter, cm: ColChunkMeta) {
    write_column_statistics(&mut w, &cm);
}

fn write_column_chunk_list(w: &mut ThriftWriter, col_chunks_meta: &[ColChunkMeta], codec: i32) {
    w.write_list_begin(1, 12, col_chunks_meta.len() as isize);
    for cm in col_chunks_meta {
        w.write_raw_struct_begin();
        w.write_i64(2, cm.file_offset);
        w.write_field_header(12, 3);
        w.write_raw_struct_begin();
        w.write_i32(1, cm.physical_type);
        w.write_list_begin(2, 5, 1);
        w.write_raw_i32(0);
        w.write_list_begin(3, 8, 1);
        w.write_raw_string(cm.col_name.clone());
        w.write_i32(4, codec);
        w.write_i64(5, cm.num_values);
        w.write_i64(6, cm.total_size);
        w.write_i64(7, cm.total_size);
        w.write_i64(9, cm.data_page_offset);
        write_column_statistics(w, cm);
        w.write_raw_struct_end();
        w.write_raw_struct_end();
    }
}

pub fn encode_column_chunk_list(
    mut w: ThriftWriter,
    col_chunks_meta: Vec<ColChunkMeta>,
    codec: i32,
) {
    write_column_chunk_list(&mut w, &col_chunks_meta, codec);
}

pub fn encode_file_metadata(
    schema: ParquetSchema,
    num_rows: i64,
    col_chunks_meta: Vec<ColChunkMeta>,
    codec: i32,
    created_by: String,
) -> Vec<u8> {
    let mut w = new_thrift_writer();
    w.write_struct_begin();
    w.write_i32(1, 1);
    write_schema_elements(&mut w, &schema);
    w.write_i64(3, num_rows);
    w.write_list_begin(4, 12, 1);
    w.write_raw_struct_begin();
    write_column_chunk_list(&mut w, &col_chunks_meta, codec);
    let total_size: i64 = col_chunks_meta.iter().map(|c| c.total_size).sum();
    w.write_i64(2, total_size);
    w.write_i64(3, num_rows);
    w.write_raw_struct_end();
    w.write_string(5, created_by);
    w.write_struct_end();
    w.bytes()
}

#[derive(Clone, Debug)]
pub struct ColChunkMeta {
    pub col_name: String,
    pub physical_type: i32,
    pub file_offset: i64,
    pub data_page_offset: i64,
    pub total_size: i64,
    pub num_values: i64,
    pub null_count: i64,
    pub min_val: Vec<u8>,
    pub max_val: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct RecordRange {
    pub min_offset: i64,
    pub max_offset: i64,
    pub min_timestamp: i64,
    pub max_timestamp: i64,
}

pub fn compute_record_range(records: Vec<ParquetRecord>) -> RecordRange {
    if records.is_empty() {
        return RecordRange {
            min_offset: 0,
            max_offset: 0,
            min_timestamp: 0,
            max_timestamp: 0,
        };
    }
    let mut min_offset = i64::MAX;
    let mut max_offset = i64::MIN;
    let mut min_ts = i64::MAX;
    let mut max_ts = i64::MIN;
    for r in records {
        min_offset = min_offset.min(r.offset);
        max_offset = max_offset.max(r.offset);
        min_ts = min_ts.min(r.timestamp);
        max_ts = max_ts.max(r.timestamp);
    }
    RecordRange {
        min_offset,
        max_offset,
        min_timestamp: min_ts,
        max_timestamp: max_ts,
    }
}

pub fn build_column_chunks(
    cols: Vec<ColumnData>,
    codec: i32,
    _file_bytes: Vec<u8>,
) -> Vec<ColChunkMeta> {
    let mut offset = 4i64;
    let mut metas = Vec::new();
    for col in cols {
        let (page, _uncompressed) = encode_column_chunk(col.clone(), codec);
        let (min_val, max_val) = if matches!(
            col.dtype,
            ParquetDataType::int64
                | ParquetDataType::timestamp_millis
                | ParquetDataType::timestamp_micros
        ) {
            (
                i64_min_bytes(col.i64_values.clone()),
                i64_max_bytes(col.i64_values.clone()),
            )
        } else if col.dtype == ParquetDataType::int32 {
            (
                i32_min_bytes(col.i32_values.clone()),
                i32_max_bytes(col.i32_values.clone()),
            )
        } else {
            let min = col.bytes_values.iter().min().cloned().unwrap_or_default();
            let max = col.bytes_values.iter().max().cloned().unwrap_or_default();
            (min, max)
        };
        let num_values = col
            .i64_values
            .len()
            .max(col.i32_values.len())
            .max(col.bytes_values.len()) as i64;
        let size = page.len() as i64;
        metas.push(ColChunkMeta {
            col_name: col.name,
            physical_type: col.dtype.to_physical_type(),
            file_offset: offset,
            data_page_offset: offset,
            total_size: size,
            num_values,
            null_count: col.null_count,
            min_val,
            max_val,
        });
        offset += size;
    }
    metas
}

pub fn build_row_group_metadata(
    col_metas: Vec<ColChunkMeta>,
    record_count: isize,
    _range: RecordRange,
    compression: ParquetCompression,
) -> ParquetRowGroup {
    let columns = col_metas
        .into_iter()
        .map(|m| ParquetColumnChunk {
            column_name: m.col_name,
            data_offset: m.data_page_offset,
            data_size: m.total_size,
            value_count: m.num_values,
            null_count: m.null_count,
            min_value: String::from_utf8_lossy(&m.min_val).to_string(),
            max_value: String::from_utf8_lossy(&m.max_val).to_string(),
            min_bytes: m.min_val,
            max_bytes: m.max_val,
            compression,
        })
        .collect();
    ParquetRowGroup {
        row_count: record_count,
        columns,
    }
}

pub fn encode_batch(
    records: Vec<ParquetRecord>,
    compression: ParquetCompression,
) -> Result<(Vec<u8>, ParquetMetadata), String> {
    let schema = default_parquet_schema();
    let num_rows = records.len() as i64;
    let cols = collect_column_data(records.clone(), schema.clone());
    let codec = compression.to_thrift_codec();
    let mut file = b"PAR1".to_vec();
    let mut metas = Vec::new();
    let mut offset = 4i64;
    for col in cols {
        let (min_val, max_val) = if matches!(
            col.dtype,
            ParquetDataType::int64
                | ParquetDataType::timestamp_millis
                | ParquetDataType::timestamp_micros
        ) {
            (
                i64_min_bytes(col.i64_values.clone()),
                i64_max_bytes(col.i64_values.clone()),
            )
        } else if col.dtype == ParquetDataType::int32 {
            (
                i32_min_bytes(col.i32_values.clone()),
                i32_max_bytes(col.i32_values.clone()),
            )
        } else {
            let min = col.bytes_values.iter().min().cloned().unwrap_or_default();
            let max = col.bytes_values.iter().max().cloned().unwrap_or_default();
            (min, max)
        };
        let num_values = col
            .i64_values
            .len()
            .max(col.i32_values.len())
            .max(col.bytes_values.len()) as i64;
        let (page, _uncompressed) = encode_column_chunk(col.clone(), codec);
        let size = page.len() as i64;
        metas.push(ColChunkMeta {
            col_name: col.name,
            physical_type: col.dtype.to_physical_type(),
            file_offset: offset,
            data_page_offset: offset,
            total_size: size,
            num_values,
            null_count: col.null_count,
            min_val,
            max_val,
        });
        file.extend_from_slice(&page);
        offset += size;
    }
    let metadata_bytes = encode_file_metadata(
        schema.clone(),
        num_rows,
        metas.clone(),
        codec,
        "datacore".to_string(),
    );
    file.extend_from_slice(&metadata_bytes);
    file.extend_from_slice(&(metadata_bytes.len() as i32).to_le_bytes());
    file.extend_from_slice(b"PAR1");
    let record_count = records.len() as isize;
    let range = compute_record_range(records);
    let row_group = build_row_group_metadata(metas, record_count, range, compression);
    let file_size = file.len() as i64;
    let metadata = ParquetMetadata {
        schema,
        row_groups: vec![row_group],
        created_by: "datacore".to_string(),
        num_rows,
        compression,
        file_size,
    };
    Ok((file, metadata))
}

fn skip_thrift_field(
    r: &mut crate::infra::encoding::ThriftReader,
    field_type: u8,
) -> Result<(), String> {
    match field_type {
        1 | 2 => Ok(()),
        3 => r.skip_raw_bytes(1),
        4 | 5 | 6 => {
            r.read_varint64()?;
            Ok(())
        }
        7 => r.skip_raw_bytes(8),
        8 => {
            r.read_binary()?;
            Ok(())
        }
        9 | 10 => {
            let (et, count) = r.read_list_begin()?;
            for _ in 0..count {
                skip_thrift_field(r, et)?;
            }
            Ok(())
        }
        11 => {
            let size = r.read_varint32()? as isize;
            if size > 0 {
                r.skip_raw_bytes(1)?;
                let (kt, vt) = if r.pos > 0 { (0u8, 0u8) } else { (0u8, 0u8) };
                let _ = (kt, vt);
            }
            Ok(())
        }
        12 => {
            r.read_struct_begin();
            loop {
                let (ft, _id) = r.read_field_header()?;
                if ft == 0 {
                    break;
                }
                skip_thrift_field(r, ft)?;
            }
            r.read_struct_end()?;
            Ok(())
        }
        _ => Err(format!("unsupported thrift field type {}", field_type)),
    }
}

pub fn parse_page_header_num_values(data: Vec<u8>) -> Result<(i32, isize), String> {
    let mut r = crate::infra::encoding::new_thrift_reader(data);
    r.read_struct_begin();
    let mut num_values = 0i32;
    loop {
        let (ft, fid) = r.read_field_header()?;
        if ft == 0 {
            break;
        }
        if fid == 5 && ft == 12 {
            r.read_struct_begin();
            loop {
                let (nft, nfid) = r.read_field_header()?;
                if nft == 0 {
                    break;
                }
                if nfid == 1 && nft == 5 {
                    num_values = r.read_i32()?;
                } else {
                    skip_thrift_field(&mut r, nft)?;
                }
            }
            r.read_struct_end()?;
        } else {
            skip_thrift_field(&mut r, ft)?;
        }
    }
    Ok((num_values, r.pos))
}

pub fn decode_plain_int64_page(data: Vec<u8>) -> Result<Vec<i64>, String> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i + 8 <= data.len() {
        out.push(i64::from_le_bytes([
            data[i],
            data[i + 1],
            data[i + 2],
            data[i + 3],
            data[i + 4],
            data[i + 5],
            data[i + 6],
            data[i + 7],
        ]));
        i += 8;
    }
    Ok(out)
}

pub fn decode_plain_int32_page(data: Vec<u8>) -> Result<Vec<i32>, String> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i + 4 <= data.len() {
        out.push(i32::from_le_bytes([
            data[i],
            data[i + 1],
            data[i + 2],
            data[i + 3],
        ]));
        i += 4;
    }
    Ok(out)
}

pub fn decode_plain_byte_array_page(data: Vec<u8>) -> Result<Vec<Vec<u8>>, String> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i + 4 <= data.len() {
        let len = i32::from_le_bytes([data[i], data[i + 1], data[i + 2], data[i + 3]]);
        i += 4;
        if len < 0 || i + len as usize > data.len() {
            return Err("invalid byte array length".to_string());
        }
        out.push(data[i..i + len as usize].to_vec());
        i += len as usize;
    }
    Ok(out)
}

#[allow(dead_code)]
fn _unused_writer(w: &mut ThriftWriter) {
    write_varint32(w, zigzag32(1));
    write_varint64(w, zigzag64(1));
}
