// Parquet decoder for files written by parquet_encoder.

use crate::infra::encoding::{
    decode_plain_byte_array_page, decode_plain_int32_page, decode_plain_int64_page,
    new_parquet_metadata_parser, new_thrift_reader, physical_type_to_data_type, ParquetColumn,
    ParquetDataType, ParquetRecord, ParquetRepetitionType, ParquetSchema, ParsedMetadata,
    ParsedRowGroup,
};

impl ParquetDecoder {
    pub fn row_count(&self) -> i64 {
        self.metadata.num_rows
    }
    pub fn schema(&self) -> ParquetSchema {
        let mut columns = Vec::new();
        for (i, el) in self.metadata.schema.iter().enumerate() {
            if i == 0 || el.num_children > 0 {
                continue;
            }
            columns.push(ParquetColumn {
                name: el.name.clone(),
                typ: if el.converted_type == 0 && el.typ == ParquetDataType::binary {
                    ParquetDataType::binary
                } else {
                    physical_type_to_data_type(el.typ.to_physical_type())
                },
                required: el.repetition != ParquetRepetitionType::optional,
            });
        }
        ParquetSchema { columns }
    }
    pub fn read_all(&mut self) -> Result<Vec<ParquetRecord>, String> {
        let mut out = Vec::new();
        for group in self.metadata.row_groups.clone() {
            out.extend(self.read_row_group(group)?);
        }
        Ok(out)
    }
    pub fn read_row_group(&mut self, group: ParsedRowGroup) -> Result<Vec<ParquetRecord>, String> {
        let row_count = group.row_count as isize;
        let cols = self.decode_columns(group)?;
        Ok(build_records(row_count, cols))
    }
    pub fn decode_columns(&mut self, group: ParsedRowGroup) -> Result<DecodedColumns, String> {
        let mut cols = DecodedColumns {
            offsets: Vec::new(),
            timestamps: Vec::new(),
            topics: Vec::new(),
            partitions: Vec::new(),
            keys: Vec::new(),
            values: Vec::new(),
            headers: Vec::new(),
        };
        for cm in &group.columns {
            let name = cm.path.last().cloned().unwrap_or_default();
            let offset = cm.data_offset.max(0) as usize;
            if offset >= self.data.len() {
                return Err("column data offset out of bounds".to_string());
            }
            let (num_values, compressed_size, header_len) =
                parse_page_header(&self.data[offset..])?;
            let _ = num_values;
            let start = offset + header_len as usize;
            let end = (start + compressed_size.max(0) as usize).min(self.data.len());
            let page = self.data[start..end].to_vec();
            match name.as_str() {
                "offset" => cols.offsets = decode_plain_int64_page(page)?,
                "timestamp" => cols.timestamps = decode_plain_int64_page(page)?,
                "partition" => cols.partitions = decode_plain_int32_page(page)?,
                "topic" => cols.topics = decode_plain_byte_array_page(page)?,
                "key" => cols.keys = decode_plain_byte_array_page(page)?,
                "value" => cols.values = decode_plain_byte_array_page(page)?,
                "headers" => cols.headers = decode_plain_byte_array_page(page)?,
                _ => {}
            }
        }
        Ok(cols)
    }
}

pub struct DecodedColumns {
    pub offsets: Vec<i64>,
    pub timestamps: Vec<i64>,
    pub topics: Vec<Vec<u8>>,
    pub partitions: Vec<i32>,
    pub keys: Vec<Vec<u8>>,
    pub values: Vec<Vec<u8>>,
    pub headers: Vec<Vec<u8>>,
}

pub struct ParquetDecoder {
    pub data: Vec<u8>,
    pub metadata: ParsedMetadata,
}

fn skip_field(r: &mut crate::infra::encoding::ThriftReader, ft: u8) -> Result<(), String> {
    match ft {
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
        12 => {
            r.read_struct_begin();
            loop {
                let (ft2, _) = r.read_field_header()?;
                if ft2 == 0 {
                    break;
                }
                skip_field(r, ft2)?;
            }
            r.read_struct_end()
        }
        _ => Ok(()),
    }
}

fn parse_page_header(data: &[u8]) -> Result<(i32, i32, isize), String> {
    let mut r = new_thrift_reader(data.to_vec());
    r.read_struct_begin();
    let mut compressed = 0i32;
    let mut num_values = 0i32;
    loop {
        let (ft, fid) = r.read_field_header()?;
        if ft == 0 {
            break;
        }
        match fid {
            3 if ft == 5 => compressed = r.read_i32()?,
            5 if ft == 12 => {
                r.read_struct_begin();
                loop {
                    let (nft, nfid) = r.read_field_header()?;
                    if nft == 0 {
                        break;
                    }
                    if nfid == 1 && nft == 5 {
                        num_values = r.read_i32()?;
                    } else {
                        skip_field(&mut r, nft)?;
                    }
                }
                r.read_struct_end()?;
            }
            _ => skip_field(&mut r, ft)?,
        }
    }
    Ok((num_values, compressed, r.pos))
}

pub fn new_parquet_decoder(data: Vec<u8>) -> Result<Box<ParquetDecoder>, String> {
    if data.len() < 12 || &data[0..4] != b"PAR1" || &data[data.len() - 4..] != b"PAR1" {
        return Err("invalid parquet magic".to_string());
    }
    let footer_len = i32::from_le_bytes([
        data[data.len() - 8],
        data[data.len() - 7],
        data[data.len() - 6],
        data[data.len() - 5],
    ]);
    if footer_len < 0 {
        return Err("invalid parquet footer length".to_string());
    }
    let meta_end = data.len() - 8;
    if footer_len as usize > meta_end {
        return Err("parquet footer length out of bounds".to_string());
    }
    let meta_start = meta_end - footer_len as usize;
    let metadata_bytes = data[meta_start..meta_end].to_vec();
    let mut parser = new_parquet_metadata_parser();
    let metadata = parser.parse(metadata_bytes)?;
    Ok(Box::new(ParquetDecoder { data, metadata }))
}

pub fn decode_column_by_name(name: String, col_data: Vec<u8>, mut cols: DecodedColumns) {
    let Ok((_n, compressed, header_len)) = parse_page_header(&col_data) else {
        return;
    };
    let start = header_len.max(0) as usize;
    let end = (start + compressed.max(0) as usize).min(col_data.len());
    if start > col_data.len() {
        return;
    }
    let page = col_data[start..end].to_vec();
    match name.as_str() {
        "offset" => {
            if let Ok(v) = decode_plain_int64_page(page) {
                cols.offsets = v;
            }
        }
        "timestamp" => {
            if let Ok(v) = decode_plain_int64_page(page) {
                cols.timestamps = v;
            }
        }
        "partition" => {
            if let Ok(v) = decode_plain_int32_page(page) {
                cols.partitions = v;
            }
        }
        "topic" => {
            if let Ok(v) = decode_plain_byte_array_page(page) {
                cols.topics = v;
            }
        }
        "key" => {
            if let Ok(v) = decode_plain_byte_array_page(page) {
                cols.keys = v;
            }
        }
        "value" => {
            if let Ok(v) = decode_plain_byte_array_page(page) {
                cols.values = v;
            }
        }
        "headers" => {
            if let Ok(v) = decode_plain_byte_array_page(page) {
                cols.headers = v;
            }
        }
        _ => {}
    }
}

pub fn build_records(row_count: isize, cols: DecodedColumns) -> Vec<ParquetRecord> {
    let mut out = Vec::with_capacity(row_count.max(0) as usize);
    for i in 0..row_count.max(0) as usize {
        out.push(ParquetRecord {
            offset: cols.offsets.get(i).copied().unwrap_or(0),
            timestamp: cols.timestamps.get(i).copied().unwrap_or(0),
            topic: cols
                .topics
                .get(i)
                .map(|b| String::from_utf8_lossy(b).to_string())
                .unwrap_or_default(),
            partition: cols.partitions.get(i).copied().unwrap_or(0) as isize,
            key: cols.keys.get(i).cloned().unwrap_or_default(),
            value: cols.values.get(i).cloned().unwrap_or_default(),
            headers: cols
                .headers
                .get(i)
                .map(|b| String::from_utf8_lossy(b).to_string())
                .unwrap_or_default(),
        });
    }
    out
}

pub fn decode_optional_byte_array_page(data: Vec<u8>) -> Result<Vec<Vec<u8>>, String> {
    decode_plain_byte_array_page(data)
}

pub fn skip_definition_levels_if_present(_data: Vec<u8>, pos: isize) -> isize {
    pos.max(0)
}
