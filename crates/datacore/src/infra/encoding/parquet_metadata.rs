// Parquet FileMetaData Thrift compact parser.

use crate::infra::encoding::{new_thrift_reader, ParquetDataType, ThriftReader};

impl ParquetMetadataParser {
    pub fn parse(&mut self, data: Vec<u8>) -> Result<ParsedMetadata, String> {
        self.reader = new_thrift_reader(data);
        self.parse_file_metadata()
    }
    pub fn parse_file_metadata(&mut self) -> Result<ParsedMetadata, String> {
        let mut meta = ParsedMetadata {
            schema: Vec::new(),
            num_rows: 0,
            row_groups: Vec::new(),
            created_by: String::new(),
            version: 0,
        };
        self.reader.read_struct_begin();
        loop {
            let (ft, fid) = self.reader.read_field_header()?;
            if ft == 0 {
                break;
            }
            match fid {
                1 if ft == 5 => meta.version = self.reader.read_i32()?,
                2 if ft == 9 => {
                    let (et, count) = self.reader.read_list_begin()?;
                    if et != 12 {
                        for _ in 0..count {
                            self.skip_field(et)?;
                        }
                    } else {
                        meta.schema = self.parse_schema_elements(count)?;
                    }
                }
                3 if ft == 6 => meta.num_rows = self.reader.read_i64()?,
                4 if ft == 9 => {
                    let (et, count) = self.reader.read_list_begin()?;
                    if et != 12 {
                        for _ in 0..count {
                            self.skip_field(et)?;
                        }
                    } else {
                        meta.row_groups = self.parse_row_groups(count)?;
                    }
                }
                5 if ft == 8 => meta.created_by = self.reader.read_string()?,
                _ => self.skip_field(ft)?,
            }
        }
        self.reader.read_struct_end()?;
        Ok(meta)
    }
    pub fn parse_schema_elements(
        &mut self,
        count: isize,
    ) -> Result<Vec<ParsedSchemaElement>, String> {
        let mut out = Vec::new();
        for _ in 0..count {
            let mut el = ParsedSchemaElement {
                name: String::new(),
                typ: ParquetDataType::binary,
                repetition: ParquetRepetitionType::required,
                num_children: 0,
                converted_type: 0,
            };
            self.reader.read_struct_begin();
            loop {
                let (ft, fid) = self.reader.read_field_header()?;
                if ft == 0 {
                    break;
                }
                match fid {
                    1 if ft == 5 => el.typ = physical_type_to_data_type(self.reader.read_i32()?),
                    3 if ft == 5 => {
                        let v = self.reader.read_i32()?;
                        el.repetition = match v {
                            1 => ParquetRepetitionType::optional,
                            2 => ParquetRepetitionType::repeated,
                            _ => ParquetRepetitionType::required,
                        };
                    }
                    4 if ft == 8 => el.name = self.reader.read_string()?,
                    5 if ft == 5 => el.num_children = self.reader.read_i32()? as isize,
                    6 if ft == 5 => el.converted_type = self.reader.read_i32()?,
                    _ => self.skip_field(ft)?,
                }
            }
            self.reader.read_struct_end()?;
            out.push(el);
        }
        Ok(out)
    }
    pub fn parse_row_groups(&mut self, count: isize) -> Result<Vec<ParsedRowGroup>, String> {
        let mut out = Vec::new();
        for _ in 0..count {
            let mut rg = ParsedRowGroup {
                columns: Vec::new(),
                total_bytes: 0,
                row_count: 0,
            };
            self.reader.read_struct_begin();
            loop {
                let (ft, fid) = self.reader.read_field_header()?;
                if ft == 0 {
                    break;
                }
                match fid {
                    1 if ft == 9 => {
                        let (et, count) = self.reader.read_list_begin()?;
                        if et != 12 {
                            for _ in 0..count {
                                self.skip_field(et)?;
                            }
                        } else {
                            rg.columns = self.parse_column_chunks(count)?;
                        }
                    }
                    2 if ft == 6 => rg.total_bytes = self.reader.read_i64()?,
                    3 if ft == 6 => rg.row_count = self.reader.read_i64()?,
                    _ => self.skip_field(ft)?,
                }
            }
            self.reader.read_struct_end()?;
            out.push(rg);
        }
        Ok(out)
    }
    pub fn parse_column_chunks(
        &mut self,
        count: isize,
    ) -> Result<Vec<ParsedColumnMetadata>, String> {
        let mut out = Vec::new();
        for _ in 0..count {
            let mut cm = ParsedColumnMetadata {
                path: Vec::new(),
                physical_type: 0,
                codec: 0,
                num_values: 0,
                data_offset: 0,
                min_value: Vec::new(),
                max_value: Vec::new(),
                null_count: 0,
            };
            self.reader.read_struct_begin();
            loop {
                let (ft, fid) = self.reader.read_field_header()?;
                if ft == 0 {
                    break;
                }
                match fid {
                    2 if ft == 6 => {
                        let _ = self.reader.read_i64()?;
                    }
                    3 if ft == 12 => {
                        cm = self.parse_column_metadata()?;
                    }
                    _ => self.skip_field(ft)?,
                }
            }
            self.reader.read_struct_end()?;
            out.push(cm);
        }
        Ok(out)
    }
    pub fn parse_column_metadata(&mut self) -> Result<ParsedColumnMetadata, String> {
        let mut cm = ParsedColumnMetadata {
            path: Vec::new(),
            physical_type: 0,
            codec: 0,
            num_values: 0,
            data_offset: 0,
            min_value: Vec::new(),
            max_value: Vec::new(),
            null_count: 0,
        };
        self.reader.read_struct_begin();
        loop {
            let (ft, fid) = self.reader.read_field_header()?;
            if ft == 0 {
                break;
            }
            match fid {
                1 if ft == 5 => cm.physical_type = self.reader.read_i32()?,
                2 if ft == 9 => {
                    let (et, count) = self.reader.read_list_begin()?;
                    for _ in 0..count {
                        self.skip_field(et)?;
                    }
                }
                3 if ft == 9 => {
                    let (et, count) = self.reader.read_list_begin()?;
                    for _ in 0..count {
                        if et == 8 {
                            cm.path.push(self.reader.read_string()?);
                        } else {
                            self.skip_field(et)?;
                        }
                    }
                }
                4 if ft == 5 => cm.codec = self.reader.read_i32()?,
                5 if ft == 6 => cm.num_values = self.reader.read_i64()?,
                6 | 7 if ft == 6 => {
                    let _ = self.reader.read_i64()?;
                }
                9 if ft == 6 => cm.data_offset = self.reader.read_i64()?,
                12 if ft == 12 => {
                    let stats = self.parse_statistics()?;
                    cm.min_value = stats.min_value;
                    cm.max_value = stats.max_value;
                    cm.null_count = stats.null_count;
                }
                _ => self.skip_field(ft)?,
            }
        }
        self.reader.read_struct_end()?;
        Ok(cm)
    }
    pub fn parse_statistics(&mut self) -> Result<StatisticsResult, String> {
        let mut res = StatisticsResult {
            min_value: Vec::new(),
            max_value: Vec::new(),
            null_count: 0,
        };
        self.reader.read_struct_begin();
        loop {
            let (ft, fid) = self.reader.read_field_header()?;
            if ft == 0 {
                break;
            }
            match fid {
                3 if ft == 6 => res.null_count = self.reader.read_i64()?,
                5 if ft == 8 => res.max_value = self.reader.read_binary()?,
                6 if ft == 8 => res.min_value = self.reader.read_binary()?,
                _ => self.skip_field(ft)?,
            }
        }
        self.reader.read_struct_end()?;
        Ok(res)
    }
    pub fn skip_field(&mut self, field_type: u8) -> Result<(), String> {
        match field_type {
            1 | 2 => Ok(()),
            3 => self.reader.skip_raw_bytes(1),
            4 | 5 | 6 => {
                self.reader.read_varint64()?;
                Ok(())
            }
            7 => self.reader.skip_raw_bytes(8),
            8 => {
                self.reader.read_binary()?;
                Ok(())
            }
            9 | 10 => {
                let (et, count) = self.reader.read_list_begin()?;
                for _ in 0..count {
                    self.skip_field(et)?;
                }
                Ok(())
            }
            11 => {
                let size = self.reader.read_varint32()? as isize;
                if size > 0 {
                    let types = self.reader.read_varint32()? as u8;
                    let kt = (types >> 4) & 0x0f;
                    let vt = types & 0x0f;
                    for _ in 0..size {
                        self.skip_field(kt)?;
                        self.skip_field(vt)?;
                    }
                }
                Ok(())
            }
            12 => {
                self.reader.read_struct_begin();
                loop {
                    let (ft, _id) = self.reader.read_field_header()?;
                    if ft == 0 {
                        break;
                    }
                    self.skip_field(ft)?;
                }
                self.reader.read_struct_end()
            }
            _ => Err(format!("unsupported thrift field type {}", field_type)),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ParsedSchemaElement {
    pub name: String,
    pub typ: ParquetDataType,
    pub repetition: ParquetRepetitionType,
    pub num_children: isize,
    pub converted_type: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParquetRepetitionType {
    required,
    optional,
    repeated,
}

#[derive(Clone, Debug)]
pub struct ParsedColumnMetadata {
    pub path: Vec<String>,
    pub physical_type: i32,
    pub codec: i32,
    pub num_values: i64,
    pub data_offset: i64,
    pub min_value: Vec<u8>,
    pub max_value: Vec<u8>,
    pub null_count: i64,
}

#[derive(Clone, Debug)]
pub struct ParsedRowGroup {
    pub columns: Vec<ParsedColumnMetadata>,
    pub total_bytes: i64,
    pub row_count: i64,
}

#[derive(Clone, Debug)]
pub struct ParsedMetadata {
    pub schema: Vec<ParsedSchemaElement>,
    pub num_rows: i64,
    pub row_groups: Vec<ParsedRowGroup>,
    pub created_by: String,
    pub version: i32,
}

#[derive(Clone, Debug)]
pub struct StatisticsResult {
    pub min_value: Vec<u8>,
    pub max_value: Vec<u8>,
    pub null_count: i64,
}

pub struct ParquetMetadataParser {
    pub reader: ThriftReader,
}

pub fn new_parquet_metadata_parser() -> ParquetMetadataParser {
    ParquetMetadataParser {
        reader: new_thrift_reader(Vec::new()),
    }
}

pub fn physical_type_to_data_type(typ: i32) -> ParquetDataType {
    match typ {
        0 => ParquetDataType::boolean,
        1 => ParquetDataType::int32,
        2 => ParquetDataType::int64,
        4 => ParquetDataType::float,
        5 => ParquetDataType::double,
        6 => ParquetDataType::binary,
        _ => ParquetDataType::binary,
    }
}
