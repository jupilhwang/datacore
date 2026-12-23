// High-level compression service.

impl CompressionService {
    pub fn compress(
        &mut self,
        data: Vec<u8>,
        compression_type: crate::infra::compression::CompressionType,
    ) -> Result<Vec<u8>, String> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        let start = now_millis();
        let mut compressor = self.get_compressor(compression_type)?;
        let original_len = data.len() as i64;
        let compressed = compressor.compress(data)?;
        let duration = now_millis() - start;
        self.metrics
            .record_compress(original_len, compressed.len() as i64, duration, true);
        Ok(compressed)
    }
    pub fn decompress(
        &mut self,
        data: Vec<u8>,
        compression_type: crate::infra::compression::CompressionType,
    ) -> Result<Vec<u8>, String> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        let start = now_millis();
        let mut compressor = self.get_compressor(compression_type)?;
        let compressed_len = data.len() as i64;
        let decompressed = compressor.decompress(data)?;
        let duration = now_millis() - start;
        self.metrics
            .record_decompress(compressed_len, decompressed.len() as i64, duration, true);
        Ok(decompressed)
    }
    pub fn compress_with_default(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        self.compress(data, self.default_compression)
    }
    pub fn decompress_with_default(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        self.decompress(data, self.default_compression)
    }
    pub fn get_compressor(
        &mut self,
        compression_type: crate::infra::compression::CompressionType,
    ) -> Result<Box<dyn crate::infra::compression::Compressor>, String> {
        crate::infra::compression::factory::new_compressor(compression_type)
    }
    pub fn set_default_compression(&mut self, ct: crate::infra::compression::CompressionType) {
        self.default_compression = ct;
    }
    pub fn get_metrics(&self) -> crate::infra::compression::CompressionMetrics {
        crate::infra::compression::metrics::new_compression_metrics()
    }
}

pub struct CompressionService {
    pub config: CompressionConfig,
    pub default_compression: crate::infra::compression::CompressionType,
    pub compressors: std::collections::HashMap<
        crate::infra::compression::CompressionType,
        Box<dyn crate::infra::compression::Compressor>,
    >,
    pub metrics: crate::infra::compression::CompressionMetrics,
    pub logger: Option<Box<crate::infra::observability::Logger>>,
}

pub struct CompressionConfig {
    pub default_compression: crate::infra::compression::CompressionType,
    pub enable_metrics: bool,
    pub compression_threshold_bytes: isize,
    pub gzip_level: isize,
    pub zstd_level: isize,
    pub lz4_acceleration: isize,
}

impl Default for CompressionConfig {
    fn default() -> Self {
        Self {
            default_compression: crate::infra::compression::CompressionType::none,
            enable_metrics: true,
            compression_threshold_bytes: 1024,
            gzip_level: 6,
            zstd_level: 3,
            lz4_acceleration: 1,
        }
    }
}

pub fn new_compression_service(
    config: CompressionConfig,
) -> Result<Box<CompressionService>, String> {
    let default_compression = config.default_compression;
    Ok(Box::new(CompressionService {
        config,
        default_compression,
        compressors: std::collections::HashMap::new(),
        metrics: crate::infra::compression::metrics::new_compression_metrics(),
        logger: None,
    }))
}

pub fn new_default_compression_service() -> Result<Box<CompressionService>, String> {
    new_compression_service(CompressionConfig::default())
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::service::port::CompressionPort for CompressionService {
    fn compress(&mut self, data: Vec<u8>, compression_type: i16) -> Result<Vec<u8>, String> {
        let ct = crate::infra::compression::compression_type_from_i16(compression_type)?;
        CompressionService::compress(self, data, ct)
    }
    fn decompress(&mut self, data: Vec<u8>, compression_type: i16) -> Result<Vec<u8>, String> {
        let ct = crate::infra::compression::compression_type_from_i16(compression_type)?;
        CompressionService::decompress(self, data, ct)
    }
}
