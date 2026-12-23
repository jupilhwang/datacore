// ApiVersions request/response handling.

impl ApiVersionsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = version >= 3;
        let mut w = crate::infra::protocol::kafka::codec::new_writer();
        w.write_i16(self.error_code);
        if flexible {
            w.write_compact_array_len(self.api_versions.len() as isize);
        } else {
            w.write_array_len(self.api_versions.len() as isize);
        }
        for k in &self.api_versions {
            w.write_i16(k.api_key);
            w.write_i16(k.min_version);
            w.write_i16(k.max_version);
            if flexible {
                w.write_tagged_fields();
            }
        }
        if version >= 1 {
            w.write_i32(self.throttle_time_ms);
        }
        if version >= 3 {
            w.write_compact_array_len(self.supported_features.len() as isize);
            for f in &self.supported_features {
                w.write_compact_string(f.name.clone());
                w.write_i16(f.min_version);
                w.write_i16(f.max_version);
                w.write_tagged_fields();
            }
            w.write_i64(self.finalized_features_epoch);
            w.write_compact_array_len(self.finalized_features.len() as isize);
            for f in &self.finalized_features {
                w.write_compact_string(f.name.clone());
                w.write_i16(f.max_version_level);
                w.write_i16(f.min_version_level);
                w.write_tagged_fields();
            }
            w.write_i8(if self.zk_migration_ready { 1 } else { 0 });
            w.write_tagged_fields();
        }
        w.bytes()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_api_versions(&self, version: i16) -> Vec<u8> {
        new_api_versions_response().encode(version)
    }
}

#[derive(Clone, Debug)]
pub struct ApiVersionsRequest {
    pub client_software_name: String,
    pub client_software_version: String,
}

#[derive(Clone, Debug)]
pub struct ApiVersionsResponse {
    pub error_code: i16,
    pub api_versions: Vec<ApiVersionsResponseKey>,
    pub throttle_time_ms: i32,
    pub supported_features: Vec<ApiVersionsSupportedFeature>,
    pub finalized_features_epoch: i64,
    pub finalized_features: Vec<ApiVersionsFinalizedFeature>,
    pub zk_migration_ready: bool,
}

#[derive(Clone, Debug)]
pub struct ApiVersionsResponseKey {
    pub api_key: i16,
    pub min_version: i16,
    pub max_version: i16,
}

#[derive(Clone, Debug)]
pub struct ApiVersionsSupportedFeature {
    pub name: String,
    pub min_version: i16,
    pub max_version: i16,
}

#[derive(Clone, Debug)]
pub struct ApiVersionsFinalizedFeature {
    pub name: String,
    pub max_version_level: i16,
    pub min_version_level: i16,
}

pub fn parse_api_versions_request(
    mut reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<ApiVersionsRequest, String> {
    let (client_software_name, client_software_version) = if version >= 3 {
        let name = reader.read_compact_string()?;
        let ver = reader.read_compact_string()?;
        (name, ver)
    } else {
        (String::new(), String::new())
    };
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(ApiVersionsRequest {
        client_software_name,
        client_software_version,
    })
}

pub fn new_api_versions_response() -> ApiVersionsResponse {
    let api_versions = crate::infra::protocol::kafka::types::get_supported_api_versions()
        .into_iter()
        .map(|r| ApiVersionsResponseKey {
            api_key: r.api_key as i16,
            min_version: r.min_version,
            max_version: r.max_version,
        })
        .collect();
    ApiVersionsResponse {
        error_code: 0,
        api_versions,
        throttle_time_ms: 0,
        supported_features: Vec::new(),
        finalized_features_epoch: 0,
        finalized_features: Vec::new(),
        zk_migration_ready: false,
    }
}
