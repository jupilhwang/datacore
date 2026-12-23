// In-memory schema registry with optional persistence.

use crate::domain::{CompatibilityLevel, Schema, SchemaType, SchemaVersion, SubjectConfig};
use sha2::{Digest, Sha256};

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

impl SchemaRegistry {
    pub fn load_from_storage(&mut self) -> Result<(), String> {
        self.recovered = true;
        Ok(())
    }
    pub fn get_global_config(&mut self) -> SubjectConfig {
        self.global_config.clone()
    }
    pub fn set_global_config(&mut self, config: SubjectConfig) {
        self.global_config = config;
    }
    pub fn register(
        &mut self,
        subject: String,
        schema_str: String,
        schema_type: SchemaType,
    ) -> Result<isize, String> {
        crate::service::schema::validator::validate_schema(schema_type, schema_str.clone())?;
        let normalize = self
            .subject_configs
            .get(&subject)
            .map(|c| c.normalize)
            .unwrap_or_else(|| self.global_config.normalize);
        let schema_str = if normalize {
            normalize_schema(schema_str)
        } else {
            schema_str
        };
        let fingerprint = compute_fingerprint(schema_str.clone());

        if let Some(id) = self.find_schema_by_fingerprint(subject.clone(), fingerprint.clone()) {
            return Ok(id);
        }

        let compat = self.get_compatibility(subject.clone());
        if !self.check_compatibility_internal(
            subject.clone(),
            schema_str.clone(),
            schema_type,
            compat,
        )? {
            return Err(format!(
                "Schema being registered is incompatible with an earlier schema for subject '{}'",
                subject
            ));
        }

        let id = self.next_id;
        self.next_id += 1;
        let schema = Schema {
            id,
            schema_type,
            schema_str: schema_str.clone(),
            references: Vec::new(),
            fingerprint,
        };
        let version_num = self
            .subjects
            .get(&subject)
            .and_then(|v| v.iter().map(|x| x.version).max())
            .unwrap_or(0)
            + 1;
        let compat = self.get_compatibility(subject.clone());
        let sv = SchemaVersion {
            version: version_num,
            schema_id: id,
            subject: subject.clone(),
            compatibility: compat,
            created_at: now_secs(),
        };
        self.subjects
            .entry(subject.clone())
            .or_default()
            .push(sv.clone());
        self.schemas.insert(id, schema.clone());
        self.version_map
            .entry(subject.clone())
            .or_default()
            .insert(version_num, id);
        let _ = self.persist_schema(subject, schema, sv);
        Ok(id)
    }
    pub fn get_schema(&mut self, schema_id: isize) -> Result<Schema, String> {
        self.schemas
            .get(&schema_id)
            .cloned()
            .ok_or_else(|| format!("Schema {} not found", schema_id))
    }
    pub fn get_schema_by_subject(
        &mut self,
        subject: String,
        version: isize,
    ) -> Result<Schema, String> {
        let versions = self
            .subjects
            .get(&subject)
            .ok_or_else(|| format!("Subject '{}' not found", subject))?;
        let sv = if version < 0 {
            versions.last()
        } else {
            versions.iter().find(|v| v.version == version)
        }
        .ok_or_else(|| format!("Version {} not found for subject '{}'", version, subject))?;
        self.get_schema(sv.schema_id)
    }
    pub fn get_latest_version(&mut self, subject: String) -> Result<SchemaVersion, String> {
        let versions = self
            .subjects
            .get(&subject)
            .ok_or_else(|| format!("Subject '{}' not found", subject))?;
        versions
            .last()
            .cloned()
            .ok_or_else(|| format!("Subject '{}' has no versions", subject))
    }
    pub fn list_subjects(&mut self) -> Vec<String> {
        let mut out: Vec<String> = self.subjects.keys().cloned().collect();
        out.sort();
        out
    }
    pub fn list_versions(&mut self, subject: String) -> Result<Vec<isize>, String> {
        let versions = self
            .subjects
            .get(&subject)
            .ok_or_else(|| format!("Subject '{}' not found", subject))?;
        Ok(versions.iter().map(|v| v.version).collect())
    }
    pub fn delete_subject(&mut self, subject: String) -> Result<Vec<isize>, String> {
        let versions = self
            .subjects
            .remove(&subject)
            .ok_or_else(|| format!("Subject '{}' not found", subject))?;
        let ids: Vec<isize> = versions.iter().map(|v| v.version).collect();
        self.version_map.remove(&subject);
        self.subject_configs.remove(&subject);
        Ok(ids)
    }
    pub fn delete_version(&mut self, subject: String, version: isize) -> Result<isize, String> {
        let versions = self
            .subjects
            .get_mut(&subject)
            .ok_or_else(|| format!("Subject '{}' not found", subject))?;
        let idx = versions
            .iter()
            .position(|v| v.version == version)
            .ok_or_else(|| format!("Version {} not found for subject '{}'", version, subject))?;
        versions.remove(idx);
        if let Some(m) = self.version_map.get_mut(&subject) {
            m.remove(&version);
        }
        Ok(version)
    }
    pub fn get_compatibility(&mut self, subject: String) -> CompatibilityLevel {
        self.subject_configs
            .get(&subject)
            .map(|c| c.compatibility)
            .unwrap_or(self.global_config.compatibility)
    }
    pub fn set_compatibility(&mut self, subject: String, level: CompatibilityLevel) {
        let entry = self
            .subject_configs
            .entry(subject)
            .or_insert_with(|| SubjectConfig {
                compatibility: level,
                alias: String::new(),
                normalize: false,
            });
        entry.compatibility = level;
    }
    pub fn test_compatibility(
        &mut self,
        subject: String,
        schema_str: String,
        schema_type: SchemaType,
    ) -> Result<bool, String> {
        crate::service::schema::validator::validate_schema(schema_type, schema_str.clone())?;
        let level = self.get_compatibility(subject.clone());
        self.check_compatibility_internal(subject, schema_str, schema_type, level)
    }
    pub fn get_stats(&mut self) -> RegistryStats {
        RegistryStats {
            total_schemas: self.schemas.len() as isize,
            total_subjects: self.subjects.len() as isize,
            next_id: self.next_id,
        }
    }
    pub fn find_schema_by_fingerprint(
        &self,
        subject: String,
        fingerprint: String,
    ) -> Option<isize> {
        self.subjects.get(&subject)?.iter().find_map(|v| {
            let s = self.schemas.get(&v.schema_id)?;
            if s.fingerprint == fingerprint {
                Some(s.id)
            } else {
                None
            }
        })
    }
    pub fn check_compatibility_internal(
        &self,
        subject: String,
        schema_str: String,
        schema_type: SchemaType,
        level: CompatibilityLevel,
    ) -> Result<bool, String> {
        let Some(versions) = self.subjects.get(&subject) else {
            return Ok(true);
        };
        if versions.is_empty() || level == CompatibilityLevel::none {
            return Ok(true);
        }
        let latest = versions.iter().max_by_key(|v| v.version).unwrap();
        let Some(latest_schema) = self.schemas.get(&latest.schema_id) else {
            return Ok(true);
        };
        let check_pair = |old: &str| -> bool {
            match level {
                CompatibilityLevel::backward | CompatibilityLevel::backward_transitive => {
                    crate::service::schema::compatibility::check_backward_compatible(
                        old.to_string(),
                        schema_str.clone(),
                        schema_type,
                    )
                }
                CompatibilityLevel::forward | CompatibilityLevel::forward_transitive => {
                    crate::service::schema::compatibility::check_forward_compatible(
                        old.to_string(),
                        schema_str.clone(),
                        schema_type,
                    )
                }
                CompatibilityLevel::full | CompatibilityLevel::full_transitive => {
                    crate::service::schema::compatibility::check_backward_compatible(
                        old.to_string(),
                        schema_str.clone(),
                        schema_type,
                    ) && crate::service::schema::compatibility::check_forward_compatible(
                        old.to_string(),
                        schema_str.clone(),
                        schema_type,
                    )
                }
                CompatibilityLevel::none => true,
            }
        };
        let transitive = matches!(
            level,
            CompatibilityLevel::backward_transitive
                | CompatibilityLevel::forward_transitive
                | CompatibilityLevel::full_transitive
        );
        if transitive {
            for v in versions {
                if let Some(s) = self.schemas.get(&v.schema_id) {
                    if !check_pair(&s.schema_str) {
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        } else {
            Ok(check_pair(&latest_schema.schema_str))
        }
    }
    pub fn persist_schema(
        &mut self,
        subject: String,
        schema: Schema,
        version: SchemaVersion,
    ) -> Result<(), String> {
        self.schemas.insert(schema.id, schema.clone());
        let versions = self.subjects.entry(subject.clone()).or_default();
        if !versions.iter().any(|v| v.version == version.version) {
            versions.push(version.clone());
        }
        self.version_map
            .entry(subject.clone())
            .or_default()
            .insert(version.version, schema.id);
        Ok(())
    }
}

pub struct SchemaRegistry {
    pub schemas: std::collections::HashMap<isize, Schema>,
    pub subjects: std::collections::HashMap<String, Vec<SchemaVersion>>,
    pub subject_configs: std::collections::HashMap<String, SubjectConfig>,
    pub version_map: std::collections::HashMap<String, std::collections::HashMap<isize, isize>>,
    pub next_id: isize,
    pub global_config: SubjectConfig,
    pub lock: std::sync::RwLock<()>,
    pub storage: Box<dyn crate::service::port::StoragePort>,
    pub default_compat: CompatibilityLevel,
    pub recovered: bool,
}

pub struct RegistryConfig {
    pub default_compatibility: CompatibilityLevel,
    pub auto_register: bool,
    pub normalize_schemas: bool,
}

pub struct RegistryStats {
    pub total_schemas: isize,
    pub total_subjects: isize,
    pub next_id: isize,
}

pub const schemas_topic: &'static str = "__schemas";

pub fn new_registry(
    storage: Box<dyn crate::service::port::StoragePort>,
    config: RegistryConfig,
) -> Box<SchemaRegistry> {
    Box::new(SchemaRegistry {
        schemas: std::collections::HashMap::new(),
        subjects: std::collections::HashMap::new(),
        subject_configs: std::collections::HashMap::new(),
        version_map: std::collections::HashMap::new(),
        next_id: 1,
        global_config: SubjectConfig {
            compatibility: config.default_compatibility,
            alias: String::new(),
            normalize: config.normalize_schemas,
        },
        lock: std::sync::RwLock::new(()),
        storage,
        default_compat: config.default_compatibility,
        recovered: false,
    })
}

pub fn normalize_schema(schema_str: String) -> String {
    match serde_json::from_str::<serde_json::Value>(&schema_str) {
        Ok(v) => v.to_string(),
        Err(_) => schema_str.trim().to_string(),
    }
}

pub fn compute_fingerprint(schema_str: String) -> String {
    let digest = Sha256::digest(schema_str.as_bytes());
    digest.iter().map(|b| format!("{:02x}", b)).collect()
}

impl crate::service::port::SchemaRegistryPort for SchemaRegistry {
    fn get_schema_by_subject(&mut self, subject: String, version: isize) -> Result<Schema, String> {
        SchemaRegistry::get_schema_by_subject(self, subject, version)
    }
}

impl crate::service::port::SchemaRegistryRestPort for SchemaRegistry {
    fn list_subjects(&mut self) -> Vec<String> {
        SchemaRegistry::list_subjects(self)
    }
    fn list_versions(&mut self, subject: String) -> Result<Vec<isize>, String> {
        SchemaRegistry::list_versions(self, subject)
    }
    fn delete_subject(&mut self, subject: String) -> Result<Vec<isize>, String> {
        SchemaRegistry::delete_subject(self, subject)
    }
    fn register(
        &mut self,
        subject: String,
        schema_str: String,
        schema_type: SchemaType,
    ) -> Result<isize, String> {
        SchemaRegistry::register(self, subject, schema_str, schema_type)
    }
    fn get_schema_by_subject(&mut self, subject: String, version: isize) -> Result<Schema, String> {
        SchemaRegistry::get_schema_by_subject(self, subject, version)
    }
    fn get_schema(&mut self, schema_id: isize) -> Result<Schema, String> {
        SchemaRegistry::get_schema(self, schema_id)
    }
    fn delete_version(&mut self, subject: String, version: isize) -> Result<isize, String> {
        SchemaRegistry::delete_version(self, subject, version)
    }
    fn get_global_config(&mut self) -> SubjectConfig {
        SchemaRegistry::get_global_config(self)
    }
    fn set_global_config(&mut self, config: SubjectConfig) {
        SchemaRegistry::set_global_config(self, config)
    }
    fn get_compatibility(&mut self, subject: String) -> CompatibilityLevel {
        SchemaRegistry::get_compatibility(self, subject)
    }
    fn set_compatibility(&mut self, subject: String, level: CompatibilityLevel) {
        SchemaRegistry::set_compatibility(self, subject, level)
    }
    fn test_compatibility(
        &mut self,
        subject: String,
        schema_str: String,
        schema_type: SchemaType,
    ) -> Result<bool, String> {
        SchemaRegistry::test_compatibility(self, subject, schema_str, schema_type)
    }
}
