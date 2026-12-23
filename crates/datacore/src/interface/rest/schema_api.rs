// Confluent-compatible Schema Registry REST API.

use crate::domain::{CompatibilityLevel, SchemaType};
use serde_json::{json, Value};

fn schema_type_to_str(t: SchemaType) -> String {
    match t {
        SchemaType::avro => "AVRO",
        SchemaType::json => "JSON",
        SchemaType::protobuf => "PROTOBUF",
    }
    .to_string()
}

fn compat_to_str(c: CompatibilityLevel) -> String {
    match c {
        CompatibilityLevel::none => "NONE",
        CompatibilityLevel::backward => "BACKWARD",
        CompatibilityLevel::backward_transitive => "BACKWARD_TRANSITIVE",
        CompatibilityLevel::forward => "FORWARD",
        CompatibilityLevel::forward_transitive => "FORWARD_TRANSITIVE",
        CompatibilityLevel::full => "FULL",
        CompatibilityLevel::full_transitive => "FULL_TRANSITIVE",
    }
    .to_string()
}

impl SchemaAPI {
    pub fn handle_request(
        &mut self,
        method: String,
        path: String,
        body: String,
    ) -> (isize, String) {
        let parts: Vec<String> = path
            .split('?')
            .next()
            .unwrap_or("")
            .split('/')
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .collect();
        if parts.is_empty() {
            return self.error_response(404, 40401, "not found".to_string());
        }
        match parts[0].as_str() {
            "subjects" => self.handle_subjects(method, parts, body),
            "schemas" => self.handle_schemas(method, parts, body),
            "config" => self.handle_config(method, parts, body),
            "compatibility" => self.handle_compatibility(method, parts, body),
            _ => self.error_response(404, 40401, format!("unknown path: {}", path)),
        }
    }

    pub fn handle_subjects(
        &mut self,
        method: String,
        parts: Vec<String>,
        body: String,
    ) -> (isize, String) {
        if parts.len() == 1 {
            return match method.as_str() {
                "GET" => self.list_subjects(),
                _ => self.error_response(405, 40501, "method not allowed".to_string()),
            };
        }
        let subject = parts[1].clone();
        if parts.len() == 2 {
            return match method.as_str() {
                "GET" => self.get_subject(subject),
                "DELETE" => self.delete_subject(subject),
                _ => self.error_response(405, 40501, "method not allowed".to_string()),
            };
        }
        if parts[2] == "versions" {
            if parts.len() == 3 {
                return match method.as_str() {
                    "GET" => self.list_versions(subject),
                    "POST" => self.register_schema(subject, body),
                    _ => self.error_response(405, 40501, "method not allowed".to_string()),
                };
            }
            if parts.len() == 4 {
                let version = match parts[3].parse::<isize>() {
                    Ok(v) => v,
                    Err(_) => {
                        if parts[3] == "latest" {
                            -1
                        } else {
                            return self.error_response(422, 42202, "invalid version".to_string());
                        }
                    }
                };
                return match method.as_str() {
                    "GET" => self.get_schema_by_version(subject, version),
                    "DELETE" => self.delete_version(subject, version),
                    _ => self.error_response(405, 40501, "method not allowed".to_string()),
                };
            }
            if parts.len() == 5 && parts[4] == "schema" {
                let version = parts[3].parse::<isize>().unwrap_or(-1);
                return self.get_raw_schema(subject, version);
            }
        }
        self.error_response(404, 40401, "not found".to_string())
    }

    pub fn handle_schemas(
        &mut self,
        method: String,
        parts: Vec<String>,
        _body: String,
    ) -> (isize, String) {
        if method != "GET" {
            return self.error_response(405, 40501, "method not allowed".to_string());
        }
        if parts.len() >= 3 && parts[1] == "ids" {
            let id = match parts[2].parse::<isize>() {
                Ok(v) => v,
                Err(_) => return self.error_response(422, 42202, "invalid schema id".to_string()),
            };
            if parts.len() >= 4 && parts[3] == "schema" {
                return self.get_raw_schema_by_id(id);
            }
            return self.get_schema_by_id(id);
        }
        self.error_response(404, 40401, "not found".to_string())
    }

    pub fn handle_config(
        &mut self,
        method: String,
        parts: Vec<String>,
        body: String,
    ) -> (isize, String) {
        if parts.len() == 1 {
            return match method.as_str() {
                "GET" => self.get_global_config(),
                "PUT" => self.set_global_config(body),
                _ => self.error_response(405, 40501, "method not allowed".to_string()),
            };
        }
        if parts.len() == 2 {
            let subject = parts[1].clone();
            return match method.as_str() {
                "GET" => self.get_subject_config(subject),
                "PUT" => self.set_subject_config(subject, body),
                "DELETE" => {
                    self.registry
                        .set_compatibility(subject, CompatibilityLevel::backward);
                    self.get_subject_config(parts[1].clone())
                }
                _ => self.error_response(405, 40501, "method not allowed".to_string()),
            };
        }
        self.error_response(404, 40401, "not found".to_string())
    }

    pub fn handle_compatibility(
        &mut self,
        method: String,
        parts: Vec<String>,
        body: String,
    ) -> (isize, String) {
        if method != "POST" {
            return self.error_response(405, 40501, "method not allowed".to_string());
        }
        // compatibility/subjects/{subject}/versions/{version}
        if parts.len() >= 5 && parts[1] == "subjects" && parts[3] == "versions" {
            let subject = parts[2].clone();
            let version = parts[4].parse::<isize>().unwrap_or(-1);
            return self.check_compatibility(subject, version, body);
        }
        self.error_response(404, 40401, "not found".to_string())
    }

    pub fn list_subjects(&mut self) -> (isize, String) {
        let subjects = self.registry.list_subjects();
        (200, json!(subjects).to_string())
    }

    pub fn get_subject(&mut self, subject: String) -> (isize, String) {
        let versions = match self.registry.list_versions(subject.clone()) {
            Ok(v) => v,
            Err(e) => return self.error_response(404, 40401, e),
        };
        (200, json!(versions).to_string())
    }

    pub fn delete_subject(&mut self, subject: String) -> (isize, String) {
        match self.registry.delete_subject(subject) {
            Ok(versions) => (200, json!(versions).to_string()),
            Err(e) => self.error_response(404, 40401, e),
        }
    }

    pub fn list_versions(&mut self, subject: String) -> (isize, String) {
        match self.registry.list_versions(subject) {
            Ok(versions) => (200, json!(versions).to_string()),
            Err(e) => self.error_response(404, 40401, e),
        }
    }

    pub fn register_schema(&mut self, subject: String, body: String) -> (isize, String) {
        let req: Value = match serde_json::from_str(&body) {
            Ok(v) => v,
            Err(e) => return self.error_response(422, 42201, format!("invalid request: {}", e)),
        };
        let Some(schema) = req.get("schema").and_then(|v| v.as_str()) else {
            return self.error_response(422, 42201, "missing schema".to_string());
        };
        let schema_type_str = req
            .get("schemaType")
            .and_then(|v| v.as_str())
            .unwrap_or("AVRO")
            .to_string();
        let schema_type = match crate::domain::schema_type_from_str(schema_type_str) {
            Ok(t) => t,
            Err(e) => return self.error_response(422, 42202, e),
        };
        match self
            .registry
            .register(subject, schema.to_string(), schema_type)
        {
            Ok(id) => (200, json!({"id": id}).to_string()),
            Err(e) => self.error_response(409, 409, e),
        }
    }

    fn schema_json(
        &mut self,
        subject: String,
        version: isize,
    ) -> Result<(isize, Value), (isize, String)> {
        let schema = self
            .registry
            .get_schema_by_subject(subject.clone(), version)
            .map_err(|e| (404isize, e))?;
        let resolved_version = if version < 0 {
            self.registry
                .list_versions(subject.clone())
                .ok()
                .and_then(|v| v.into_iter().max())
                .unwrap_or(1)
        } else {
            version
        };
        Ok((
            resolved_version,
            json!({
                "subject": subject,
                "id": schema.id,
                "version": resolved_version,
                "schema": schema.schema_str,
                "schemaType": schema_type_to_str(schema.schema_type),
            }),
        ))
    }

    pub fn get_schema_by_version(&mut self, subject: String, version: isize) -> (isize, String) {
        match self.schema_json(subject, version) {
            Ok((_, v)) => (200, v.to_string()),
            Err((status, msg)) => self.error_response(status, 40401, msg),
        }
    }

    pub fn delete_version(&mut self, subject: String, version: isize) -> (isize, String) {
        match self.registry.delete_version(subject, version) {
            Ok(v) => (200, json!(v).to_string()),
            Err(e) => self.error_response(404, 40401, e),
        }
    }

    pub fn get_raw_schema(&mut self, subject: String, version: isize) -> (isize, String) {
        match self.registry.get_schema_by_subject(subject, version) {
            Ok(schema) => (200, schema.schema_str),
            Err(e) => self.error_response(404, 40401, e),
        }
    }

    pub fn get_schema_by_id(&mut self, schema_id: isize) -> (isize, String) {
        match self.registry.get_schema(schema_id) {
            Ok(schema) => (
                200,
                json!({
                    "schema": schema.schema_str,
                    "schemaType": schema_type_to_str(schema.schema_type),
                })
                .to_string(),
            ),
            Err(e) => self.error_response(404, 40403, e),
        }
    }

    pub fn get_raw_schema_by_id(&mut self, schema_id: isize) -> (isize, String) {
        match self.registry.get_schema(schema_id) {
            Ok(schema) => (200, schema.schema_str),
            Err(e) => self.error_response(404, 40403, e),
        }
    }

    pub fn get_global_config(&mut self) -> (isize, String) {
        let cfg = self.registry.get_global_config();
        (
            200,
            json!({"compatibilityLevel": compat_to_str(cfg.compatibility)}).to_string(),
        )
    }

    pub fn set_global_config(&mut self, body: String) -> (isize, String) {
        let level = match parse_compat_body(&body) {
            Ok(l) => l,
            Err(e) => return self.error_response(422, 42203, e),
        };
        let mut cfg = self.registry.get_global_config();
        cfg.compatibility = level;
        self.registry.set_global_config(cfg);
        (
            200,
            json!({"compatibility": compat_to_str(level)}).to_string(),
        )
    }

    pub fn get_subject_config(&mut self, subject: String) -> (isize, String) {
        let level = self.registry.get_compatibility(subject);
        (
            200,
            json!({"compatibilityLevel": compat_to_str(level)}).to_string(),
        )
    }

    pub fn set_subject_config(&mut self, subject: String, body: String) -> (isize, String) {
        let level = match parse_compat_body(&body) {
            Ok(l) => l,
            Err(e) => return self.error_response(422, 42203, e),
        };
        self.registry.set_compatibility(subject, level);
        (
            200,
            json!({"compatibility": compat_to_str(level)}).to_string(),
        )
    }

    pub fn check_compatibility(
        &mut self,
        subject: String,
        _version: isize,
        body: String,
    ) -> (isize, String) {
        let req: Value = match serde_json::from_str(&body) {
            Ok(v) => v,
            Err(e) => return self.error_response(422, 42201, format!("invalid request: {}", e)),
        };
        let Some(schema) = req.get("schema").and_then(|v| v.as_str()) else {
            return self.error_response(422, 42201, "missing schema".to_string());
        };
        let schema_type_str = req
            .get("schemaType")
            .and_then(|v| v.as_str())
            .unwrap_or("AVRO")
            .to_string();
        let schema_type = match crate::domain::schema_type_from_str(schema_type_str) {
            Ok(t) => t,
            Err(e) => return self.error_response(422, 42202, e),
        };
        match self
            .registry
            .test_compatibility(subject, schema.to_string(), schema_type)
        {
            Ok(ok) => (200, json!({"is_compatible": ok}).to_string()),
            Err(e) => self.error_response(422, 42203, e),
        }
    }

    pub fn error_response(
        &self,
        status: isize,
        error_code: isize,
        message: String,
    ) -> (isize, String) {
        (
            status,
            json!({"error_code": error_code, "message": message}).to_string(),
        )
    }
}

fn parse_compat_body(body: &str) -> Result<CompatibilityLevel, String> {
    let v: Value = serde_json::from_str(body).map_err(|e| format!("invalid JSON: {}", e))?;
    let level = v
        .get("compatibility")
        .or_else(|| v.get("compatibilityLevel"))
        .and_then(|x| x.as_str())
        .ok_or_else(|| "missing compatibility".to_string())?;
    crate::domain::compatibility_from_str(level.to_string())
}

pub struct SchemaAPI {
    pub registry: Box<dyn crate::service::port::SchemaRegistryRestPort>,
}

pub fn new_schema_api(
    registry: Box<dyn crate::service::port::SchemaRegistryRestPort>,
) -> Box<SchemaAPI> {
    Box::new(SchemaAPI { registry })
}

pub struct RegisterSchemaRequest {
    pub schema: String,
    pub schema_type: String,
    pub references: Vec<ReferenceRequest>,
}

pub struct ReferenceRequest {
    pub name: String,
    pub subject: String,
    pub version: isize,
}

pub struct SchemaResponse {
    pub schema: String,
    pub schema_type: String,
}

pub struct RegisterResponse {
    pub id: isize,
}

pub struct VersionResponse {
    pub subject: String,
    pub id: isize,
    pub version: isize,
    pub schema: String,
    pub schema_type: String,
}

pub struct CompatibilityRequest {
    pub compatibility: String,
}

pub struct CompatibilityResponse {
    pub compatibility_level: String,
}

pub struct CompatibilityCheckResponse {
    pub is_compatible: bool,
}

pub struct ErrorResponse {
    pub error_code: isize,
    pub message: String,
}
