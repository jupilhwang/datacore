// Auth/user-store plugin adapter (external dynamic store via JSON RPC).

use crate::domain::{ScramCredentials, User};
use crate::service::port::UserStore;
use datacore_plugin_api::PLUGIN_KIND_AUTH;
use serde_json::{json, Value};

pub struct PluginUserStore {
    instance: crate::infra::plugins::PluginInstance,
}

impl PluginUserStore {
    pub fn new(instance: crate::infra::plugins::PluginInstance) -> Self {
        Self { instance }
    }

    pub fn metadata(&self) -> crate::infra::plugins::PluginMetadata {
        self.instance.plugin().metadata()
    }

    fn user_to_json(user: &User) -> Value {
        json!({
            "username": user.username,
            "password_hash": user.password_hash,
            "mechanism": user.mechanism.str(),
            "created_at": user.created_at,
            "updated_at": user.updated_at,
        })
    }

    fn user_from_json(value: &Value) -> Result<User, String> {
        let username = value
            .get("username")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "user result missing username".to_string())?
            .to_string();
        let password_hash = value
            .get("password_hash")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let mechanism_str = value
            .get("mechanism")
            .and_then(|v| v.as_str())
            .unwrap_or("PLAIN")
            .to_string();
        let mechanism = crate::domain::sasl_mechanism_from_str(mechanism_str.clone())
            .ok_or_else(|| format!("unknown SASL mechanism from plugin: {}", mechanism_str))?;
        Ok(User {
            username,
            password_hash,
            mechanism,
            created_at: value
                .get("created_at")
                .and_then(|v| v.as_i64())
                .unwrap_or(0),
            updated_at: value
                .get("updated_at")
                .and_then(|v| v.as_i64())
                .unwrap_or(0),
        })
    }

    fn scram_to_json(creds: &ScramCredentials) -> Value {
        json!({
            "username": creds.username,
            "salt": creds.salt,
            "iterations": creds.iterations,
            "stored_key": creds.stored_key,
            "server_key": creds.server_key,
        })
    }

    fn scram_from_json(value: &Value) -> Result<ScramCredentials, String> {
        let username = value
            .get("username")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "scram credentials missing username".to_string())?
            .to_string();
        let salt = serde_json::from_value::<Vec<u8>>(
            value.get("salt").cloned().unwrap_or_else(|| json!([])),
        )
        .map_err(|e| format!("invalid salt from plugin: {}", e))?;
        let stored_key = serde_json::from_value::<Vec<u8>>(
            value
                .get("stored_key")
                .cloned()
                .unwrap_or_else(|| json!([])),
        )
        .map_err(|e| format!("invalid stored_key from plugin: {}", e))?;
        let server_key = serde_json::from_value::<Vec<u8>>(
            value
                .get("server_key")
                .cloned()
                .unwrap_or_else(|| json!([])),
        )
        .map_err(|e| format!("invalid server_key from plugin: {}", e))?;
        Ok(ScramCredentials {
            username,
            salt,
            iterations: value
                .get("iterations")
                .and_then(|v| v.as_i64())
                .unwrap_or(4096) as isize,
            stored_key,
            server_key,
        })
    }
}

impl UserStore for PluginUserStore {
    fn get_user(&mut self, username: String) -> Result<User, String> {
        let result = self
            .instance
            .call_ok("get_user", json!({"username": username}))?;
        Self::user_from_json(&result)
    }

    fn create_user(
        &mut self,
        username: String,
        password: String,
        mechanism: crate::domain::SaslMechanism,
    ) -> Result<User, String> {
        let result = self.instance.call_ok(
            "create_user",
            json!({
                "username": username,
                "password": password,
                "mechanism": mechanism.str(),
            }),
        )?;
        Self::user_from_json(&result)
    }

    fn update_password(&mut self, username: String, new_password: String) -> Result<(), String> {
        self.instance.call_ok(
            "update_password",
            json!({"username": username, "new_password": new_password}),
        )?;
        Ok(())
    }

    fn delete_user(&mut self, username: String) -> Result<(), String> {
        self.instance
            .call_ok("delete_user", json!({"username": username}))?;
        Ok(())
    }

    fn list_users(&mut self) -> Result<Vec<User>, String> {
        let result = self.instance.call_ok("list_users", json!({}))?;
        let array = result
            .as_array()
            .ok_or_else(|| "list_users result must be array".to_string())?;
        array.iter().map(Self::user_from_json).collect()
    }

    fn validate_password(&mut self, username: String, password: String) -> Result<bool, String> {
        let result = self.instance.call_ok(
            "validate_password",
            json!({"username": username, "password": password}),
        )?;
        match result {
            Value::Bool(v) => Ok(v),
            other => other
                .get("valid")
                .and_then(|v| v.as_bool())
                .ok_or_else(|| format!("invalid validate_password result: {}", other)),
        }
    }

    fn get_scram_credentials(&mut self, username: String) -> Result<ScramCredentials, String> {
        let result = self
            .instance
            .call_ok("get_scram_credentials", json!({"username": username}))?;
        Self::scram_from_json(&result)
    }

    fn store_scram_credentials(
        &mut self,
        username: String,
        creds: ScramCredentials,
    ) -> Result<(), String> {
        self.instance.call_ok(
            "store_scram_credentials",
            json!({"username": username, "creds": Self::scram_to_json(&creds)}),
        )?;
        Ok(())
    }
}

#[allow(dead_code)]
fn _use_kind() -> &'static str {
    PLUGIN_KIND_AUTH
}
