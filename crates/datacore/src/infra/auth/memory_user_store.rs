// In-memory SASL user store.

use crate::domain::{SaslMechanism, ScramCredentials, User};
use std::collections::HashMap;

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

impl MemoryUserStore {
    pub fn get_user(&mut self, username: String) -> Result<User, String> {
        self.users
            .get(&username)
            .cloned()
            .ok_or_else(|| format!("user not found: {}", username))
    }

    pub fn create_user(
        &mut self,
        username: String,
        password: String,
        mechanism: SaslMechanism,
    ) -> Result<User, String> {
        if username.is_empty() {
            return Err("username is required".to_string());
        }
        if self.users.contains_key(&username) {
            return Err(format!("user already exists: {}", username));
        }
        let now = now_secs();
        let user = User {
            username: username.clone(),
            password_hash: crate::infra::auth::password_hasher::hash_password(password),
            mechanism,
            created_at: now,
            updated_at: now,
        };
        self.users.insert(username, user.clone());
        Ok(user)
    }

    pub fn update_password(
        &mut self,
        username: String,
        new_password: String,
    ) -> Result<(), String> {
        let Some(user) = self.users.get_mut(&username) else {
            return Err(format!("user not found: {}", username));
        };
        user.password_hash = crate::infra::auth::password_hasher::hash_password(new_password);
        user.updated_at = now_secs();
        Ok(())
    }

    pub fn delete_user(&mut self, username: String) -> Result<(), String> {
        if self.users.remove(&username).is_none() {
            return Err(format!("user not found: {}", username));
        }
        self.scram_map.remove(&username);
        Ok(())
    }

    pub fn list_users(&mut self) -> Result<Vec<User>, String> {
        let mut users: Vec<User> = self.users.values().cloned().collect();
        users.sort_by(|a, b| a.username.cmp(&b.username));
        Ok(users)
    }

    pub fn validate_password(
        &mut self,
        username: String,
        password: String,
    ) -> Result<bool, String> {
        let Some(user) = self.users.get(&username) else {
            return Ok(false);
        };
        Ok(crate::infra::auth::password_hasher::verify_password(
            password,
            user.password_hash.clone(),
        ))
    }

    pub fn get_scram_credentials(&mut self, username: String) -> Result<ScramCredentials, String> {
        self.scram_map
            .get(&username)
            .cloned()
            .ok_or_else(|| format!("scram credentials not found: {}", username))
    }

    pub fn store_scram_credentials(
        &mut self,
        username: String,
        creds: ScramCredentials,
    ) -> Result<(), String> {
        self.scram_map.insert(username, creds);
        Ok(())
    }
}

pub struct MemoryUserStore {
    pub users: HashMap<String, User>,
    pub scram_map: HashMap<String, ScramCredentials>,
    pub lock: std::sync::RwLock<()>,
}

pub fn new_memory_user_store() -> Box<MemoryUserStore> {
    Box::new(MemoryUserStore {
        users: HashMap::new(),
        scram_map: HashMap::new(),
        lock: std::sync::RwLock::new(()),
    })
}

pub fn new_memory_user_store_with_users(users: Vec<User>) -> Box<MemoryUserStore> {
    let mut map = HashMap::new();
    for u in users {
        map.insert(u.username.clone(), u);
    }
    Box::new(MemoryUserStore {
        users: map,
        scram_map: HashMap::new(),
        lock: std::sync::RwLock::new(()),
    })
}

impl crate::service::port::UserStore for MemoryUserStore {
    fn get_user(&mut self, username: String) -> Result<User, String> {
        MemoryUserStore::get_user(self, username)
    }
    fn create_user(
        &mut self,
        username: String,
        password: String,
        mechanism: SaslMechanism,
    ) -> Result<User, String> {
        MemoryUserStore::create_user(self, username, password, mechanism)
    }
    fn update_password(&mut self, username: String, new_password: String) -> Result<(), String> {
        MemoryUserStore::update_password(self, username, new_password)
    }
    fn delete_user(&mut self, username: String) -> Result<(), String> {
        MemoryUserStore::delete_user(self, username)
    }
    fn list_users(&mut self) -> Result<Vec<User>, String> {
        MemoryUserStore::list_users(self)
    }
    fn validate_password(&mut self, username: String, password: String) -> Result<bool, String> {
        MemoryUserStore::validate_password(self, username, password)
    }
    fn get_scram_credentials(&mut self, username: String) -> Result<ScramCredentials, String> {
        MemoryUserStore::get_scram_credentials(self, username)
    }
    fn store_scram_credentials(
        &mut self,
        username: String,
        creds: ScramCredentials,
    ) -> Result<(), String> {
        MemoryUserStore::store_scram_credentials(self, username, creds)
    }
}
