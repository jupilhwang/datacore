// @generated from src/service/port/object_store_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub struct ObjectInfo {
    pub key: String,
    pub size: i64,
    pub last_modified: i64,
    pub etag: String,
}

pub trait ObjectStoreReaderPort {
    fn get_object(
        &mut self,
        key: String,
        range_start: i64,
        range_end: serde_json::Value,
        arg3: String,
    ) where
        Self: Sized;
    fn list_objects(&mut self, prefix: String) -> Result<Vec<ObjectInfo>, String>
    where
        Self: Sized;
}

pub trait ObjectStoreWriterPort {
    fn put_object(&mut self, key: String, data: Vec<u8>) -> Result<(), String>
    where
        Self: Sized;
    fn delete_object(&mut self, key: String) -> Result<(), String>
    where
        Self: Sized;
    fn delete_objects_with_prefix(&mut self, prefix: String) -> Result<(), String>
    where
        Self: Sized;
}

pub trait ObjectStorePort: ObjectStoreReaderPort + ObjectStoreWriterPort {}
