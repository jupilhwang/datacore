// DataCore Rust implementation.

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
    fn list_objects(&mut self, prefix: String) -> Result<Vec<ObjectInfo>, String>;
    fn read_object(&mut self, _key: String) -> Result<Vec<u8>, String> {
        Err("read_object not supported".to_string())
    }
}

pub trait ObjectStoreWriterPort {
    fn put_object(&mut self, key: String, data: Vec<u8>) -> Result<(), String>;
    fn delete_object(&mut self, key: String) -> Result<(), String>;
    fn delete_objects_with_prefix(&mut self, prefix: String) -> Result<(), String>;
}

pub trait ObjectStorePort: ObjectStoreReaderPort + ObjectStoreWriterPort {}
