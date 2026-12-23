// Dynamic plugin system: loading, registry, and storage plugin adapter.

pub mod manager;
pub use manager::*;
pub mod storage_adapter;
pub use storage_adapter::*;
pub mod compression_adapter;
pub use compression_adapter::*;
pub mod user_store_adapter;
pub use user_store_adapter::*;
