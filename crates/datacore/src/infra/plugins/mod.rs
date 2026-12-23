// Dynamic plugin system: loading, registry, and storage plugin adapter.

pub mod manager;
pub use manager::*;
pub mod storage_adapter;
pub use storage_adapter::*;
