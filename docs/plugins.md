# Storage Engines and Dynamic Plugins

DataCore selects the broker storage backend from `config.toml`:

```toml
[storage]
engine = "memory"                 # built-in raw memory store
# engine = "s3"                   # built-in S3 adapter
# engine = "postgres"             # built-in PostgreSQL adapter
# engine = "plugin:/abs/path/libdatacore_plugin_memory.dylib"
# engine = "plugin:datacore_plugin_memory"
# engine = "plugin"               # uses DATACORE_PLUGIN_PATH
```

Environment variables:
- `DATACORE_PLUGIN_PATH`: library path for `engine = "plugin"`.
- `DATACORE_PLUGIN_DIR`: directory searched for `plugin:<name>` (default `./plugins`).

## Dynamic plugin ABI

Plugins are native shared libraries exporting:

```c
const DatacorePluginApi* datacore_plugin_api(void);
```

The ABI struct is defined in `crates/datacore-plugin-api/src/lib.rs` (`abi_version = 1`):
- metadata: `name`, `version`, `kind` (`"storage"`)
- `create(config_json, err_buf, err_buf_len) -> handle`
- `destroy(handle)`
- `call(handle, op, args_json, out_len) -> char*`
- `free_buffer(ptr, len)`

`call` accepts JSON args and returns a plugin-owned JSON C string:
`{"ok":true,"result": ...}` or `{"ok":false,"error":"..."}`.
The loader validates the ABI version before creating an instance and wraps the instance in `PluginStorageAdapter` (`StoragePort`).

Storage operations currently use `op` names: `create_topic`, `delete_topic`, `list_topics`, `get_topic`, `get_topic_by_id`, `add_partitions`, `append`, `fetch`, `delete_records`, `get_partition_info`, `commit_offsets`, `fetch_offsets`, `list_group_offsets`, group/share state operations, `health_check`, `get_storage_capability`.

A reference implementation is in `crates/plugin-memory` (`datacore-plugin-memory`, built as a `cdylib`).
