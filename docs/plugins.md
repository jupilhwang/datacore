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


## Plugin Kinds and Additional Dynamic Plugins

### Compression plugins (`kind = "compression"`)

The host API `datacore::infra::plugins::PluginManager` now exposes:

```rust
let manager = PluginManager::new(dir);
let codec: Box<dyn CompressionPort> =
    manager.create_compression("plugin-rle", "{}")?;
```

Compression plugins implement two JSON RPC operations:

| Operation | Args | Result |
|---|---|---|
| `compress` | `{"data":[u8...],"compression_type":i16}` | `{"data":[u8...]}` |
| `decompress` | `{"data":[u8...],"compression_type":i16}` | `{"data":[u8...]}` |

Reference plugin: `crates/plugin-rle` (`libdatacore_plugin_rle`, plugin name `rle`).

- Simple RLE codec: runs of 4+ identical bytes become `00 01 <byte> <len_u16le>`; literal zero bytes are escaped as `00 00`.
- Rejects truncated/malformed compressed streams and unknown markers.
- Kind mismatch (for example loading the RLE library through `create_storage` or `create_user_store`) fails with an explicit error.

### Auth/user-store plugins (`kind = "auth"`)

The host exposes:

```rust
let users: Box<dyn UserStore> =
    manager.create_user_store("plugin-auth", "{}")?;
```

Operations map 1:1 to `UserStore`:

`get_user`, `create_user`, `update_password`, `delete_user`, `list_users`, `validate_password`, `get_scram_credentials`, `store_scram_credentials`.

Reference plugin: `crates/plugin-auth` (`libdatacore_plugin_auth`, plugin name `auth`).

- In-memory dynamic user store with SHA-256 salted password hashes (`salt:sha256(salt + ":" + password)`).
- User records carry SASL mechanism string and timestamps; list is sorted by username.
- SCRAM credentials store salt/iterations/stored_key/server_key byte arrays.
- Duplicate users, empty usernames, missing users/credentials, and missing SCRAM credentials return explicit errors.

### File-backed storage plugin (`kind = "storage"`)

Reference plugin: `crates/plugin-file` (`libdatacore_plugin_file`, plugin name `file`).

- Same topic/record/offset operation surface as the memory storage plugin.
- Persists state to `<data_dir>/plugin_file_state.json` after every mutating operation.
- `data_dir` resolution order:
  1. `data_dir` field of the plugin create config JSON (passed by host from `DATACORE_PLUGIN_DATA_DIR`)
  2. `DATACORE_PLUGIN_DATA_DIR` environment variable inside the plugin process
  3. `./datacore-plugin-data`
- `get_storage_capability` reports `name = "plugin-file"` and `is_persistent = true`.
- Host broker config can use it via:

```toml
[storage]
engine = "plugin:/absolute/path/to/libdatacore_plugin_file.dylib"
```

or `engine = "plugin"` with `DATACORE_PLUGIN_PATH` set, plus optionally `DATACORE_PLUGIN_DATA_DIR=/var/lib/datacore/plugin-file`.

### Limits / notes

- All plugin adapters use JSON byte arrays for binary data, so throughput is lower than in-process storage/compression paths; use native engines for maximum performance.
- Storage plugins loaded through the broker are still bridged through domain `Record` conversion in `StoragePortBridge`; compressed producer batches are not preserved verbatim on that bridge path.
- All three reference plugins are built as `cdylib` workspace members; `cargo build --workspace` produces `libdatacore_plugin_{memory,file,rle,auth}` under `target/debug/`.
