# duck-fsimage
duckDB (v2.0.1 API) extension to parse the hdfs fsimage in namenodes

> A **DuckDB loadable extension** written in Rust: it parses a Hadoop HDFS `fsimage` image file into three tables that are directly queryable via SQL.

After loading the extension, run the following in DuckDB:

![duck-fsimage.png](img/usage.png)

```sql
SELECT parse_fsimg('/path/to/fsimage_0000000000000012345', 'hdfs');
ATTACH 'hdfs.duckdb' AS fsimg;
SELECT * FROM fsimg.fsimg_file LIMIT 3; -- files 
SELECT * FROM fsimg.fsimg_dir LIMIT 3;  -- directories
SELECT * FROM fsimg.fsimg_blk LIMIT 3;  -- blocks
```

This creates a new database file named `hdfs.duckdb` in the current working directory, containing three tables:

| Table Name | Content |
|---|---|
| `fsimg_file` | Inode metadata for each file (path, owner, permissions, replication factor, block count, size, etc.) |
| `fsimg_dir` | Metadata for each directory (path, owner, quota, child-directory / child-file counters) |
| `fsimg_blk` | Information for all HDFS blocks (`block_id`, `gen_stamp`, size, owning-file inode and path, block sequence index) |

Afterwards, `ATTACH 'hdfs.duckdb' AS hdfs;` lets you run arbitrary SQL analytics against these three tables.

---

## 1. Feature Highlights

- **Pure Rust implementation**: No dependency on pre-built `libduckdb` artifacts and no protobuf code generation. Hand-written proto2 wire-format decoding plus streaming decompression.
- **DuckDB v2 C API extension**: Built on the `duckdb-neo` loadable-extension v2 mechanism, producing a `.duckdb_extension` artifact that works immediately with `LOAD`.
- **End-to-end database creation**: Inside `parse_fsimg`, a fresh, independent on-disk DuckDB database is created via `Environment::new()` → `open(OnDisk)`, and the three tables are populated. Incomplete intermediate artifacts are automatically cleaned up on failure.
- **Compressed segment support**: Reads `FileSummary.codec`. `DefaultCodec` / `DeflateCodec` / `ZlibCodec` are decoded with zlib, and `GzipCodec` with gzip.
- **Path reconstruction**: BFS traversal from the root inode (`id = 16385`) over the directory tree to reconstruct the full HDFS path and parent inode id of every inode.
- **Permission bit decoding**: The 64-bit packed `permission` field in fsimage is split into mode / group / owner and rendered both as human-readable `rwxr-xr-x` and as an octal string.
- **Batch writes**: One `INSERT ... VALUES` statement is assembled per 1000 rows to reduce per-statement overhead.

---

## 2. Directory Layout

```
fsimg_plugin/
├── Cargo.toml              # Workspace root + main crate dependencies (duckdb-neo, flate2)
├── README.markdown         # This document
├── .gitignore              # Ignores /target, /build
├── src/
│   ├── lib.rs              # Extension entry point: function registration, module declarations
│   ├── function.rs         # parse_fsimg scalar function: argument validation, parsing, database creation, result return
│   ├── fsimage.rs          # Core logic: parse the fsimage binary → row data for the three tables
│   ├── proto.rs            # Hand-rolled proto2 wire-format decoding primitives (Reader)
│   └── db.rs               # Creates the database file, DDL table definitions, batch insertion, CHECKPOINT
├── xtask/                  # Packaging utility: appends footer metadata to turn the DLL into a .duckdb_extension
│   ├── Cargo.toml
│   └── src/main.rs
└── tests/
    └── fsimage_parse.rs    # Unit tests for synthetic fsimage parsing; generates test fixtures
```

---

## 3. System Architecture and Data Flow

### 3.1 Overall Call Chain

```mermaid
flowchart TD
    A["DuckDB Process<br/>(allow_unsigned_extensions=true)"] -->|LOAD| B["fsimg_plugin.duckdb_extension"]
    B -->|entrypoint| C["function::register"]
    C -->|register parse_fsimg function| A
    A --> D["function::run<br/>parse_fsimg(path, db_name)"]
    D -->|1. parse fsimage| E["fsimage::parse_fsimage"]
    D -->|2. create database & write data| F["db::write_database"]
    E -->|parsed fsimage data| F
    F -->|generate & persist| G["db_name.duckdb<br/>fsimg_file / fsimg_dir / fsimg_blk"]
    A -->|ATTACH to mount| G
```

### 3.2 FsImage File Layout and Parsing Workflow

On-disk layout as defined by Hadoop `FsImageProto.proto`:

```text
FILE    := MAGIC  SECTION*  <FileSummary>  FileSummaryLength(4-byte big-endian)
MAGIC   := 'HDFSIMG1'                                   (8 bytes)
SECTION := A delimited protobuf message, possibly compressed with a codec
```

Parsing steps inside `fsimage.rs` (`parse_fsimage`):

1. **Validate the magic number**: The file must start with `HDFSIMG1`. Legacy non-protobuf fsimage formats will error out.
2. **Read FileSummary**: Read the trailing 4-byte big-endian length value, seek backwards to locate the summary payload, and decode it as a delimited protobuf message to retrieve `ondisk_version`, `layout_version`, `codec`, plus each section's `name / offset / length`.
3. **Sort sections by offset and perform boundary validation** to avoid out-of-bounds access.
4. **Read each section sequentially**, applying decompression streams as indicated by `codec`:
   - `NS_INFO` → namespace metadata (`namespace_id`, `transaction_id`).
   - `STRING_TABLE` → sequence-number mappings for usernames and group names (including `maskBits` fallback lookup).
   - `INODE` / `INODE_SUB` → all inode records (files, directories, symbolic links).
   - `INODE_REFERENCE` → target and local names for reference-type inodes.
   - `INODE_DIR` / `INODE_DIR_SUB` → directory entries (packed varint-encoded child references).
5. **`build_rows` assembles the output rows**:
   - BFS from the root inode (`16385`) to reconstruct each inode's `path` and `parent_id`.
   - Compute per-directory counters for `child_dir_count` / `child_file_count`.
   - Orphaned inodes (snapshot-private nodes unreachable from the directory tree) are marked as `unlinked`; their `path` falls back to the bare `name`.
   - Symbolic-link inodes are counted but not persisted into the tables.
   - File rows are sorted by `path` before writing. Block rows include `file_index` obtained via `block_path()` / `block_inode()` reverse lookup to resolve their owning file.

### 3.3 Database Creation and Table Writing (`db.rs`)

```mermaid
flowchart TD
    A["db::write_database(db_arg, image)"] --> B["resolve_database_path:<br />bare name → name.duckdb; path-qualified / .duckdb/.db suffix → use the path verbatim"]
    B --> C{"Target file exists?"}
    C -->|Yes| X["Error: file already exists; overwriting is not allowed"]
    C -->|No| D["Environment::new()<br />open(StorageLocation::OnDisk)"]
    D --> E["connect()<br />Execute CREATE TABLE statements for the three tables"]
    E --> F["Batch INSERT<br />(1000 rows per statement)"]
    F --> G["CHECKPOINT to flush durable storage"]
    G -->|Success| H["Return Summary{db_file, row count per table}"]
    G -->|Failure| Y["Drop connection → delete the partial output file → propagate the error"]
```

- If any intermediate step fails, the open connection is released and the partial database file is deleted, preventing leftover incomplete artifacts.
- Batch inserts use `INSERT INTO t VALUES (...),(...),…`. Single quotes inside string literals are escaped (`'` → `''`). SQL `NULL` is emitted for null-valued fields. Timestamps are rendered with `epoch_ms(…)`.

---

## 4. Module-by-Module Explanation

### `src/lib.rs` — Extension Entry Point

```rust
#[duckdb_neo::duckdb_entrypoint_c_api_v2(
    extension_name = "fsimg_plugin",
    api_version = "v2.0.1"
)]
pub fn entrypoint(extension: &Extension) -> Result<()> {
    function::register(extension)
}
```

- The `api_version` literal **must include the leading `v` prefix** (`"v2.0.1"`). This is a hard requirement enforced by the `duckdb-neo` macro for the v2 C API, and it must match `DEFAULT_DUCKDB_VERSION` in the xtask footer metadata.
- Crate type configuration `crate-type = ["rlib", "cdylib"]`: `rlib` enables integration tests against the parser library; `cdylib` produces the loadable shared object / DLL artifact (`fsimg_plugin.dll` on Windows).

### `src/function.rs` — Scalar Function `parse_fsimg`

- **Signature**: `parse_fsimg(path VARCHAR, db_name VARCHAR) -> VARCHAR`.
- Registered under the `fsimg` namespace, visible in output from `duckdb_functions()`.
- Runtime semantics:
  - If either input argument is NULL → return `Error::invalid_input`.
  - Invoke `fsimage::parse_fsimage` for parsing and `db::write_database` for database materialization. String-typed errors from both layers map to `Error::api_error`.
  - Returns a human-readable status string such as:
    `created database 'hdfs.duckdb': fsimg_file=1234 rows, fsimg_dir=56 rows, fsimg_blk=7890 rows`.

### `src/fsimage.rs` — FsImage Parser

- Public API: `pub fn parse_fsimage(path: &Path) -> Result<FsImage, ParseError>`.
- Row struct definitions: `FileRow`, `DirRow`, `BlockRow`. Their fields correspond exactly to the output table columns described later.
- `permission` bit-field decoding (`decode_permission`):
  - bits `0..16` → mode bits; bits `16..40` → group sequence id; bits `40..64` → user sequence id.
- Helper `permission_text(mode)` produces the `rwxr-xr-x`-style string; `mode_text(mode)` outputs the octal permission string.

### `src/proto.rs` — proto2 Wire-Format Decoding Primitives

A lightweight `Reader` with zero external protobuf crate dependency. Implements:
`read_varint / read_tag / read_u32 / read_u64 / read_bool / read_fixed64 / read_bytes / read_string / read_packed_varints / skip`.
Supports wire types 0/1/2/5.

### `src/db.rs` — Database Creation and Persistence

- DDL SQL constants: `CREATE_FILE_TABLE` / `CREATE_DIR_TABLE` / `CREATE_BLOCK_TABLE`, defining the schema of the three output tables.
- Constant `BATCH_ROWS = 1000`, the batch-insert batching threshold.

### `xtask/` — Packaging Tool

Copies the compiled shared-library artifact into `build/<profile>/fsimg_plugin.duckdb_extension`, appending the DuckDB-required metadata footer. The footer layout matches the reference implementation `append_extension_metadata.py` from `duckdb/extension-ci-tools`:

- Footer prefix bytes: `0,147,4,16,"duckdb_signature",128,4`, followed by eight 32-byte fields in reverse order: (empty, empty, empty, ABI, extension-version, duckdb-version, platform, `"4"`), plus a 256-byte reserved signature buffer.
- Hard-coded ABI identifier: `C_STRUCT_UNSTABLE`. Default target DuckDB version `v2.0.1`. Target platform is auto-detected: e.g. `windows_amd64` / `linux_amd64` / `osx_arm64`.

---

## 5. Output Table Schemas

### `fsimg_file` (file metadata, 20 columns)

| Column | Type | Description |
|---|---|---|
| `inode_id` | UBIGINT | Inode identifier |
| `path` | VARCHAR | Full HDFS path, e.g. `/data/a.log` |
| `name` | VARCHAR | Basename filename |
| `parent_id` | UBIGINT | Parent-directory inode id; NULL for root / unreachable nodes |
| `owner` | VARCHAR | Owner username |
| `group_name` | VARCHAR | Group name |
| `permission` | VARCHAR | Human-readable permission string, e.g. `rwxr-xr-x` |
| `mode` | VARCHAR | Octal permission mode, e.g. `755` |
| `replication` | INTEGER | HDFS replication factor |
| `modification_time` | TIMESTAMP | Modification timestamp |
| `access_time` | TIMESTAMP | Access timestamp |
| `preferred_block_size` | UBIGINT | Preferred HDFS block size in bytes |
| `block_count` | BIGINT | Number of blocks composing this file |
| `file_size` | UBIGINT | Logical file size (sum of block byte lengths) |
| `storage_policy_id` | INTEGER | HDFS storage policy identifier |
| `block_type` | VARCHAR | `CONTIGUOUS` / `STRIPED` / `UNKNOWN` |
| `ec_policy_id` | INTEGER | Erasure-coding policy identifier |
| `under_construction` | BOOLEAN | True if the file is currently being written |
| `client_name` | VARCHAR | Client writer name (for files under construction) |
| `client_machine` | VARCHAR | Client host address (for files under construction) |

### `fsimg_dir` (directory metadata, 13 columns)

| Column | Type | Description |
|---|---|---|
| `inode_id` | UBIGINT | Directory inode id |
| `path` | VARCHAR | Full directory path |
| `name` | VARCHAR | Basename directory name |
| `parent_id` | UBIGINT | Parent-directory inode id |
| `owner` / `group_name` / `permission` / `mode` | VARCHAR | Same semantics as in the file table |
| `modification_time` | TIMESTAMP | Directory modification timestamp |
| `ns_quota` | BIGINT | Namespace quota; `-1` means unlimited |
| `ds_quota` | BIGINT | Disk-space quota; `-1` means unlimited |
| `child_dir_count` | BIGINT | Count of direct child directories |
| `child_file_count` | BIGINT | Count of direct child files |

### `fsimg_blk` (HDFS block metadata, 6 columns)

| Column | Type | Description |
|---|---|---|
| `block_id` | UBIGINT | HDFS block identifier |
| `gen_stamp` | UBIGINT | Block generation stamp |
| `num_bytes` | UBIGINT | Block byte size |
| `inode_id` | UBIGINT | Owning-file inode id |
| `path` | VARCHAR | Full path of the owning file |
| `block_index` | INTEGER | Zero-based block sequence index within its file |

---

## 6. Environment Prerequisites

| Component | Requirement |
|---|---|
| Rust toolchain | stable (validated with `1.100.1`), including `cargo` |
| C linker | On Windows: MSVC `link.exe` (Visual Studio 2022 Build Tools VC toolchain + Windows SDK) |
| DuckDB runtime | **v2.0.1**. The extension is built against the v2.0.1 ABI and only loads into matching runtime versions |
| Network | Access to the crates.io registry (the rsproxy mirror is recommended from mainland China) |

> Note: This artifact is a **loadable extension**. Under the selected feature flag, `duckdb-neo` consumes pre-generated C bindings; it **neither compiles nor links against `libduckdb`**. The build chain therefore only requires Rust plus a system linker. `clang` / `bindgen` are not required.

---

## 7. Build and Installation

### 7.1 Configure the crates mirror (optional, accelerates downloads in China)

Write the following into `~/.cargo/config.toml`:

```toml
[source.crates-io]
replace-with = "rsproxy"

[source.rsproxy]
registry = "sparse+https://rsproxy.cn/index/"
```

### 7.2 Compile the library

```bash
cd duck-fsimage
cargo build --lib --release
```

Output artifact: `target/release/fsimg_plugin.dll` (`xtask` is also built as part of the workspace build).

### 7.3 Package into a `.duckdb_extension`

```bash
cargo run -p xtask --release -- release
```

Output artifact: `build/release/fsimg_plugin.duckdb_extension`.

Optional CLI arguments (defined in `xtask/src/main.rs`):

```bash
cargo run -p xtask --release -- [debug|release] [--platform P] [--duckdb-version V] [--extension-version V]
```

### 7.4 Run unit tests

```bash
cargo test
```

Test coverage (`tests/fsimage_parse.rs`): synthesizes fsimage blobs that follow the Hadoop layout to validate file / directory / block parsing, parallel sub-sections, zlib-compressed sections, rejection of an invalid magic number, and rejection of truncated files. The test case `writes_sample_image_fixture` writes the fixture:

```text
target/test-fixtures/sample_fsimage
```

That fixture can be used directly for the end-to-end validation in section 8.

---

## 8. Usage

### 8.1 Load the extension

DuckDB must be allowed to load unsigned extensions (this extension is not signed).

**CLI mode**:

```bash
duckdb -unsigned
```

```sql
LOAD '/your/path/to/fsimg_plugin.duckdb_extension';
```

**Embedded-application mode**: Open the connection with `allow_unsigned_extensions: 'true'`, then issue `LOAD`.

Verify successful registration:

```sql
SELECT extension_name, loaded FROM duckdb_extensions() WHERE extension_name = 'fsimg_plugin';
```

### 8.2 Parse the fsimage and create a database

```sql
SELECT parse_fsimg('~/fsimage_0000000000000012345', 'hdfs');
```

Sample return value:

```text
created database 'hdfs.duckdb': fsimg_file=1234 rows, fsimg_dir=56 rows, fsimg_blk=7890 rows
```

`db_name` resolution rules (`db.rs::resolve_database_path`):

- Bare name (contains no `/` or `\`, and does not end in `.duckdb` / `.db`) → generates `<name>.duckdb`, e.g. `hdfs` → `hdfs.duckdb`, relative to the current working directory.
- Contains path separators or ends in `.duckdb` / `.db` → treated as a full file path.
- If the target file already exists → raises an error immediately; it is **never overwritten** (delete the file first or use another name).

### 8.3 Attach and query

```sql
ATTACH 'hdfs.duckdb' AS hdfs;

SELECT * FROM hdfs.fsimg_file ORDER BY file_size DESC LIMIT 10;
SELECT path, ns_quota, ds_quota, child_file_count FROM hdfs.fsimg_dir ORDER BY path;
SELECT block_id, num_bytes, path FROM hdfs.fsimg_blk WHERE num_bytes > 134217728;
```

Common analytical examples:

```sql
-- Total file size per directory
SELECT d.path, SUM(f.file_size) AS total_bytes
FROM hdfs.fsimg_dir d
LEFT JOIN hdfs.fsimg_file f ON f.path LIKE d.path || '/%'
GROUP BY d.path
ORDER BY total_bytes DESC;

-- Files currently under construction
SELECT path, client_name, client_machine FROM hdfs.fsimg_file WHERE under_construction;
```

---

## 9. Troubleshooting

| Symptom | Root cause / Remediation |
|---|---|
| `LOAD` reports extension-version mismatch / ABI incompatibility | The DuckDB runtime is not **v2.0.1**. This extension is built for v2.0.1 and the `C_STRUCT_UNSTABLE` ABI requires an exact version match. Upgrade or downgrade the DuckDB runtime to v2.0.1 and retry. |
| `LOAD` reports an unsigned extension | The connection must be opened with `allow_unsigned_extensions: 'true'` (CLI: add `-unsigned`). |
| `parse_fsimg` reports `not a protobuf HDFS fsimage ... "HDFSIMG1" magic` | The file is a legacy (pre-protobuf) fsimage, or not an fsimage at all. Only the `HDFSIMG1` layout is supported. |
| `parse_fsimg` reports `unsupported fsimage compression codec` | Only uncompressed, Deflate/Zlib and Gzip are supported; other codecs (e.g. Snappy, LZO) are not implemented. |
| `parse_fsimg` reports `database file '...' already exists` | The target database file already exists; delete it or use a different `db_name`. |
| `cargo` command not found on Windows | Apply the temporary PATH fix in 7.3, or re-run `rustup default stable` to restore the proxy. |
| `cargo build` reports `linker link.exe not found` | MSVC Build Tools are not installed; install them as described in 7.1. |

---

## 10. Limitations and Notes

- Only fsimage files in the **protobuf layout** (`HDFSIMG1` magic) are supported; earlier Hadoop binary layouts are not. refs: https://issues.apache.org/jira/secure/attachment/12626179/HDFS-5698-design.pdf 
- Symbolic-link inodes are only counted in the `symlinks` counter and are not written into the three tables.
- Snapshot-private and other unreachable inodes still produce rows, but their `path` degrades to `name`, and they are counted in the `unlinked` counter (internal parser diagnostics only, not exposed in the return value).
- The extension name is fixed as `fsimg_plugin`; the extension version in the footer is taken from `Cargo.toml`'s `version` (currently `0.1.0`).

---

## 11. Version

- Extension version: `0.1.0` (see `Cargo.toml`)
- Target DuckDB: `v2.0.1`