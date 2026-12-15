//! A DuckDB extension that turns a Hadoop HDFS `fsimage` file into SQL tables.
//!
//! ```sql
//! LOAD 'fsimg_plugin.duckdb_extension';
//! SELECT parse_fsimg('/path/to/fsimage_0000000000000012345', 'hdfs');
//! ATTACH 'hdfs.duckdb' AS hdfs;
//! SELECT * FROM hdfs.fsimg_file;
//! ```

mod db;
pub mod fsimage;
mod function;
mod proto;

use duckdb_neo::{Result, extension::Extension};

#[duckdb_neo::duckdb_entrypoint_c_api_v2(extension_name = "fsimg_plugin", api_version = "v2.0.1")]
pub fn entrypoint(extension: &Extension) -> Result<()> {
    function::register(extension)
}
