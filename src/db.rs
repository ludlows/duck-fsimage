//! Writes the parsed fsimage into a fresh DuckDB database file.

use std::path::{Path, PathBuf};

use duckdb_neo::{
    Parameters,
    connection::Connection,
    environment::{Environment, StorageLocation},
};

use crate::fsimage::{FileRow, FsImage, mode_text, permission_text};

/// Rows per `INSERT` statement when filling the tables.
const BATCH_ROWS: usize = 1000;

const CREATE_FILE_TABLE: &str = "
CREATE TABLE fsimg_file (
    inode_id             UBIGINT,
    path                 VARCHAR,
    name                 VARCHAR,
    parent_id            UBIGINT,
    owner                VARCHAR,
    group_name           VARCHAR,
    permission           VARCHAR,
    mode                 VARCHAR,
    replication          INTEGER,
    modification_time    TIMESTAMP,
    access_time          TIMESTAMP,
    preferred_block_size UBIGINT,
    block_count          BIGINT,
    file_size            UBIGINT,
    storage_policy_id    INTEGER,
    block_type           VARCHAR,
    ec_policy_id         INTEGER,
    under_construction   BOOLEAN,
    client_name          VARCHAR,
    client_machine       VARCHAR
)";

const CREATE_DIR_TABLE: &str = "
CREATE TABLE fsimg_dir (
    inode_id          UBIGINT,
    path              VARCHAR,
    name              VARCHAR,
    parent_id         UBIGINT,
    owner             VARCHAR,
    group_name        VARCHAR,
    permission        VARCHAR,
    mode              VARCHAR,
    modification_time TIMESTAMP,
    ns_quota          BIGINT,
    ds_quota          BIGINT,
    child_dir_count   BIGINT,
    child_file_count  BIGINT
)";

const CREATE_BLOCK_TABLE: &str = "
CREATE TABLE fsimg_blk (
    block_id    UBIGINT,
    gen_stamp   UBIGINT,
    num_bytes   UBIGINT,
    inode_id    UBIGINT,
    path        VARCHAR,
    block_index INTEGER
)";

/// What `parse_fsimg` created, reported back to the caller.
pub struct Summary {
    pub db_file: PathBuf,
    pub file_rows: u64,
    pub dir_rows: u64,
    pub block_rows: u64,
}

/// Create a new DuckDB database at `db_arg` (a name or a path) and fill it with
/// the three fsimage tables.
pub fn write_database(db_arg: &str, image: &FsImage) -> Result<Summary, String> {
    let db_file = resolve_database_path(db_arg)?;
    if db_file.exists() {
        return Err(format!(
            "database file '{}' already exists; remove it or pick another name",
            db_file.display()
        ));
    }

    let environment = Environment::new()
        .map_err(|error| format!("could not initialise a DuckDB environment: {error}"))?;
    let location = StorageLocation::OnDisk(db_file.to_string_lossy().into_owned());
    let instance = environment
        .open(location)
        .map_err(|error| format!("could not create database '{}': {error}", db_file.display()))?;
    let connection = instance
        .connect()
        .map_err(|error| format!("could not connect to '{}': {error}", db_file.display()))?;

    match fill(&connection, image) {
        Ok(summary) => {
            if let Err(error) = connection.execute("CHECKPOINT", Parameters::None) {
                drop(connection);
                drop(instance);
                drop(environment);
                let _ = std::fs::remove_file(&db_file);
                return Err(format!(
                    "could not flush database '{}': {error}",
                    db_file.display()
                ));
            }
            drop(connection);
            drop(instance);
            drop(environment);
            Ok(Summary {
                db_file,
                ..summary
            })
        }
        Err(error) => {
            // Do not leave a half-written database behind.
            drop(connection);
            drop(instance);
            drop(environment);
            let _ = std::fs::remove_file(&db_file);
            Err(error)
        }
    }
}

fn fill(connection: &Connection, image: &FsImage) -> Result<Summary, String> {
    for ddl in [CREATE_FILE_TABLE, CREATE_DIR_TABLE, CREATE_BLOCK_TABLE] {
        connection
            .execute(ddl, Parameters::None)
            .map_err(|error| format!("could not create the output tables: {error}"))?;
    }

    let file_rows = insert_rows(
        connection,
        "fsimg_file",
        image.files.iter().map(file_values),
    )?;
    let dir_rows = insert_rows(connection, "fsimg_dir", image.dirs.iter().map(dir_values))?;
    let block_rows = insert_rows(
        connection,
        "fsimg_blk",
        image.blocks.iter().map(|block| {
            block_values(
                block.block_id,
                block.gen_stamp,
                block.num_bytes,
                image.block_inode(block),
                image.block_path(block),
                block.block_index,
            )
        }),
    )?;

    Ok(Summary {
        db_file: PathBuf::new(),
        file_rows,
        dir_rows,
        block_rows,
    })
}

fn insert_rows(
    connection: &Connection,
    table: &str,
    rows: impl Iterator<Item = String>,
) -> Result<u64, String> {
    let mut rows = rows;
    let mut inserted = 0u64;
    loop {
        let batch: Vec<String> = rows.by_ref().take(BATCH_ROWS).collect();
        if batch.is_empty() {
            break;
        }
        let sql = format!("INSERT INTO {table} VALUES {}", batch.join(","));
        connection
            .execute(sql.as_str(), Parameters::None)
            .map_err(|error| format!("could not insert into {table}: {error}"))?;
        inserted += batch.len() as u64;
    }
    Ok(inserted)
}

/// `db_arg` is either a bare database name (`data` becomes `data.duckdb`) or a
/// path to a database file.
fn resolve_database_path(db_arg: &str) -> Result<PathBuf, String> {
    let trimmed = db_arg.trim();
    if trimmed.is_empty() {
        return Err("the database name must not be empty".to_owned());
    }
    let lowered = trimmed.to_ascii_lowercase();
    let looks_like_path = trimmed.contains('/')
        || trimmed.contains('\\')
        || lowered.ends_with(".duckdb")
        || lowered.ends_with(".db");
    let path = if looks_like_path {
        PathBuf::from(trimmed)
    } else {
        Path::new(&format!("{trimmed}.duckdb")).to_path_buf()
    };
    if path.file_name().is_none() {
        return Err(format!("'{db_arg}' does not name a database file"));
    }
    Ok(path)
}

fn file_values(row: &FileRow) -> String {
    format!(
        "({},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{})",
        row.inode_id,
        sql_text(Some(&row.path)),
        sql_text(Some(&row.name)),
        sql_opt_u64(row.parent_id),
        sql_opt_text(row.owner.as_deref()),
        sql_opt_text(row.group.as_deref()),
        sql_text(Some(&permission_text(row.mode))),
        sql_text(Some(&mode_text(row.mode))),
        row.replication,
        sql_timestamp(row.modification_time),
        sql_timestamp(row.access_time),
        row.preferred_block_size,
        row.block_count,
        row.file_size,
        row.storage_policy_id,
        sql_text(Some(block_type_text(row.block_type))),
        row.ec_policy_id,
        row.under_construction,
        sql_opt_text(row.client_name.as_deref()),
        sql_opt_text(row.client_machine.as_deref())
    )
}

fn dir_values(row: &crate::fsimage::DirRow) -> String {
    format!(
        "({},{},{},{},{},{},{},{},{},{},{},{},{})",
        row.inode_id,
        sql_text(Some(&row.path)),
        sql_text(Some(&row.name)),
        sql_opt_u64(row.parent_id),
        sql_opt_text(row.owner.as_deref()),
        sql_opt_text(row.group.as_deref()),
        sql_text(Some(&permission_text(row.mode))),
        sql_text(Some(&mode_text(row.mode))),
        sql_timestamp(row.modification_time),
        row.ns_quota,
        row.ds_quota,
        row.child_dir_count,
        row.child_file_count
    )
}

fn block_values(
    block_id: u64,
    gen_stamp: u64,
    num_bytes: u64,
    inode_id: u64,
    path: &str,
    block_index: u32,
) -> String {
    format!(
        "({},{},{},{},{},{})",
        block_id,
        gen_stamp,
        num_bytes,
        inode_id,
        sql_text(Some(path)),
        block_index
    )
}

fn block_type_text(block_type: u32) -> &'static str {
    match block_type {
        0 => "CONTIGUOUS",
        1 => "STRIPED",
        _ => "UNKNOWN",
    }
}

fn sql_text(value: Option<&str>) -> String {
    match value {
        Some(value) => format!("'{}'", value.replace('\'', "''")),
        None => "NULL".to_owned(),
    }
}

fn sql_opt_text(value: Option<&str>) -> String {
    sql_text(value)
}

fn sql_opt_u64(value: Option<u64>) -> String {
    match value {
        Some(value) => value.to_string(),
        None => "NULL".to_owned(),
    }
}

fn sql_timestamp(millis: u64) -> String {
    format!("epoch_ms({})", millis as i64)
}
