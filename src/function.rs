//! The `parse_fsimg(path, db_name)` scalar function.

use duckdb_neo::{
    DuckDBType, Result,
    connection::Context,
    data_chunk::VectorCollection,
    error::Error,
    extension::Extension,
    scalar::MicroScalar,
    signature::{FunctionDocumentationBuilder, FunctionParameter, SignatureBuilder},
    vector::Vector,
};

/// Category under which the function is listed in `duckdb_functions()`.
pub const CATEGORY: &str = "fsimg";

pub fn register(extension: &Extension) -> Result<()> {
    let signature = SignatureBuilder::new()
        .param(FunctionParameter::new::<String>("path"))
        .param(FunctionParameter::new::<String>("db_name"))
        .return_type(String::logical_type(extension)?)
        .documentation(
            FunctionDocumentationBuilder::new()
                .description(
                    "Parse a Hadoop HDFS fsimage file and create a new DuckDB database \
                     `db_name` holding the tables fsimg_file, fsimg_dir and fsimg_blk",
                )
                .add_example(
                    "Parse an fsimage into a new database",
                    "SELECT parse_fsimg('/data/fsimage_0000000000000012345', 'hdfs')",
                )
                .add_category(CATEGORY),
        );

    MicroScalar::with_signature("parse_fsimg", signature, run).register(extension)
}

fn run(
    _context: &Context,
    input: &mut VectorCollection,
    mut output: Vector<'_, String>,
) -> Result<()> {
    let paths = collect_strings(input, 0)?;
    let names = collect_strings(input, 1)?;

    let mut writer = output.writer()?;
    for (index, (path, db_name)) in paths.iter().zip(names.iter()).enumerate() {
        let (path, db_name) = match (path, db_name) {
            (Some(path), Some(db_name)) if !path.is_empty() && !db_name.is_empty() => (path, db_name),
            _ => {
                return Err(Error::invalid_input(
                    "parse_fsimg requires a non-empty fsimg path and database name",
                ));
            }
        };
        let message = parse_and_store(path, db_name).map_err(Error::api_error)?;
        writer.set(index, &message)?;
    }
    Ok(())
}

fn collect_strings(input: &mut VectorCollection, column: usize) -> Result<Vec<Option<String>>> {
    let vector = input.get_vector_at::<String>(column)?;
    let reader = vector.reader()?;
    Ok(reader.iter().map(|value| value.map(str::to_string)).collect())
}

fn parse_and_store(path: &str, db_name: &str) -> std::result::Result<String, String> {
    let image_path = std::path::Path::new(path);
    let image = crate::fsimage::parse_fsimage(image_path)
        .map_err(|error| format!("could not parse '{}': {error}", image_path.display()))?;
    let summary = crate::db::write_database(db_name, &image)?;
    Ok(format!(
        "created database '{}': fsimg_file={} rows, fsimg_dir={} rows, fsimg_blk={} rows",
        summary.db_file.display(),
        summary.file_rows,
        summary.dir_rows,
        summary.block_rows
    ))
}
