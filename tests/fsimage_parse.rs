//! Tests for the fsimage decoder, driven by synthetic images that follow the
//! layout documented in Hadoop's `FsImageProto.proto`.

use std::fs;
use std::path::PathBuf;

use fsimg_plugin::fsimage::{parse_fsimage, permission_text};

// ---------------------------------------------------------------------------
// protobuf encoding helpers
// ---------------------------------------------------------------------------

fn varint(mut value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return out;
        }
        out.push(byte | 0x80);
    }
}

fn tag(field: u32, wire: u8) -> Vec<u8> {
    varint((u64::from(field) << 3) | u64::from(wire))
}

fn field_varint(field: u32, value: u64) -> Vec<u8> {
    let mut out = tag(field, 0);
    out.extend(varint(value));
    out
}

fn field_fixed64(field: u32, value: u64) -> Vec<u8> {
    let mut out = tag(field, 1);
    out.extend_from_slice(&value.to_le_bytes());
    out
}

fn field_bytes(field: u32, value: &[u8]) -> Vec<u8> {
    let mut out = tag(field, 2);
    out.extend(varint(value.len() as u64));
    out.extend_from_slice(value);
    out
}

fn field_str(field: u32, value: &str) -> Vec<u8> {
    field_bytes(field, value.as_bytes())
}

fn delimited(message: &[u8]) -> Vec<u8> {
    let mut out = varint(message.len() as u64);
    out.extend_from_slice(message);
    out
}

fn packed(values: &[u64]) -> Vec<u8> {
    let mut out = Vec::new();
    for value in values {
        out.extend(varint(*value));
    }
    out
}

fn permission_value(user: u32, group: u32, mode: u16) -> u64 {
    (u64::from(user) << 40) | (u64::from(group) << 16) | u64::from(mode)
}

// ---------------------------------------------------------------------------
// fsimage section builders
// ---------------------------------------------------------------------------

fn ns_info_section() -> Vec<u8> {
    let mut message = Vec::new();
    message.extend(field_varint(1, 987)); // namespaceId
    message.extend(field_varint(6, 42)); // transactionId
    delimited(&message)
}

fn inode_header(num_inodes: u64) -> Vec<u8> {
    let mut message = Vec::new();
    message.extend(field_varint(1, 20_000)); // lastInodeId
    message.extend(field_varint(2, num_inodes));
    delimited(&message)
}

fn inode_directory(id: u64, name: &str, mode: u16, mtime: u64, quota: (i64, i64)) -> Vec<u8> {
    let mut directory = Vec::new();
    directory.extend(field_varint(1, mtime));
    directory.extend(field_varint(2, quota.0 as u64));
    directory.extend(field_varint(3, quota.1 as u64));
    directory.extend(field_fixed64(4, permission_value(1, 2, mode)));

    let mut inode = Vec::new();
    inode.extend(field_varint(1, 2)); // INode.Type.DIRECTORY
    inode.extend(field_varint(2, id));
    inode.extend(field_str(3, name));
    inode.extend(field_bytes(5, &directory));
    inode
}

fn inode_file(
    id: u64,
    name: &str,
    mode: u16,
    replication: u32,
    preferred_block_size: u64,
    blocks: &[(u64, u64, u64)],
) -> Vec<u8> {
    let mut file = Vec::new();
    file.extend(field_varint(1, u64::from(replication)));
    file.extend(field_varint(2, 1_700_000_000_000)); // modificationTime
    file.extend(field_varint(3, 1_700_000_100_000)); // accessTime
    file.extend(field_varint(4, preferred_block_size));
    file.extend(field_fixed64(5, permission_value(1, 2, mode)));
    for (block_id, gen_stamp, num_bytes) in blocks {
        let mut block = Vec::new();
        block.extend(field_varint(1, *block_id));
        block.extend(field_varint(2, *gen_stamp));
        block.extend(field_varint(3, *num_bytes));
        file.extend(field_bytes(6, &block));
    }
    file.extend(field_varint(10, 7)); // storagePolicyID
    file.extend(field_varint(11, 0)); // BlockTypeProto.CONTIGUOUS

    let mut inode = Vec::new();
    inode.extend(field_varint(1, 1)); // INode.Type.FILE
    inode.extend(field_varint(2, id));
    inode.extend(field_str(3, name));
    inode.extend(field_bytes(4, &file));
    inode
}

fn inode_symlink(id: u64, name: &str, target: &str) -> Vec<u8> {
    let mut symlink = Vec::new();
    symlink.extend(field_fixed64(1, permission_value(1, 2, 0o777)));
    symlink.extend(field_str(2, target));
    symlink.extend(field_varint(3, 1_700_000_000_000));

    let mut inode = Vec::new();
    inode.extend(field_varint(1, 3)); // INode.Type.SYMLINK
    inode.extend(field_varint(2, id));
    inode.extend(field_str(3, name));
    inode.extend(field_bytes(6, &symlink));
    inode
}

fn dir_entry(parent: u64, children: &[u64]) -> Vec<u8> {
    let mut message = Vec::new();
    message.extend(field_varint(1, parent));
    message.extend(field_bytes(2, &packed(children)));
    delimited(&message)
}

fn string_table(entries: &[(u32, &str)]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut header = Vec::new();
    header.extend(field_varint(1, entries.len() as u64));
    header.extend(field_varint(2, 0)); // maskBits
    out.extend(delimited(&header));
    for (id, text) in entries {
        let mut entry = Vec::new();
        entry.extend(field_varint(1, u64::from(*id)));
        entry.extend(field_str(2, text));
        out.extend(delimited(&entry));
    }
    out
}

// ---------------------------------------------------------------------------
// image assembly
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Image {
    sections: Vec<(String, Vec<u8>)>,
}

impl Image {
    fn section(mut self, name: &str, payload: Vec<u8>) -> Self {
        self.sections.push((name.to_owned(), payload));
        self
    }

    fn build(&self, compress: bool) -> Vec<u8> {
        let mut out = fsimg_plugin::fsimage::MAGIC.to_vec();
        let mut index = Vec::new();
        for (name, payload) in &self.sections {
            let offset = out.len() as u64;
            let data = if compress {
                zlib_compress(payload)
            } else {
                payload.clone()
            };
            out.extend_from_slice(&data);
            index.push((name.clone(), offset, data.len() as u64));
        }

        let mut summary = Vec::new();
        summary.extend(field_varint(1, 1)); // ondiskVersion
        summary.extend(field_varint(2, (-63i64) as u64)); // layoutVersion
        if compress {
            summary.extend(field_str(3, "org.apache.hadoop.io.compress.DefaultCodec"));
        }
        for (name, offset, length) in index {
            let mut section = Vec::new();
            section.extend(field_str(1, &name));
            section.extend(field_varint(2, length));
            section.extend(field_varint(3, offset));
            summary.extend(field_bytes(4, &section));
        }
        // Hadoop writes the summary as a delimited message and stores the byte
        // length of that region in a trailing 4-byte big-endian field.
        let summary_bytes = delimited(&summary);
        out.extend_from_slice(&summary_bytes);
        out.extend_from_slice(&(summary_bytes.len() as i32).to_be_bytes());
        out
    }
}

fn zlib_compress(payload: &[u8]) -> Vec<u8> {
    use flate2::Compression;
    use flate2::write::ZlibEncoder;
    use std::io::Write;

    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(payload).expect("compress section");
    encoder.finish().expect("finish section")
}

/// A small namespace:
///
/// ```text
/// /              16385
/// /data          16386  (nsQuota 1000)
/// /data/a.log    16387  2 blocks
/// /data/b.bin    16388  1 block
/// /data/link     16390  symlink
/// /tmp           16389
/// ```
fn sample_image(parallel_sub_sections: bool) -> Vec<u8> {
    let mut inode_section = inode_header(6);
    let mut inode_sub_section = Vec::new();
    let mut inodes = Vec::new();
    inodes.extend(delimited(&inode_directory(16385, "", 0o755, 1, (1000, -1))));
    inodes.extend(delimited(&inode_directory(16386, "data", 0o750, 2, (1000, -1))));
    inodes.extend(delimited(&inode_file(
        16387,
        "a.log",
        0o644,
        3,
        134_217_728,
        &[(111, 1, 128), (222, 2, 64)],
    )));
    inodes.extend(delimited(&inode_file(
        16388,
        "b.bin",
        0o600,
        2,
        67_108_864,
        &[(333, 3, 512)],
    )));
    inodes.extend(delimited(&inode_directory(16389, "tmp", 0o777, 3, (-1, -1))));
    inodes.extend(delimited(&inode_symlink(16390, "link", "/data/a.log")));

    let mut dir_section = Vec::new();
    dir_section.extend(dir_entry(16385, &[16386, 16389]));
    dir_section.extend(dir_entry(16386, &[16387, 16388, 16390]));

    let mut image = Image::default()
        .section("NS_INFO", ns_info_section())
        .section(
            "STRING_TABLE",
            string_table(&[(1, "hdfs"), (2, "supergroup")]),
        );

    if parallel_sub_sections {
        inode_sub_section.extend(inodes);
        image = image
            .section("INODE", inode_section)
            .section("INODE_SUB", inode_sub_section)
            .section("INODE_DIR", Vec::new())
            .section("INODE_DIR_SUB", dir_section);
    } else {
        inode_section.extend(inodes);
        image = image.section("INODE", inode_section).section("INODE_DIR", dir_section);
    }
    image.build(false)
}

fn sample_image_compressed() -> Vec<u8> {
    let mut inode_section = inode_header(2);
    inode_section.extend(delimited(&inode_directory(16385, "", 0o755, 1, (1000, -1))));
    inode_section.extend(delimited(&inode_file(
        16387,
        "only.dat",
        0o644,
        1,
        1024,
        &[(9, 8, 7)],
    )));
    let mut dir_section = Vec::new();
    dir_section.extend(dir_entry(16385, &[16387]));

    Image::default()
        .section("NS_INFO", ns_info_section())
        .section("STRING_TABLE", string_table(&[(1, "hdfs"), (2, "supergroup")]))
        .section("INODE", inode_section)
        .section("INODE_DIR", dir_section)
        .build(true)
}

fn write_temp(name: &str, bytes: &[u8]) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "fsimg_plugin_{name}_{}.img",
        std::process::id()
    ));
    fs::write(&path, bytes).expect("write test image");
    path
}

// ---------------------------------------------------------------------------
// tests
// ---------------------------------------------------------------------------

#[test]
fn parses_files_directories_and_blocks() {
    let path = write_temp("basic", &sample_image(false));
    let image = parse_fsimage(&path).expect("parse fsimage");
    let _ = fs::remove_file(&path);

    assert_eq!(image.info.namespace_id, 987);
    assert_eq!(image.info.transaction_id, 42);
    assert_eq!(image.info.last_inode_id, 20_000);
    assert_eq!(image.info.num_inodes, 6);
    assert_eq!(image.info.layout_version, (-63i64) as u32);

    assert_eq!(image.files.len(), 2);
    assert_eq!(image.dirs.len(), 3);
    assert_eq!(image.blocks.len(), 3);
    assert_eq!(image.symlinks, 1);
    assert_eq!(image.unlinked, 0);

    let a_log = image
        .files
        .iter()
        .find(|file| file.path == "/data/a.log")
        .expect("/data/a.log");
    assert_eq!(a_log.name, "a.log");
    assert_eq!(a_log.parent_id, Some(16386));
    assert_eq!(a_log.owner.as_deref(), Some("hdfs"));
    assert_eq!(a_log.group.as_deref(), Some("supergroup"));
    assert_eq!(permission_text(a_log.mode), "rw-r--r--");
    assert_eq!(a_log.replication, 3);
    assert_eq!(a_log.preferred_block_size, 134_217_728);
    assert_eq!(a_log.block_count, 2);
    assert_eq!(a_log.file_size, 192);
    assert_eq!(a_log.block_type, 0);
    assert_eq!(a_log.storage_policy_id, 7);

    let b_bin = image
        .files
        .iter()
        .find(|file| file.path == "/data/b.bin")
        .expect("/data/b.bin");
    assert_eq!(b_bin.mode, 0o600);

    let root = image
        .dirs
        .iter()
        .find(|dir| dir.path == "/")
        .expect("root directory");
    assert_eq!(root.inode_id, 16385);
    assert_eq!(root.child_dir_count, 2);
    assert_eq!(root.child_file_count, 0);

    let data = image
        .dirs
        .iter()
        .find(|dir| dir.path == "/data")
        .expect("/data");
    assert_eq!(data.child_dir_count, 0);
    assert_eq!(data.child_file_count, 2);
    assert_eq!(data.ns_quota, 1000);
    assert_eq!(data.ds_quota, -1);
    assert_eq!(permission_text(data.mode), "rwxr-x---");

    assert!(image.dirs.iter().any(|dir| dir.path == "/tmp"));

    let first = &image.blocks[0];
    assert_eq!(image.block_path(first), "/data/a.log");
    assert_eq!(image.block_inode(first), 16387);
    assert_eq!(first.block_id, 111);
    assert_eq!(first.gen_stamp, 1);
    assert_eq!(first.num_bytes, 128);
    assert_eq!(first.block_index, 0);
    assert_eq!(image.blocks[2].block_id, 333);
}

#[test]
fn parses_parallel_sub_sections() {
    let path = write_temp("subsections", &sample_image(true));
    let image = parse_fsimage(&path).expect("parse fsimage");
    let _ = fs::remove_file(&path);

    assert_eq!(image.files.len(), 2);
    assert_eq!(image.dirs.len(), 3);
    assert_eq!(image.blocks.len(), 3);
    assert!(image.files.iter().any(|file| file.path == "/data/a.log"));
}

#[test]
fn parses_zlib_compressed_sections() {
    let path = write_temp("compressed", &sample_image_compressed());
    let image = parse_fsimage(&path).expect("parse compressed fsimage");
    let _ = fs::remove_file(&path);

    assert_eq!(image.files.len(), 1);
    assert_eq!(image.files[0].path, "/only.dat");
    assert!(image.files[0].owner.is_some());
    assert_eq!(image.blocks.len(), 1);
}

#[test]
fn rejects_files_without_the_fsimage_magic() {
    let path = write_temp("garbage", b"not an fsimage at all");
    let error = parse_fsimage(&path).expect_err("must reject non-fsimage files");
    let _ = fs::remove_file(&path);

    assert!(
        error.to_string().contains("HDFSIMG1"),
        "unexpected error: {error}"
    );
}

#[test]
fn rejects_truncated_images() {
    let path = write_temp("truncated", b"HDFSIMG1\x00\x00");
    let error = parse_fsimage(&path).expect_err("must reject truncated files");
    let _ = fs::remove_file(&path);

    assert!(!error.to_string().is_empty());
}

/// Writes the sample namespace to `target/test-fixtures/sample_fsimage` so the
/// extension can also be exercised end to end against a real image file.
#[test]
fn writes_sample_image_fixture() {
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join("test-fixtures");
    fs::create_dir_all(&directory).expect("create fixture directory");
    fs::write(directory.join("sample_fsimage"), sample_image(false)).expect("write fixture");
}
