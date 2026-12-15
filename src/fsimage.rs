//! Parser for Hadoop HDFS `fsimage` files in the protobuf ("HDFSIMG1") layout.
//!
//! The on-disk layout is documented by Hadoop's `FsImageProto.proto`:
//!
//! ```text
//! FILE    := MAGIC SECTION* <FileSummary> FileSummaryLength
//! MAGIC   := 'HDFSIMG1'
//! SECTION := <delimited protobuf message(s)>
//! ```
//!
//! `FileSummary` lives at the end of the file and indexes every section by
//! name, offset and length. Inside a section, messages are stored in
//! "delimited" form, i.e. a varint byte length followed by the message body.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

use flate2::read::{GzDecoder, ZlibDecoder};

use crate::proto::{ProtoError, Reader};

/// Magic header of the protobuf fsimage format.
pub const MAGIC: &[u8; 8] = b"HDFSIMG1";

/// Id of the root inode (`INodeId.ROOT_INODE_ID`).
pub const ROOT_INODE_ID: u64 = 16385;

/// Upper bound for a single delimited protobuf message (1 GiB).
const MAX_MESSAGE_LEN: u64 = 1 << 30;

/// An error while reading or decoding an fsimage file.
#[derive(Debug)]
pub enum ParseError {
    Io(io::Error),
    Format(String),
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParseError::Io(error) => write!(f, "I/O error: {error}"),
            ParseError::Format(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for ParseError {}

impl From<io::Error> for ParseError {
    fn from(error: io::Error) -> Self {
        ParseError::Io(error)
    }
}

impl From<ProtoError> for ParseError {
    fn from(error: ProtoError) -> Self {
        ParseError::Format(format!("malformed fsimage section: {error}"))
    }
}

/// Namespace-wide counters stored in the `NS_INFO` section.
#[derive(Debug, Default, Clone)]
pub struct ImageInfo {
    pub ondisk_version: u32,
    pub layout_version: u32,
    pub codec: Option<String>,
    pub namespace_id: u32,
    pub transaction_id: u64,
    pub last_inode_id: u64,
    pub num_inodes: u64,
}

/// One row of `fsimg_file`.
#[derive(Debug, Clone)]
pub struct FileRow {
    pub inode_id: u64,
    pub path: String,
    pub name: String,
    pub parent_id: Option<u64>,
    pub owner: Option<String>,
    pub group: Option<String>,
    pub mode: u16,
    pub replication: u32,
    pub modification_time: u64,
    pub access_time: u64,
    pub preferred_block_size: u64,
    pub block_count: u64,
    pub file_size: u64,
    pub storage_policy_id: u32,
    pub block_type: u32,
    pub ec_policy_id: u32,
    pub under_construction: bool,
    pub client_name: Option<String>,
    pub client_machine: Option<String>,
}

/// One row of `fsimg_dir`.
#[derive(Debug, Clone)]
pub struct DirRow {
    pub inode_id: u64,
    pub path: String,
    pub name: String,
    pub parent_id: Option<u64>,
    pub owner: Option<String>,
    pub group: Option<String>,
    pub mode: u16,
    pub modification_time: u64,
    pub ns_quota: i64,
    pub ds_quota: i64,
    pub child_dir_count: u64,
    pub child_file_count: u64,
}

/// One row of `fsimg_blk`. The file a block belongs to is referenced by its
/// index into [`FsImage::files`] to avoid duplicating paths.
#[derive(Debug, Clone)]
pub struct BlockRow {
    pub block_id: u64,
    pub gen_stamp: u64,
    pub num_bytes: u64,
    pub file_index: usize,
    pub block_index: u32,
}

/// The parsed content of an fsimage file.
#[derive(Debug, Default)]
pub struct FsImage {
    pub info: ImageInfo,
    pub files: Vec<FileRow>,
    pub dirs: Vec<DirRow>,
    pub blocks: Vec<BlockRow>,
    /// Number of symlink inodes, which are not part of the output tables.
    pub symlinks: u64,
    /// Number of inodes that no directory entry points at (usually snapshot
    /// private nodes), reported for diagnostics.
    pub unlinked: u64,
}

impl FsImage {
    /// Path of the file that owns `block`.
    pub fn block_path(&self, block: &BlockRow) -> &str {
        &self.files[block.file_index].path
    }

    /// Inode id of the file that owns `block`.
    pub fn block_inode(&self, block: &BlockRow) -> u64 {
        self.files[block.file_index].inode_id
    }
}

// ---------------------------------------------------------------------------
// Wire structures
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Section {
    name: String,
    offset: u64,
    length: u64,
}

#[derive(Debug, Default)]
struct FileSummary {
    ondisk_version: u32,
    layout_version: u32,
    codec: Option<String>,
    sections: Vec<Section>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Compression {
    None,
    Zlib,
    Gzip,
}

impl Compression {
    fn from_codec(codec: Option<&str>) -> Result<Self, ParseError> {
        let Some(codec) = codec.map(str::trim).filter(|codec| !codec.is_empty()) else {
            return Ok(Compression::None);
        };
        let short = codec.rsplit('.').next().unwrap_or(codec);
        match short {
            "DefaultCodec" | "DeflateCodec" | "ZlibCodec" => Ok(Compression::Zlib),
            "GzipCodec" => Ok(Compression::Gzip),
            other => Err(ParseError::Format(format!(
                "unsupported fsimage compression codec {other:?}; only uncompressed, Deflate and Gzip images are supported"
            ))),
        }
    }
}

#[derive(Debug, Clone, Default)]
struct RawBlock {
    block_id: u64,
    gen_stamp: u64,
    num_bytes: u64,
}

#[derive(Debug, Clone, Default)]
struct RawFile {
    replication: u32,
    modification_time: u64,
    access_time: u64,
    preferred_block_size: u64,
    permission: u64,
    blocks: Vec<RawBlock>,
    storage_policy_id: u32,
    block_type: u32,
    ec_policy_id: u32,
    under_construction: bool,
    client_name: Option<String>,
    client_machine: Option<String>,
}

#[derive(Debug, Clone, Default)]
struct RawDir {
    modification_time: u64,
    ns_quota: i64,
    ds_quota: i64,
    permission: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InodeKind {
    File,
    Directory,
    Symlink,
    Unknown,
}

#[derive(Debug)]
struct RawInode {
    id: u64,
    name: String,
    kind: InodeKind,
    file: Option<RawFile>,
    dir: Option<RawDir>,
}

/// One child link produced by an `INODE_DIR` entry.
#[derive(Debug)]
struct ChildLink {
    inode_id: u64,
    /// Local name, present for reference nodes (`refChildren`).
    name: Option<String>,
}

/// Decoded owner/group/permission values.
struct Permission {
    owner: Option<String>,
    group: Option<String>,
    mode: u16,
}

#[derive(Debug, Default)]
struct StringTable {
    entries: HashMap<u32, String>,
    mask_bits: u32,
}

impl StringTable {
    fn get(&self, id: u32) -> Option<String> {
        if let Some(value) = self.entries.get(&id) {
            return Some(value.clone());
        }
        if (1..32).contains(&self.mask_bits) {
            let mask = (1u32 << self.mask_bits) - 1;
            return self.entries.get(&(id & mask)).cloned();
        }
        None
    }
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

/// Parse an fsimage file into rows for the three output tables.
pub fn parse_fsimage(path: &Path) -> Result<FsImage, ParseError> {
    let mut file = File::open(path)?;
    let file_len = file.metadata()?.len();

    if file_len < 12 {
        return Err(ParseError::Format(
            "file is too small to be an HDFS fsimage".to_owned(),
        ));
    }

    let mut magic = [0u8; 8];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(ParseError::Format(
            "not a protobuf HDFS fsimage: the file does not start with the \"HDFSIMG1\" magic \
             (legacy pre-protobuf fsimage files are not supported)"
                .to_owned(),
        ));
    }

    let summary = read_file_summary(&mut file, file_len)?;
    let compression = Compression::from_codec(summary.codec.as_deref())?;

    let mut sections = summary.sections;
    sections.sort_by_key(|section| section.offset);
    validate_sections(&sections, file_len)?;

    let mut info = ImageInfo {
        ondisk_version: summary.ondisk_version,
        layout_version: summary.layout_version,
        codec: summary.codec.clone(),
        ..ImageInfo::default()
    };

    // NS_INFO carries namespace counters.
    for section in sections.iter().filter(|s| s.name == "NS_INFO") {
        let mut found = false;
        read_section(&mut file, section, compression, |message| {
            if found {
                return Ok(());
            }
            found = true;
            apply_name_system_section(message, &mut info)
        })?;
    }

    // STRING_TABLE maps serial numbers to user/group names. The section starts
    // with one header message (`numEntry`, `maskBits`) followed by the entries.
    let mut strings = StringTable::default();
    for section in sections.iter().filter(|s| s.name == "STRING_TABLE") {
        let mut header_seen = false;
        read_section(&mut file, section, compression, |message| {
            if !header_seen {
                header_seen = true;
                let mut reader = Reader::new(message);
                while !reader.at_end() {
                    let (field, wire) = reader.read_tag()?;
                    match (field, wire) {
                        (1, 0) => {
                            let _num_entry = reader.read_u32()?;
                        }
                        (2, 0) => strings.mask_bits = reader.read_u32()?,
                        _ => reader.skip(wire)?,
                    }
                }
                return Ok(());
            }
            let mut reader = Reader::new(message);
            let (mut id, mut text) = (0u32, String::new());
            while !reader.at_end() {
                let (field, wire) = reader.read_tag()?;
                match (field, wire) {
                    (1, 0) => id = reader.read_u32()?,
                    (2, 2) => text = reader.read_string()?,
                    _ => reader.skip(wire)?,
                }
            }
            strings.entries.insert(id, text);
            Ok(())
        })?;
    }

    // INODE / INODE_SUB hold the inode records.
    let mut inodes: Vec<RawInode> = Vec::new();
    let mut inode_header_seen = false;
    for section in sections
        .iter()
        .filter(|s| s.name == "INODE" || s.name == "INODE_SUB")
    {
        read_section(&mut file, section, compression, |message| {
            if section.name == "INODE" && !inode_header_seen {
                inode_header_seen = true;
                let mut reader = Reader::new(message);
                while !reader.at_end() {
                    let (field, wire) = reader.read_tag()?;
                    match (field, wire) {
                        (1, 0) => info.last_inode_id = reader.read_u64()?,
                        (2, 0) => info.num_inodes = reader.read_u64()?,
                        _ => reader.skip(wire)?,
                    }
                }
                return Ok(());
            }
            inodes.push(parse_inode(message)?);
            Ok(())
        })?;
    }

    // INODE_REFERENCE holds the targets of reference nodes.
    let mut references: Vec<(u64, Option<String>)> = Vec::new();
    for section in sections.iter().filter(|s| s.name == "INODE_REFERENCE") {
        read_section(&mut file, section, compression, |message| {
            references.push(parse_inode_reference(message)?);
            Ok(())
        })?;
    }

    // INODE_DIR / INODE_DIR_SUB map directories to their children.
    let mut children: HashMap<u64, Vec<ChildLink>> = HashMap::new();
    for section in sections
        .iter()
        .filter(|s| s.name == "INODE_DIR" || s.name == "INODE_DIR_SUB")
    {
        read_section(&mut file, section, compression, |message| {
            let (parent, child_ids, ref_children) = parse_dir_entry(message)?;
            let slot = children.entry(parent).or_default();
            for child in child_ids {
                slot.push(ChildLink {
                    inode_id: child,
                    name: None,
                });
            }
            for reference_index in ref_children {
                let (referred, name) = references
                    .get(reference_index as usize)
                    .cloned()
                    .unwrap_or((0, None));
                if referred != 0 {
                    slot.push(ChildLink {
                        inode_id: referred,
                        name,
                    });
                }
            }
            Ok(())
        })?;
    }

    Ok(build_rows(info, inodes, children, &strings))
}

// ---------------------------------------------------------------------------
// Section reading
// ---------------------------------------------------------------------------

fn read_file_summary(file: &mut File, file_len: u64) -> Result<FileSummary, ParseError> {
    let mut len_bytes = [0u8; 4];
    file.seek(SeekFrom::Start(file_len - 4))?;
    file.read_exact(&mut len_bytes)?;
    let summary_len = i32::from_be_bytes(len_bytes);
    if summary_len <= 0 || summary_len as u64 + 4 > file_len {
        return Err(ParseError::Format(format!(
            "invalid fsimage file summary length {summary_len}"
        )));
    }
    let summary_start = file_len - 4 - summary_len as u64;
    let mut buffer = vec![0u8; summary_len as usize];
    file.seek(SeekFrom::Start(summary_start))?;
    file.read_exact(&mut buffer)?;

    // The summary is stored in delimited form, so its length prefix is part of
    // the region the trailing length field covers.
    let message = delimited_payload(&buffer).unwrap_or(&buffer[..]);

    let mut summary = FileSummary::default();
    let mut reader = Reader::new(message);
    while !reader.at_end() {
        let (field, wire) = reader.read_tag()?;
        match (field, wire) {
            (1, 0) => summary.ondisk_version = reader.read_u32()?,
            (2, 0) => summary.layout_version = reader.read_u32()?,
            (3, 2) => summary.codec = Some(reader.read_string()?),
            (4, 2) => {
                let payload = reader.read_bytes()?;
                summary.sections.push(parse_section_index(payload)?);
            }
            _ => reader.skip(wire)?,
        }
    }
    if summary.sections.is_empty() {
        return Err(ParseError::Format(
            "fsimage file summary lists no sections".to_owned(),
        ));
    }
    Ok(summary)
}

/// Return the payload of `buffer` when it holds exactly one delimited message.
fn delimited_payload(buffer: &[u8]) -> Option<&[u8]> {
    let mut reader = Reader::new(buffer);
    let payload = reader.read_bytes().ok()?;
    if reader.at_end() { Some(payload) } else { None }
}

fn parse_section_index(message: &[u8]) -> Result<Section, ParseError> {    let mut section = Section {
        name: String::new(),
        offset: 0,
        length: 0,
    };
    let mut reader = Reader::new(message);
    while !reader.at_end() {
        let (field, wire) = reader.read_tag()?;
        match (field, wire) {
            (1, 2) => section.name = reader.read_string()?,
            (2, 0) => section.length = reader.read_u64()?,
            (3, 0) => section.offset = reader.read_u64()?,
            _ => reader.skip(wire)?,
        }
    }
    Ok(section)
}

fn validate_sections(sections: &[Section], file_len: u64) -> Result<(), ParseError> {
    for section in sections {
        let end = section
            .offset
            .checked_add(section.length)
            .ok_or_else(|| ParseError::Format(format!("section {} overflows", section.name)))?;
        if end > file_len {
            return Err(ParseError::Format(format!(
                "section {} (offset {}, length {}) extends past the end of the file",
                section.name, section.offset, section.length
            )));
        }
    }
    Ok(())
}

fn read_section<F>(
    file: &mut File,
    section: &Section,
    compression: Compression,
    mut on_message: F,
) -> Result<(), ParseError>
where
    F: FnMut(&[u8]) -> Result<(), ParseError>,
{
    if section.length == 0 {
        return Ok(());
    }
    file.seek(SeekFrom::Start(section.offset))?;
    let limited = BufReader::new(file.take(section.length));
    let mut reader: Box<dyn Read + '_> = match compression {
        Compression::None => Box::new(limited),
        Compression::Zlib => Box::new(ZlibDecoder::new(limited)),
        Compression::Gzip => Box::new(GzDecoder::new(limited)),
    };
    let mut buffer = Vec::new();
    while next_delimited(&mut reader, &mut buffer)? {
        on_message(&buffer)?;
    }
    Ok(())
}

fn next_delimited<R: Read>(reader: &mut R, buffer: &mut Vec<u8>) -> io::Result<bool> {
    let mut len = 0u64;
    let mut shift = 0u32;
    let mut bytes_read = 0usize;
    loop {
        let mut byte = [0u8; 1];
        if reader.read(&mut byte)? == 0 {
            if bytes_read == 0 {
                return Ok(false);
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated delimited protobuf message",
            ));
        }
        bytes_read += 1;
        len |= u64::from(byte[0] & 0x7f) << shift;
        if byte[0] & 0x80 == 0 {
            break;
        }
        shift += 7;
        if shift > 63 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid delimited protobuf message length",
            ));
        }
    }
    if len > MAX_MESSAGE_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("delimited protobuf message of {len} bytes is too large"),
        ));
    }
    buffer.resize(len as usize, 0);
    reader.read_exact(buffer)?;
    Ok(true)
}

// ---------------------------------------------------------------------------
// Message decoders
// ---------------------------------------------------------------------------

fn apply_name_system_section(message: &[u8], info: &mut ImageInfo) -> Result<(), ParseError> {
    let mut reader = Reader::new(message);
    while !reader.at_end() {
        let (field, wire) = reader.read_tag()?;
        match (field, wire) {
            (1, 0) => info.namespace_id = reader.read_u32()?,
            (6, 0) => info.transaction_id = reader.read_u64()?,
            _ => reader.skip(wire)?,
        }
    }
    Ok(())
}

fn parse_inode(message: &[u8]) -> Result<RawInode, ParseError> {
    let mut inode = RawInode {
        id: 0,
        name: String::new(),
        kind: InodeKind::Unknown,
        file: None,
        dir: None,
    };
    let mut reader = Reader::new(message);
    while !reader.at_end() {
        let (field, wire) = reader.read_tag()?;
        match (field, wire) {
            (1, 0) => {
                inode.kind = match reader.read_u32()? {
                    1 => InodeKind::File,
                    2 => InodeKind::Directory,
                    3 => InodeKind::Symlink,
                    _ => InodeKind::Unknown,
                }
            }
            (2, 0) => inode.id = reader.read_u64()?,
            (3, 2) => inode.name = reader.read_string()?,
            (4, 2) => inode.file = Some(parse_inode_file(reader.read_bytes()?)?),
            (5, 2) => inode.dir = Some(parse_inode_dir(reader.read_bytes()?)?),
            // type 6 is INodeSymlink, whose content is not exported.
            _ => reader.skip(wire)?,
        }
    }
    if inode.kind == InodeKind::File && inode.file.is_none() {
        inode.file = Some(RawFile::default());
    }
    if inode.kind == InodeKind::Directory && inode.dir.is_none() {
        inode.dir = Some(RawDir::default());
    }
    Ok(inode)
}

fn parse_inode_file(message: &[u8]) -> Result<RawFile, ParseError> {
    let mut file = RawFile::default();
    let mut reader = Reader::new(message);
    while !reader.at_end() {
        let (field, wire) = reader.read_tag()?;
        match (field, wire) {
            (1, 0) => file.replication = reader.read_u32()?,
            (2, 0) => file.modification_time = reader.read_u64()?,
            (3, 0) => file.access_time = reader.read_u64()?,
            (4, 0) => file.preferred_block_size = reader.read_u64()?,
            (5, 1) => file.permission = reader.read_fixed64()?,
            (6, 2) => file.blocks.push(parse_block(reader.read_bytes()?)?),
            (7, 2) => {
                let (name, machine) = parse_under_construction(reader.read_bytes()?)?;
                file.under_construction = true;
                file.client_name = name;
                file.client_machine = machine;
            }
            (10, 0) => file.storage_policy_id = reader.read_u32()?,
            (11, 0) => file.block_type = reader.read_u32()?,
            (12, 0) => file.ec_policy_id = reader.read_u32()?,
            _ => reader.skip(wire)?,
        }
    }
    Ok(file)
}

fn parse_under_construction(
    message: &[u8],
) -> Result<(Option<String>, Option<String>), ParseError> {
    let mut client_name = None;
    let mut client_machine = None;
    let mut reader = Reader::new(message);
    while !reader.at_end() {
        let (field, wire) = reader.read_tag()?;
        match (field, wire) {
            (1, 2) => client_name = Some(reader.read_string()?),
            (2, 2) => client_machine = Some(reader.read_string()?),
            _ => reader.skip(wire)?,
        }
    }
    Ok((client_name, client_machine))
}

fn parse_block(message: &[u8]) -> Result<RawBlock, ParseError> {
    let mut block = RawBlock::default();
    let mut reader = Reader::new(message);
    while !reader.at_end() {
        let (field, wire) = reader.read_tag()?;
        match (field, wire) {
            (1, 0) => block.block_id = reader.read_u64()?,
            (2, 0) => block.gen_stamp = reader.read_u64()?,
            (3, 0) => block.num_bytes = reader.read_u64()?,
            _ => reader.skip(wire)?,
        }
    }
    Ok(block)
}

fn parse_inode_dir(message: &[u8]) -> Result<RawDir, ParseError> {
    let mut dir = RawDir {
        ns_quota: -1,
        ds_quota: -1,
        ..RawDir::default()
    };
    let mut reader = Reader::new(message);
    while !reader.at_end() {
        let (field, wire) = reader.read_tag()?;
        match (field, wire) {
            (1, 0) => dir.modification_time = reader.read_u64()?,
            (2, 0) => dir.ns_quota = reader.read_u64()? as i64,
            (3, 0) => dir.ds_quota = reader.read_u64()? as i64,
            (4, 1) => dir.permission = reader.read_fixed64()?,
            _ => reader.skip(wire)?,
        }
    }
    Ok(dir)
}

fn parse_inode_reference(message: &[u8]) -> Result<(u64, Option<String>), ParseError> {
    let mut referred = 0u64;
    let mut name = None;
    let mut reader = Reader::new(message);
    while !reader.at_end() {
        let (field, wire) = reader.read_tag()?;
        match (field, wire) {
            (1, 0) => referred = reader.read_u64()?,
            (2, 2) => name = Some(reader.read_string()?),
            _ => reader.skip(wire)?,
        }
    }
    Ok((referred, name.filter(|name| !name.is_empty())))
}

fn parse_dir_entry(message: &[u8]) -> Result<(u64, Vec<u64>, Vec<u32>), ParseError> {
    let mut parent = 0u64;
    let mut children = Vec::new();
    let mut ref_children = Vec::new();
    let mut reader = Reader::new(message);
    while !reader.at_end() {
        let (field, wire) = reader.read_tag()?;
        match (field, wire) {
            (1, 0) => parent = reader.read_u64()?,
            (2, 0) => children.push(reader.read_u64()?),
            (2, 2) => children.extend(reader.read_packed_varints()?),
            (3, 0) => ref_children.push(reader.read_u32()?),
            (3, 2) => ref_children.extend(
                reader
                    .read_packed_varints()?
                    .into_iter()
                    .map(|value| value as u32),
            ),
            _ => reader.skip(wire)?,
        }
    }
    Ok((parent, children, ref_children))
}

// ---------------------------------------------------------------------------
// Row construction
// ---------------------------------------------------------------------------

struct PendingFile {
    row: FileRow,
    blocks: Vec<RawBlock>,
}

fn build_rows(
    info: ImageInfo,
    inodes: Vec<RawInode>,
    children: HashMap<u64, Vec<ChildLink>>,
    strings: &StringTable,
) -> FsImage {
    let mut image = FsImage {
        info,
        ..FsImage::default()
    };

    let by_id: HashMap<u64, RawInode> =
        inodes.into_iter().map(|inode| (inode.id, inode)).collect();

    // Resolve full paths by walking the directory tree from the root.
    let mut paths: HashMap<u64, String> = HashMap::new();
    let mut parents: HashMap<u64, u64> = HashMap::new();
    let mut queue = VecDeque::new();
    if by_id.contains_key(&ROOT_INODE_ID) {
        paths.insert(ROOT_INODE_ID, "/".to_owned());
        queue.push_back(ROOT_INODE_ID);
    }
    while let Some(parent_id) = queue.pop_front() {
        let parent_path = paths
            .get(&parent_id)
            .cloned()
            .unwrap_or_else(|| "/".to_owned());
        let Some(links) = children.get(&parent_id) else {
            continue;
        };
        for link in links {
            if paths.contains_key(&link.inode_id) {
                continue;
            }
            let Some(child) = by_id.get(&link.inode_id) else {
                continue;
            };
            let name = match link.name.clone() {
                Some(name) => name,
                None => child.name.clone(),
            };
            if name.is_empty() {
                continue;
            }
            let path = if parent_path == "/" {
                format!("/{name}")
            } else {
                format!("{parent_path}/{name}")
            };
            paths.insert(child.id, path);
            parents.insert(child.id, parent_id);
            if child.kind == InodeKind::Directory {
                queue.push_back(child.id);
            }
        }
    }

    // Inodes the directory entries do not reach (snapshot private nodes and
    // other special objects) still get a row, but without a resolved path.
    let child_counts: HashMap<u64, (u64, u64)> = children
        .iter()
        .map(|(parent, links)| {
            let mut dirs = 0u64;
            let mut files = 0u64;
            for link in links {
                match by_id.get(&link.inode_id).map(|inode| inode.kind) {
                    Some(InodeKind::Directory) => dirs += 1,
                    Some(InodeKind::File) => files += 1,
                    _ => {}
                }
            }
            (*parent, (dirs, files))
        })
        .collect();

    let mut pending_files: Vec<PendingFile> = Vec::new();
    for inode in by_id.values() {
        let path = paths.get(&inode.id).cloned();
        if path.is_none() {
            image.unlinked += 1;
        }
        let parent_id = parents.get(&inode.id).copied();
        match inode.kind {
            InodeKind::File => {
                let raw = inode.file.clone().unwrap_or_default();
                let permission = decode_permission(raw.permission, strings);
                let name = inode.name.clone();
                let path = path.unwrap_or_else(|| name.clone());
                let block_count = raw.blocks.len() as u64;
                let file_size = raw
                    .blocks
                    .iter()
                    .fold(0u64, |total, block| total.saturating_add(block.num_bytes));
                pending_files.push(PendingFile {
                    row: FileRow {
                        inode_id: inode.id,
                        path,
                        name,
                        parent_id,
                        owner: permission.owner,
                        group: permission.group,
                        mode: permission.mode,
                        replication: raw.replication,
                        modification_time: raw.modification_time,
                        access_time: raw.access_time,
                        preferred_block_size: raw.preferred_block_size,
                        block_count,
                        file_size,
                        storage_policy_id: raw.storage_policy_id,
                        block_type: raw.block_type,
                        ec_policy_id: raw.ec_policy_id,
                        under_construction: raw.under_construction,
                        client_name: raw.client_name,
                        client_machine: raw.client_machine,
                    },
                    blocks: raw.blocks,
                });
            }
            InodeKind::Directory => {
                let raw = inode.dir.clone().unwrap_or_default();
                let permission = decode_permission(raw.permission, strings);
                let (child_dirs, child_files) =
                    child_counts.get(&inode.id).copied().unwrap_or((0, 0));
                let name = inode.name.clone();
                let path = path.unwrap_or_else(|| name.clone());
                image.dirs.push(DirRow {
                    inode_id: inode.id,
                    path,
                    name,
                    parent_id,
                    owner: permission.owner,
                    group: permission.group,
                    mode: permission.mode,
                    modification_time: raw.modification_time,
                    ns_quota: raw.ns_quota,
                    ds_quota: raw.ds_quota,
                    child_dir_count: child_dirs,
                    child_file_count: child_files,
                });
            }
            InodeKind::Symlink => image.symlinks += 1,
            InodeKind::Unknown => image.unlinked += 1,
        }
    }

    pending_files.sort_by(|left, right| left.row.path.cmp(&right.row.path));
    image.dirs.sort_by(|left, right| left.path.cmp(&right.path));

    for (file_index, pending) in pending_files.into_iter().enumerate() {
        image.files.push(pending.row);
        for (block_index, block) in pending.blocks.into_iter().enumerate() {
            image.blocks.push(BlockRow {
                block_id: block.block_id,
                gen_stamp: block.gen_stamp,
                num_bytes: block.num_bytes,
                file_index,
                block_index: block_index as u32,
            });
        }
    }

    image
}

/// Decode the packed `permission` field:
///
/// ```text
/// bits  0..16  mode bits
/// bits 16..40  group serial number
/// bits 40..64  user serial number
/// ```
fn decode_permission(permission: u64, strings: &StringTable) -> Permission {
    let mode = (permission & 0xffff) as u16;
    let group_id = ((permission >> 16) & 0x00ff_ffff) as u32;
    let user_id = ((permission >> 40) & 0x00ff_ffff) as u32;
    Permission {
        owner: strings.get(user_id),
        group: strings.get(group_id),
        mode,
    }
}

/// Render permission bits as `rwxr-xr-x`-style text.
pub fn permission_text(mode: u16) -> String {
    const BITS: [(u16, char); 9] = [
        (0o400, 'r'),
        (0o200, 'w'),
        (0o100, 'x'),
        (0o040, 'r'),
        (0o020, 'w'),
        (0o010, 'x'),
        (0o004, 'r'),
        (0o002, 'w'),
        (0o001, 'x'),
    ];
    BITS.iter()
        .map(|(bit, letter)| if mode & bit != 0 { *letter } else { '-' })
        .collect()
}

/// Render the permission bits as octal digits, as `hdfs dfs -ls` prints them.
pub fn mode_text(mode: u16) -> String {
    format!("{mode:o}")
}
