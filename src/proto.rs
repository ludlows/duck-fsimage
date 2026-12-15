//! Minimal decoder for the protobuf (proto2) wire format.
//!
//! `fsimage` files store Hadoop's `.proto` messages in this format. The
//! extension only ever decodes them, so this module implements just enough of
//! the wire format to walk the messages the parser cares about.

use std::fmt;

/// A malformed protobuf message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtoError(pub String);

impl fmt::Display for ProtoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ProtoError {}

const WIRE_VARINT: u8 = 0;
const WIRE_FIXED64: u8 = 1;
const WIRE_LEN: u8 = 2;
const WIRE_FIXED32: u8 = 5;

/// A cursor over one serialized protobuf message.
pub struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub fn at_end(&self) -> bool {
        self.pos >= self.buf.len()
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], ProtoError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| ProtoError("protobuf field length overflow".to_owned()))?;
        if end > self.buf.len() {
            return Err(ProtoError("truncated protobuf message".to_owned()));
        }
        let bytes = &self.buf[self.pos..end];
        self.pos = end;
        Ok(bytes)
    }

    pub fn read_varint(&mut self) -> Result<u64, ProtoError> {
        let mut value = 0u64;
        let mut shift = 0u32;
        loop {
            let byte = self.take(1)?[0];
            if shift == 63 && byte > 1 {
                return Err(ProtoError("varint overflows 64 bits".to_owned()));
            }
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
            shift += 7;
            if shift > 63 {
                return Err(ProtoError("varint is longer than 10 bytes".to_owned()));
            }
        }
    }

    /// Read a field key, returning `(field number, wire type)`.
    pub fn read_tag(&mut self) -> Result<(u32, u8), ProtoError> {
        let key = self.read_varint()?;
        let field = (key >> 3) as u32;
        let wire = (key & 0x7) as u8;
        if field == 0 {
            return Err(ProtoError("protobuf field number 0 is invalid".to_owned()));
        }
        Ok((field, wire))
    }

    pub fn read_u64(&mut self) -> Result<u64, ProtoError> {
        self.read_varint()
    }

    pub fn read_u32(&mut self) -> Result<u32, ProtoError> {
        Ok((self.read_varint()? & u64::from(u32::MAX)) as u32)
    }

    pub fn read_bool(&mut self) -> Result<bool, ProtoError> {
        Ok(self.read_varint()? != 0)
    }

    pub fn read_fixed64(&mut self) -> Result<u64, ProtoError> {
        let bytes = self.take(8)?;
        Ok(u64::from_le_bytes(bytes.try_into().expect("8 bytes")))
    }

    /// Read a length-delimited field and return its payload.
    pub fn read_bytes(&mut self) -> Result<&'a [u8], ProtoError> {
        let len = self.read_varint()?;
        if len > usize::MAX as u64 {
            return Err(ProtoError("length-delimited field is too large".to_owned()));
        }
        self.take(len as usize)
    }

    pub fn read_string(&mut self) -> Result<String, ProtoError> {
        Ok(String::from_utf8_lossy(self.read_bytes()?).into_owned())
    }

    /// Read a packed repeated `uint32`/`uint64` field.
    pub fn read_packed_varints(&mut self) -> Result<Vec<u64>, ProtoError> {
        let payload = self.read_bytes()?;
        let mut inner = Reader::new(payload);
        let mut values = Vec::new();
        while !inner.at_end() {
            values.push(inner.read_varint()?);
        }
        Ok(values)
    }

    /// Skip a field whose contents the parser does not use.
    pub fn skip(&mut self, wire: u8) -> Result<(), ProtoError> {
        match wire {
            WIRE_VARINT => {
                self.read_varint()?;
            }
            WIRE_FIXED64 => {
                self.take(8)?;
            }
            WIRE_LEN => {
                self.read_bytes()?;
            }
            WIRE_FIXED32 => {
                self.take(4)?;
            }
            other => {
                return Err(ProtoError(format!("unsupported protobuf wire type {other}")));
            }
        }
        Ok(())
    }
}
