//! Binary WAL frame encoder/decoder with IEEE CRC32 integrity verification.

use std::fmt;
use std::io::{self, Read};

use crate::config::constants::{
    FRAME_HEADER_BYTES, MAX_FRAME_BYTES, WAL_FORMAT_VERSION, WAL_MAGIC,
};

/// Discriminator stored in each WAL frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameKind {
    Put = 1,
    Delete = 2,
    Checkpoint = 3,
}

impl FrameKind {
    pub fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            1 => Some(Self::Put),
            2 => Some(Self::Delete),
            3 => Some(Self::Checkpoint),
            _ => None,
        }
    }
}

/// Decoded fixed-width WAL frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub lsn: u64,
    pub kind: FrameKind,
    pub payload_len: u32,
    pub checksum: u32,
}

/// Errors produced while encoding or decoding WAL frames.
#[derive(Debug)]
pub enum CodecError {
    UnexpectedEof,
    BadMagic([u8; 4]),
    UnsupportedVersion(u16),
    InvalidFrameKind(u8),
    FrameTooLarge(usize),
    ChecksumMismatch { expected: u32, actual: u32 },
    Io(io::Error),
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnexpectedEof => write!(f, "unexpected end of WAL frame"),
            Self::BadMagic(magic) => write!(f, "invalid WAL frame magic: {magic:?}"),
            Self::UnsupportedVersion(v) => write!(f, "unsupported WAL frame version {v}"),
            Self::InvalidFrameKind(k) => write!(f, "invalid WAL frame kind tag {k}"),
            Self::FrameTooLarge(len) => {
                write!(f, "WAL frame payload {len} exceeds max {MAX_FRAME_BYTES}")
            }
            Self::ChecksumMismatch { expected, actual } => {
                write!(
                    f,
                    "WAL frame CRC32 mismatch: expected {expected:#010x}, actual {actual:#010x}"
                )
            }
            Self::Io(err) => write!(f, "WAL codec I/O error: {err}"),
        }
    }
}

impl std::error::Error for CodecError {}

impl From<io::Error> for CodecError {
    fn from(err: io::Error) -> Self {
        if err.kind() == io::ErrorKind::UnexpectedEof {
            Self::UnexpectedEof
        } else {
            Self::Io(err)
        }
    }
}

/// Pure-std IEEE 802.3 CRC32 checksum over an arbitrary byte slice.
pub fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

/// Encodes a single WAL frame with header and payload CRC32.
pub fn encode_frame(lsn: u64, kind: FrameKind, payload: &[u8]) -> Result<Vec<u8>, CodecError> {
    if payload.len() > MAX_FRAME_BYTES {
        return Err(CodecError::FrameTooLarge(payload.len()));
    }
    let checksum = crc32_ieee(payload);
    let mut out = Vec::with_capacity(FRAME_HEADER_BYTES + payload.len());
    out.extend_from_slice(&WAL_MAGIC);
    out.extend_from_slice(&WAL_FORMAT_VERSION.to_le_bytes());
    out.push(kind as u8);
    out.push(0u8);
    out.extend_from_slice(&lsn.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&checksum.to_le_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

/// Reads the next WAL frame from `reader` into `buf`, returning its validated header.
pub fn read_frame_into<R: Read>(
    reader: &mut R,
    buf: &mut Vec<u8>,
) -> Result<FrameHeader, CodecError> {
    let mut header_bytes = [0u8; FRAME_HEADER_BYTES];
    reader.read_exact(&mut header_bytes)?;

    let magic: [u8; 4] = [
        header_bytes[0],
        header_bytes[1],
        header_bytes[2],
        header_bytes[3],
    ];
    if magic != WAL_MAGIC {
        return Err(CodecError::BadMagic(magic));
    }

    let version = u16::from_le_bytes([header_bytes[4], header_bytes[5]]);
    if version != WAL_FORMAT_VERSION {
        return Err(CodecError::UnsupportedVersion(version));
    }

    let kind = FrameKind::from_u8(header_bytes[6])
        .ok_or(CodecError::InvalidFrameKind(header_bytes[6]))?;
    let lsn = u64::from_le_bytes([
        header_bytes[8],
        header_bytes[9],
        header_bytes[10],
        header_bytes[11],
        header_bytes[12],
        header_bytes[13],
        header_bytes[14],
        header_bytes[15],
    ]);
    let payload_len = u32::from_le_bytes([
        header_bytes[16],
        header_bytes[17],
        header_bytes[18],
        header_bytes[19],
    ]);
    let expected_crc = u32::from_le_bytes([
        header_bytes[20],
        header_bytes[21],
        header_bytes[22],
        header_bytes[23],
    ]);

    let len = payload_len as usize;
    if len > MAX_FRAME_BYTES {
        return Err(CodecError::FrameTooLarge(len));
    }

    buf.clear();
    buf.reserve(len);
    // SAFETY: capacity for `len` bytes was just reserved prior to filling via `read_exact`.
    unsafe {
        buf.set_len(len);
    }
    reader.read_exact(&mut buf[..len])?;

    let actual_crc = crc32_ieee(&buf[..len]);
    if actual_crc != expected_crc {
        return Err(CodecError::ChecksumMismatch {
            expected: expected_crc,
            actual: actual_crc,
        });
    }

    Ok(FrameHeader {
        lsn,
        kind,
        payload_len,
        checksum: expected_crc,
    })
}
