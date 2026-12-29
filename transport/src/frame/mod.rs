//! Wire format shared by handshake streams and registered sessions. Length excludes the
//! header.

mod stream;
pub use stream::{read_frame, write_frame};

/// Header size on the wire, including body length, message kind and CRC32C.
pub const FRAME_HEADER_SIZE: usize = 9;
/// The legacy fullnode transport's maximum body length.
pub const MAX_FRAME_BYTES: usize = 1012 * 1024 * 32;

/// An opaque transport message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub kind: u8,
    pub body: Vec<u8>,
}

pub(crate) struct Header {
    pub(crate) length: usize,
    pub(crate) kind: u8,
    pub(crate) checksum: u32,
}

impl Header {
    pub(crate) fn decode(wire: [u8; FRAME_HEADER_SIZE]) -> Self {
        Self {
            length: u32::from_be_bytes([wire[0], wire[1], wire[2], wire[3]]) as usize,
            kind: wire[4],
            checksum: u32::from_be_bytes([wire[5], wire[6], wire[7], wire[8]]),
        }
    }

    pub(crate) fn encode(kind: u8, length: usize, checksum: u32) -> [u8; FRAME_HEADER_SIZE] {
        let mut wire = [0; FRAME_HEADER_SIZE];
        wire[..4].copy_from_slice(&(length as u32).to_be_bytes());
        wire[4] = kind;
        wire[5..].copy_from_slice(&checksum.to_be_bytes());
        wire
    }
}

const CRC32C_TABLE: [u32; 256] = {
    let mut table = [0; 256];
    let mut index = 0;
    while index < table.len() {
        let mut crc = index as u32;
        let mut bit = 0;
        while bit < 8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0x82f6_3b78;
            } else {
                crc >>= 1;
            }
            bit += 1;
        }
        table[index] = crc;
        index += 1;
    }
    table
};

/// Castagnoli CRC over the message kind byte followed by the body. Yield
/// between chunks so a large frame cannot monopolize the I/O task.
pub(crate) async fn checksum(kind: u8, body: &[u8]) -> u32 {
    let mut crc = CRC32C_TABLE[(0xff ^ kind) as usize] ^ 0x00ff_ffff;
    let mut chunks = body.chunks(64 * 1024).peekable();
    while let Some(chunk) = chunks.next() {
        for &byte in chunk {
            crc = CRC32C_TABLE[((crc as u8) ^ byte) as usize] ^ (crc >> 8);
        }
        if chunks.peek().is_some() {
            runtime::yield_now().await;
        }
    }
    !crc
}
