//! Single-frame I/O before registration. Registered sessions reserve capacity before
//! reading a body.

use std::io;

use futures::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::{checksum, Frame, Header, FRAME_HEADER_SIZE, MAX_FRAME_BYTES};

/// Read one frame from an unregistered stream. The caller can impose a
/// deadline around the exchange. The body limit is checked before allocation.
pub async fn read_frame(
    reader: &mut (impl AsyncRead + Unpin),
    max_body_bytes: usize,
) -> io::Result<Frame> {
    let mut wire = [0; FRAME_HEADER_SIZE];
    reader.read_exact(&mut wire).await?;
    let header = Header::decode(wire);
    if header.length > max_body_bytes.min(MAX_FRAME_BYTES) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame body too large",
        ));
    }
    let mut body = vec![0; header.length];
    reader.read_exact(&mut body).await?;
    if checksum(header.kind, &body).await != header.checksum {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid frame checksum",
        ));
    }
    Ok(Frame {
        kind: header.kind,
        body,
    })
}

/// Write one frame to an unregistered stream without copying its body.
pub async fn write_frame(
    writer: &mut (impl AsyncWrite + Unpin),
    kind: u8,
    body: &[u8],
) -> io::Result<()> {
    if body.len() > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "frame body too large",
        ));
    }
    let header = Header::encode(kind, body.len(), checksum(kind, body).await);
    writer.write_all(&header).await?;
    writer.write_all(body).await
}
