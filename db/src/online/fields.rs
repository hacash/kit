//! HCS1 length-prefixed fields. An empty field and the absent marker are distinct.

use std::io::{self, BufRead, Write};
use sys::{errf, Ret};

use super::io_error;

pub(super) const NONE: u32 = u32::MAX;

pub(super) fn field(out: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    let len = u32::try_from(bytes.len())
        .ok()
        .filter(|n| *n != NONE)
        .ok_or(io::ErrorKind::InvalidData)?;
    out.write_all(&len.to_be_bytes())?;
    out.write_all(bytes)
}

pub(super) fn read_field(input: &mut impl BufRead) -> Ret<Option<Vec<u8>>> {
    let mut bytes = Vec::new();
    let present = read_field_into(input, &mut bytes)?.is_some();
    Ok(present.then_some(bytes))
}

pub(super) fn read_field_into<'a>(
    input: &mut impl BufRead,
    bytes: &'a mut Vec<u8>,
) -> Ret<Option<&'a [u8]>> {
    let mut size = [0; 4];
    input.read_exact(&mut size).map_err(io_error)?;
    let n = u32::from_be_bytes(size);
    if n == NONE {
        return Ok(None);
    }
    bytes.clear();
    // Grow only from received data. A truncated stream can claim a huge length.
    while bytes.len() < n as usize {
        let chunk = match input.fill_buf() {
            Ok([]) => return Err(errf!("truncated snapshot")),
            Ok(chunk) => chunk,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(io_error(e)),
        };
        let count = chunk.len().min(n as usize - bytes.len());
        bytes.extend_from_slice(&chunk[..count]);
        input.consume(count);
    }
    Ok(Some(bytes))
}
