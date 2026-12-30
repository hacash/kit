//! Every native read and iterator is pinned to one immutable snapshot.

use std::ffi::c_char;
use std::ptr;
use std::sync::OnceLock;

use leveldb_sys::*;
use sys::kv::DBRead;
use sys::{Rerr, Ret};

use super::{bytes_ptr, check_key, leveldb_read_error, read_error, Buffer, Handle, Snapshot};

// The binding's corresponding declarations mislabel these writable
// output arguments as const. Match leveldb/c.h.
extern "C" {
    #[link_name = "leveldb_iter_key"]
    fn iter_key(iterator: *const leveldb_iterator_t, length: *mut usize) -> *const c_char;
    #[link_name = "leveldb_iter_value"]
    fn iter_value(iterator: *const leveldb_iterator_t, length: *mut usize) -> *const c_char;
    #[link_name = "leveldb_iter_get_error"]
    fn iter_get_error(iterator: *const leveldb_iterator_t, error: *mut *mut c_char);
}

impl Snapshot {
    fn cursor(&self) -> Ret<Cursor<'_>> {
        let options = read_options(false)?;
        // SAFETY: NewIterator copies the read options. Cursor keeps the database
        // and the snapshot alive for the lifetime of the iterator.
        let handle = unsafe {
            leveldb_readoptions_set_snapshot(options.as_ptr(), self.handle.as_ptr());
            Handle::new(
                leveldb_create_iterator(self.database.handle.as_ptr(), options.as_ptr()),
                leveldb_iter_destroy,
            )
        }
        .ok_or_else(|| read_error("cannot allocate LevelDB iterator"))?;
        Ok(Cursor {
            handle,
            _snapshot: self,
        })
    }

    fn get_by_seek(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        let mut cursor = self.cursor()?;
        cursor.seek(key);
        cursor.check_error()?;
        if cursor.valid() && cursor.key()? == key {
            return Ok(Some(cursor.value()?.to_vec()));
        }
        Ok(None)
    }
}

impl DBRead for Snapshot {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        check_key(key)?;
        let mut error = Buffer(ptr::null_mut());
        let mut length = 0;
        // SAFETY: The DB, read options and snapshot outlive the call. The
        // key is valid for its given length; both out parameters are writable.
        let value = Buffer(unsafe {
            leveldb_get(
                self.database.handle.as_ptr(),
                self.point_options.as_ptr(),
                bytes_ptr(key),
                key.len(),
                &mut length,
                &mut error.0,
            )
        });

        if let Some(message) = error.error_message() {
            return Err(leveldb_read_error("read LevelDB key", message));
        }
        if !value.0.is_null() {
            // SAFETY: LevelDB supplied this owned buffer and its valid length.
            return Ok(Some(unsafe { read_bytes(value.0, length) }?.to_vec()));
        }
        if length != 0 {
            return Err(read_error(
                "LevelDB returned no buffer for a nonempty value",
            ));
        }
        if malloc_zero_is_null() {
            return self.get_by_seek(key);
        }
        Ok(None)
    }

    fn scan_prefix(&self, prefix: &[u8], visit: &mut dyn FnMut(&[u8], &[u8])) -> Rerr {
        self.try_scan_prefix(prefix, &mut |key, value| {
            visit(key, value);
            Ok(())
        })
    }

    fn try_scan_prefix(&self, prefix: &[u8], visit: &mut dyn FnMut(&[u8], &[u8]) -> Rerr) -> Rerr {
        check_key(prefix)?;
        let mut cursor = self.cursor()?;
        cursor.seek(prefix);
        while cursor.valid() {
            let key = cursor.key()?;
            if !key.starts_with(prefix) {
                break;
            }
            visit(key, cursor.value()?)?;
            cursor.next();
        }
        cursor.check_error()
    }

    fn prefix_bounds(&self, prefix: &[u8]) -> Ret<Option<(Vec<u8>, Vec<u8>)>> {
        check_key(prefix)?;
        let mut cursor = self.cursor()?;
        cursor.seek(prefix);
        cursor.check_error()?;
        if !cursor.valid() || !cursor.key()?.starts_with(prefix) {
            return Ok(None);
        }
        let first = cursor.key()?.to_vec();
        if let Some(end) = sys::kv::prefix_end(prefix) {
            cursor.seek(&end);
            cursor.check_error()?;
            if cursor.valid() {
                // SAFETY: The live cursor points past the nonempty range.
                unsafe { leveldb_iter_prev(cursor.handle.as_ptr()) };
            } else {
                cursor.seek_last();
            }
        } else {
            cursor.seek_last();
        }
        cursor.check_error()?;
        if !cursor.valid() || !cursor.key()?.starts_with(prefix) {
            return Err(read_error("inconsistent LevelDB prefix bounds"));
        }
        Ok(Some((first, cursor.key()?.to_vec())))
    }

    fn is_empty(&self) -> Ret<bool> {
        let mut cursor = self.cursor()?;
        cursor.seek(&[]);
        cursor.check_error()?;
        Ok(!cursor.valid())
    }
}

// The C API for this version uses malloc(0) for a stored empty value.
// Allocators that return null for size zero need an exact seek to distinguish
// it from a missing key. Probe once so ordinary misses take only a point read.
fn malloc_zero_is_null() -> bool {
    static NULL_FOR_EMPTY: OnceLock<bool> = OnceLock::new();
    *NULL_FOR_EMPTY.get_or_init(|| {
        // SAFETY: Free the exact C allocator pointer, which may be null.
        unsafe {
            let pointer = libc::malloc(0);
            libc::free(pointer);
            pointer.is_null()
        }
    })
}

pub(super) fn read_options(fill_cache: bool) -> Ret<Handle<leveldb_readoptions_t>> {
    // SAFETY: Options are owned here and destroyed with the matching API.
    let options = unsafe { Handle::new(leveldb_readoptions_create(), leveldb_readoptions_destroy) }
        .ok_or_else(|| read_error("cannot allocate LevelDB read options"))?;
    // SAFETY: Options have not yet been shared.
    unsafe {
        leveldb_readoptions_set_verify_checksums(options.as_ptr(), 1);
        leveldb_readoptions_set_fill_cache(options.as_ptr(), u8::from(fill_cache));
    }
    Ok(options)
}

struct Cursor<'a> {
    handle: Handle<leveldb_iterator_t>,
    _snapshot: &'a Snapshot,
}

impl Cursor<'_> {
    fn seek(&mut self, key: &[u8]) {
        // SAFETY: The cursor is live and the key is valid for the given length.
        unsafe { leveldb_iter_seek(self.handle.as_ptr(), bytes_ptr(key), key.len()) }
    }

    fn seek_last(&mut self) {
        // SAFETY: The live cursor is exclusively borrowed during movement.
        unsafe { leveldb_iter_seek_to_last(self.handle.as_ptr()) }
    }

    fn valid(&self) -> bool {
        // SAFETY: The cursor is live.
        unsafe { leveldb_iter_valid(self.handle.as_ptr()) != 0 }
    }

    fn next(&mut self) {
        // SAFETY: Called only while valid. Exclusive borrow prevents moving the
        // cursor while its key or value is borrowed.
        unsafe { leveldb_iter_next(self.handle.as_ptr()) }
    }

    fn key(&self) -> Ret<&[u8]> {
        let mut length = 0;
        // SAFETY: Called only while valid. LevelDB keeps the result alive until
        // the next cursor mutation, which requires an exclusive borrow.
        unsafe { read_bytes(iter_key(self.handle.as_ptr(), &mut length), length) }
    }

    fn value(&self) -> Ret<&[u8]> {
        let mut length = 0;
        // SAFETY: Same lifetime and validity requirements as key().
        unsafe { read_bytes(iter_value(self.handle.as_ptr(), &mut length), length) }
    }

    fn check_error(&self) -> Rerr {
        let mut error = Buffer(ptr::null_mut());
        // SAFETY: The cursor is live and error is writable.
        unsafe { iter_get_error(self.handle.as_ptr(), &mut error.0) };
        if let Some(message) = error.error_message() {
            return Err(leveldb_read_error("scan LevelDB", message));
        }
        Ok(())
    }
}

// SAFETY: Nonempty buffers must be readable for their length for 'a.
unsafe fn read_bytes<'a>(pointer: *const c_char, length: usize) -> Ret<&'a [u8]> {
    if length == 0 {
        return Ok(&[]);
    }
    if pointer.is_null() || length > isize::MAX as usize {
        return Err(read_error("LevelDB returned an invalid byte buffer"));
    }
    Ok(unsafe { std::slice::from_raw_parts(pointer.cast(), length) })
}
