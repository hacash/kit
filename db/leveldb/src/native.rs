//! Ownership and thread-safety wrappers around the LevelDB 1.23 C interface.

use std::ffi::{c_char, CStr, CString};
#[cfg(unix)]
use std::fs::File;
use std::path::Path;
use std::ptr::{self, NonNull};
use std::sync::{Arc, OnceLock};

use engine::storage::{DBRead, DBWrite};
use leveldb_sys::*;
use sys::{Error, Rerr, Ret};

const SMALL_CACHE_BYTES: usize = 2 * 1024 * 1024;
const SMALL_WRITE_BUFFER_BYTES: usize = 2 * 1024 * 1024;
const SMALL_MAX_OPEN_FILES: i32 = 128;

// LevelDB uses 32-bit length prefixes and adds an 8-byte tag to each key.
const MAX_KEY_BYTES: usize = u32::MAX as usize - 8;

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

fn leveldb_read_error(context: &str, message: String) -> Error {
    let code = if message.starts_with("Corruption:") {
        engine::codes::STORAGE_CORRUPT
    } else {
        sys::codes::STORAGE_READ_FAILED
    };
    sys::errc(code, format!("{context}: {message}"))
}

fn read_error(message: impl Into<String>) -> Error {
    sys::errc(sys::codes::STORAGE_READ_FAILED, message)
}

struct Handle<T> {
    pointer: NonNull<T>,
    destroy: unsafe extern "C" fn(*mut T),
}

impl<T> Handle<T> {
    // Only use with pointers returned by the matching native constructor.
    unsafe fn new(pointer: *mut T, destroy: unsafe extern "C" fn(*mut T)) -> Option<Self> {
        NonNull::new(pointer).map(|pointer| Self { pointer, destroy })
    }

    fn as_ptr(&self) -> *mut T {
        self.pointer.as_ptr()
    }
}

impl<T> Drop for Handle<T> {
    fn drop(&mut self) {
        // SAFETY: We own the handle and its matching destructor.
        unsafe { (self.destroy)(self.as_ptr()) }
    }
}

// C API result and error buffers must be freed with leveldb_free.
struct Buffer(*mut c_char);

impl Drop for Buffer {
    fn drop(&mut self) {
        // SAFETY: A non-null pointer was allocated by a C API call. Free accepts null.
        unsafe { leveldb_free(self.0.cast()) }
    }
}

impl Buffer {
    fn error_message(&self) -> Option<String> {
        if self.0.is_null() {
            return None;
        }
        // SAFETY: The C API documents non-null error buffers as C strings.
        Some(
            unsafe { CStr::from_ptr(self.0) }
                .to_string_lossy()
                .into_owned(),
        )
    }
}

pub(super) struct Database {
    handle: Handle<leveldb_t>,
    // Field drop order keeps the borrowed cache alive until leveldb_close.
    _cache: Option<Handle<leveldb_cache_t>>,
    sync: bool,
    #[cfg(unix)]
    directory: Option<File>,
    #[cfg(target_os = "linux")]
    watch: std::sync::Mutex<Option<File>>,
}

// Watch the opened directory itself. A fresh queue on every change means
// even overflow, unmount and watch removal are treated as dirty. No event
// parsing or assumptions about LevelDB filenames or rotation thresholds.
#[cfg(target_os = "linux")]
fn watch_directory(directory: &File) -> Option<File> {
    use std::os::fd::{AsRawFd, FromRawFd};
    let path = CString::new(format!("/proc/self/fd/{}", directory.as_raw_fd())).ok()?;
    // SAFETY: init returns an owned descriptor on success. The path and
    // descriptor remain valid until add_watch returns.
    unsafe {
        let fd = libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC);
        if fd < 0 {
            return None;
        }
        let queue = File::from_raw_fd(fd);
        let mask = libc::IN_ONLYDIR
            | libc::IN_CREATE
            | libc::IN_DELETE
            | libc::IN_MOVED_FROM
            | libc::IN_MOVED_TO
            | libc::IN_DELETE_SELF
            | libc::IN_MOVE_SELF;
        (libc::inotify_add_watch(fd, path.as_ptr(), mask) >= 0).then_some(queue)
    }
}

// SAFETY: LevelDB's DB contract allows concurrent calls, and its LRU cache
// is internally synchronized. Exclusive ownership closes them in order.
unsafe impl Send for Database {}
unsafe impl Sync for Database {}

impl Database {
    pub(super) fn open(path: &Path, small_machine: bool, create: bool, sync: bool) -> Ret<Self> {
        if path.as_os_str().is_empty() {
            return Err(read_error("LevelDB requires a nonempty path"));
        }
        #[cfg(unix)]
        let path_bytes = path.as_os_str().as_encoded_bytes();
        #[cfg(windows)]
        let path_bytes = crate::windows_path::encode(path)?;
        #[cfg(not(any(unix, windows)))]
        let path_bytes = path
            .to_str()
            .ok_or_else(|| read_error(format!("LevelDB path {} is not UTF-8", path.display())))?
            .as_bytes();
        let name = CString::new(path_bytes)
            .map_err(|_| read_error(format!("LevelDB path {} contains a NUL", path.display())))?;
        // SAFETY: The returned option/cache handles are owned with matching destructors.
        let options = unsafe { Handle::new(leveldb_options_create(), leveldb_options_destroy) }
            .ok_or_else(|| read_error("cannot allocate LevelDB options"))?;
        let cache = if small_machine {
            Some(
                unsafe {
                    Handle::new(
                        leveldb_cache_create_lru(SMALL_CACHE_BYTES),
                        leveldb_cache_destroy,
                    )
                }
                .ok_or_else(|| read_error("cannot allocate LevelDB cache"))?,
            )
        } else {
            None
        };

        let mut error = Buffer(ptr::null_mut());
        // SAFETY: The options and name live through the call. The cache stays
        // owned by the returned Database for as long as LevelDB borrows it.
        let handle = unsafe {
            leveldb_options_set_create_if_missing(options.as_ptr(), u8::from(create));
            leveldb_options_set_paranoid_checks(options.as_ptr(), 1);
            if let Some(cache) = &cache {
                leveldb_options_set_write_buffer_size(options.as_ptr(), SMALL_WRITE_BUFFER_BYTES);
                leveldb_options_set_max_open_files(options.as_ptr(), SMALL_MAX_OPEN_FILES);
                leveldb_options_set_cache(options.as_ptr(), cache.as_ptr());
            }
            Handle::new(
                leveldb_open(options.as_ptr(), name.as_ptr(), &mut error.0),
                leveldb_close,
            )
        };

        if let Some(message) = error.error_message() {
            return Err(leveldb_read_error(
                &format!("open LevelDB {}", path.display()),
                message,
            ));
        }
        let handle = handle.ok_or_else(|| {
            read_error(format!(
                "open LevelDB {} returned no handle",
                path.display()
            ))
        })?;
        #[cfg(target_os = "linux")]
        let watch;
        #[cfg(unix)]
        let directory = if sync {
            // LevelDB's open may create a WAL and publish a new CURRENT.
            let dir = File::open(path).map_err(|error| {
                read_error(format!(
                    "open LevelDB directory {}: {error}",
                    path.display()
                ))
            })?;
            #[cfg(target_os = "linux")]
            {
                watch = std::sync::Mutex::new(watch_directory(&dir));
            }
            dir.sync_all().map_err(|error| {
                read_error(format!(
                    "sync LevelDB directory {}: {error}",
                    path.display()
                ))
            })?;
            if create {
                // The database directory itself may have just been created.
                let parent = path.join("..");
                File::open(&parent)
                    .and_then(|dir| dir.sync_all())
                    .map_err(|error| {
                        read_error(format!(
                            "sync LevelDB parent directory {}: {error}",
                            parent.display()
                        ))
                    })?;
            }
            Some(dir)
        } else {
            #[cfg(target_os = "linux")]
            {
                watch = std::sync::Mutex::new(None);
            }
            None
        };
        Ok(Self {
            handle,
            _cache: cache,
            sync,
            #[cfg(unix)]
            directory,
            #[cfg(target_os = "linux")]
            watch,
        })
    }

    pub(super) fn write_sync(&self, writes: &[DBWrite<'_>]) -> Rerr {
        use engine::codes::{COMMIT_FAILED, COMMIT_REJECTED, COMMIT_UNCERTAIN};

        if writes.is_empty() {
            return Ok(());
        }
        if writes.len() > i32::MAX as usize
            || writes.iter().any(|write| {
                write.key.len() > MAX_KEY_BYTES
                    || write
                        .value
                        .is_some_and(|value| value.len() > u32::MAX as usize)
            })
        {
            return Err(sys::errc(
                COMMIT_REJECTED,
                "batch exceeds LevelDB format limits",
            ));
        }

        // SAFETY: Both native handles are owned here and destroyed after the call.
        let options =
            unsafe { Handle::new(leveldb_writeoptions_create(), leveldb_writeoptions_destroy) }
                .ok_or_else(|| sys::errc(COMMIT_FAILED, "cannot allocate LevelDB write options"))?;
        let batch = unsafe { Handle::new(leveldb_writebatch_create(), leveldb_writebatch_destroy) }
            .ok_or_else(|| sys::errc(COMMIT_FAILED, "cannot allocate LevelDB write batch"))?;
        let mut error = Buffer(ptr::null_mut());
        // SAFETY: Paths into Rust slices are valid for their lengths, and
        // LevelDB copies the batch contents before any of the slices can expire.
        unsafe {
            leveldb_writeoptions_set_sync(options.as_ptr(), u8::from(self.sync));
            for write in writes {
                let key = bytes_ptr(write.key);
                match write.value {
                    Some(value) => leveldb_writebatch_put(
                        batch.as_ptr(),
                        key,
                        write.key.len(),
                        bytes_ptr(value),
                        value.len(),
                    ),
                    None => leveldb_writebatch_delete(batch.as_ptr(), key, write.key.len()),
                }
            }
            leveldb_write(
                self.handle.as_ptr(),
                options.as_ptr(),
                batch.as_ptr(),
                &mut error.0,
            );
        }
        if let Some(message) = error.error_message() {
            return Err(sys::errc(
                COMMIT_UNCERTAIN,
                format!("write LevelDB: {message}"),
            ));
        }
        // LevelDB 1.23 on Unix syncs WAL contents, but only syncs the directory when
        // it writes a MANIFEST. The WAL may have been rotated by this write.
        #[cfg(unix)]
        if self.sync {
            self.sync_directory().map_err(|error| {
                sys::errc(
                    COMMIT_UNCERTAIN,
                    format!("sync LevelDB directory after write: {error}"),
                )
            })?;
        }
        Ok(())
    }

    #[cfg(unix)]
    fn sync_directory(&self) -> std::io::Result<()> {
        let directory = self
            .directory
            .as_ref()
            .expect("sync mode has a directory handle");
        #[cfg(target_os = "linux")]
        {
            use std::io::{ErrorKind, Read};
            // Serialize observation through fsync: another writer must never
            // see a clean queue before its predecessor has synced the entry.
            let mut guard = self.watch.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(mut queue) = guard.take() {
                let mut events = [0u8; 512];
                if matches!(queue.read(&mut events), Err(e) if e.kind() == ErrorKind::WouldBlock) {
                    *guard = Some(queue);
                    return Ok(());
                }
                // Arm before syncing so changes during fsync remain visible.
                // Failure leaves None, reverting to unconditional sync.
                let next = watch_directory(directory);
                directory.sync_all()?;
                *guard = next;
                return Ok(());
            }
        }
        directory.sync_all()
    }
}

pub(super) struct Snapshot {
    handle: NonNull<leveldb_snapshot_t>,
    database: Arc<Database>,
    // These options are configured once, then used exclusively for reading.
    point_options: Handle<leveldb_readoptions_t>,
}

// SAFETY: The snapshot is immutable by LevelDB's contract and keeps its DB
// alive. The read options passed to LevelDB's const-pointer APIs are read-only.
unsafe impl Send for Snapshot {}
unsafe impl Sync for Snapshot {}

impl Drop for Snapshot {
    fn drop(&mut self) {
        // SAFETY: The held database is exactly the one that created this snapshot.
        unsafe { leveldb_release_snapshot(self.database.handle.as_ptr(), self.handle.as_ptr()) }
    }
}

impl Snapshot {
    pub(super) fn new(database: Arc<Database>) -> Ret<Self> {
        let point_options = read_options(true)?;
        // SAFETY: The database is live and we own the returned snapshot.
        let handle = NonNull::new(unsafe { leveldb_create_snapshot(database.handle.as_ptr()) })
            .ok_or_else(|| read_error("cannot allocate LevelDB snapshot"))?;
        // SAFETY: Both handles will stay alive for all calls that use the options.
        unsafe { leveldb_readoptions_set_snapshot(point_options.as_ptr(), handle.as_ptr()) };
        Ok(Self {
            handle,
            database,
            point_options,
        })
    }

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

fn check_key(key: &[u8]) -> Rerr {
    if key.len() > MAX_KEY_BYTES {
        return Err(sys::errc(
            sys::codes::INVALID_FORMAT,
            "key exceeds LevelDB format limits",
        ));
    }
    Ok(())
}

// Some C library calls still require a valid pointer for a zero-length range.
fn bytes_ptr(bytes: &[u8]) -> *const c_char {
    if bytes.is_empty() {
        return c"".as_ptr();
    }
    bytes.as_ptr().cast()
}

fn read_options(fill_cache: bool) -> Ret<Handle<leveldb_readoptions_t>> {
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
