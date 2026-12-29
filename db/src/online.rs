//! Local one-way snapshot stream. No client-selected keys, paths or write operations.
use crate::StoredState;
use engine::state::StateSnapshot;
use rustix::event::{poll, PollFd, PollFlags};
use std::{
    collections::BTreeMap,
    fs,
    io::{self, BufReader, BufWriter, Read, Write},
    os::unix::{
        fs::{FileTypeExt, PermissionsExt},
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering::Relaxed},
        Arc, Mutex,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use sys::kv::DBRead;
use sys::{errf, Rerr, Ret};

mod fields;

use fields::{field, read_field, read_field_into, NONE};

const MAGIC: &[u8; 4] = b"HCS1";

pub struct SnapshotService {
    path: PathBuf,
    stop: Arc<AtomicBool>,
    wake: Option<UnixStream>,
    task: Option<JoinHandle<()>>,
}
fn io_error(e: io::Error) -> sys::Error {
    errf!("local snapshot: {e}")
}

fn socket_path(dir: &Path) -> PathBuf {
    let mut name = dir.as_os_str().to_owned();
    name.push(".snapshot.sock");
    name.into()
}

// Sample on the serial export thread only, after the callback releases its
// snapshot. Compaction can remove files while the directory is being sampled.
fn allocated_bytes(dir: &Path) -> io::Result<u64> {
    use std::os::unix::fs::MetadataExt;

    let mut total = 0u64;
    for entry in fs::read_dir(dir)? {
        match entry?.metadata() {
            Ok(m) if m.is_file() => total = total.saturating_add(m.blocks().saturating_mul(512)),
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(total)
}

// A separate shutdown socket can interrupt poll even if the listener's
// pathname has been removed or its connection queue is full.
fn wait_for_client(socket: &UnixListener, shutdown: Option<&UnixStream>) -> bool {
    if let Some(shutdown) = shutdown {
        let mut fds = [
            PollFd::new(socket, PollFlags::IN),
            PollFd::new(shutdown, PollFlags::IN),
        ];
        match poll(&mut fds, None) {
            Ok(_) => return fds[1].revents().is_empty(),
            Err(rustix::io::Errno::INTR) => return true,
            Err(_) => {}
        }
    }
    // Preserve timed retries if the socket pair or poll is unavailable.
    thread::park_timeout(Duration::from_millis(250));
    true
}

impl SnapshotService {
    /// The caller owns the data directory lock for this service's lifetime.
    pub fn start(
        dir: &Path,
        export: impl Fn(&UnixStream, &AtomicBool) -> Rerr + Send + 'static,
    ) -> Ret<Self> {
        let path = socket_path(dir);
        if let Ok(meta) = fs::symlink_metadata(&path) {
            if !meta.file_type().is_socket() {
                return Err(errf!("snapshot path occupied: {}", path.display()));
            }
            fs::remove_file(&path).map_err(io_error)?;
        }
        let socket = UnixListener::bind(&path).map_err(io_error)?;
        let (wake, signal) = UnixStream::pair().ok().unzip();
        let mut service = Self {
            wake,
            path,
            stop: Arc::new(AtomicBool::new(false)),
            task: None,
        };
        fs::set_permissions(&service.path, fs::Permissions::from_mode(0o600)).map_err(io_error)?;
        socket.set_nonblocking(true).map_err(io_error)?;
        let stop = service.stop.clone();
        let state_dir = dir.to_owned();
        service.task = Some(
            thread::Builder::new()
                .name("snapshot".into())
                .spawn(move || {
                    while !stop.load(Relaxed) {
                        match socket.accept() {
                            Ok((stream, _)) => {
                                let started = Instant::now();
                                let result = stream
                                    .set_write_timeout(Some(Duration::from_secs(10)))
                                    .map_err(io_error)
                                    .and_then(|_| export(&stream, &stop));
                                let elapsed = started.elapsed();
                                if elapsed >= crate::persistent::LONG_HOLD {
                                    let size = allocated_bytes(&state_dir)
                                        .map(|n| n.to_string())
                                        .unwrap_or_else(|_| "unknown".into());
                                    sys::notice!(
                                        "[Snapshot] export_ms={} allocated_bytes={} success={}",
                                        elapsed.as_millis(),
                                        size,
                                        result.is_ok()
                                    );
                                }
                                if let Err(e) = result {
                                    sys::notice!("[Snapshot] {e}");
                                }
                            }
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                                if !wait_for_client(&socket, signal.as_ref()) {
                                    break;
                                }
                            }
                            Err(e) => {
                                sys::notice!("[Snapshot] {e}");
                                break;
                            }
                        }
                    }
                })
                .map_err(io_error)?,
        );
        Ok(service)
    }
}
impl Drop for SnapshotService {
    fn drop(&mut self) {
        self.stop.store(true, Relaxed);
        if let Some(wake) = self.wake.take() {
            let _ = wake.shutdown(std::net::Shutdown::Both);
        }
        if let Some(task) = self.task.take() {
            task.thread().unpark();
            let _ = task.join();
        }
        let _ = fs::remove_file(&self.path);
    }
}

pub fn send(
    mut stream: &UnixStream,
    stop: &AtomicBool,
    snapshot: &dyn StateSnapshot,
    lookups: &[&[u8]],
) -> Rerr {
    // Header reads must belong to the same generation as the following scan.
    stream.write_all(MAGIC).map_err(io_error)?;
    let mut rows = BufWriter::with_capacity(128 * 1024, stream);
    let mut first = true;
    StoredState::export(
        snapshot,
        lookups,
        |key, val| {
            field(&mut stream, key).map_err(io_error)?;
            match val {
                Some(v) => field(&mut stream, v),
                None => stream.write_all(&NONE.to_be_bytes()),
            }
            .map_err(io_error)
        },
        |key, value| {
            if first {
                rows.write_all(&NONE.to_be_bytes()).map_err(io_error)?;
                first = false;
            }
            if stop.load(Relaxed) {
                return Err(errf!("snapshot cancelled"));
            }
            field(&mut rows, key)
                .and_then(|_| field(&mut rows, value))
                .map_err(io_error)
        },
    )?;
    if first {
        rows.write_all(&NONE.to_be_bytes()).map_err(io_error)?;
    }
    rows.write_all(&NONE.to_be_bytes())
        .and_then(|_| rows.flush())
        .map_err(io_error)
}

struct Reader {
    header: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    stream: Mutex<BufReader<UnixStream>>,
}

impl DBRead for Reader {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        self.header
            .get(key)
            .cloned()
            .ok_or_else(|| errf!("lookup absent from snapshot header"))
    }
    fn scan_prefix(&self, prefix: &[u8], visit: &mut dyn FnMut(&[u8], &[u8])) -> Rerr {
        self.try_scan_prefix(prefix, &mut |k, v| {
            visit(k, v);
            Ok(())
        })
    }
    fn try_scan_prefix(&self, prefix: &[u8], visit: &mut dyn FnMut(&[u8], &[u8]) -> Rerr) -> Rerr {
        let mut stream = self
            .stream
            .lock()
            .map_err(|_| errf!("snapshot interrupted"))?;
        let mut key_buf = Vec::new();
        let mut value_buf = Vec::new();
        while let Some(key) = read_field_into(&mut *stream, &mut key_buf)? {
            let value = read_field_into(&mut *stream, &mut value_buf)?
                .ok_or_else(|| errf!("missing state value"))?;
            if !key.starts_with(prefix) {
                return Err(errf!("invalid state prefix"));
            }
            visit(key, value)?;
        }
        Ok(())
    }
}

pub(crate) fn inspect<T>(
    dir: &Path,
    ctx: chain_policy::DecodeContext,
    inspect: impl FnOnce(&StoredState<'_>) -> Ret<T>,
) -> Ret<T> {
    let socket = UnixStream::connect(socket_path(dir)).map_err(io_error)?;
    socket
        .set_read_timeout(Some(Duration::from_secs(30)))
        .map_err(io_error)?;
    let mut input = BufReader::with_capacity(128 * 1024, socket);
    let mut magic = [0; 4];
    input.read_exact(&mut magic).map_err(io_error)?;
    if &magic != MAGIC {
        return Err(errf!("unsupported snapshot stream"));
    }
    let mut header = BTreeMap::new();
    while let Some(key) = read_field(&mut input)? {
        header.insert(key, read_field(&mut input)?);
    }
    let reader = Reader {
        header,
        stream: Mutex::new(input),
    };
    inspect(&StoredState::read(&reader, ctx)?)
}
