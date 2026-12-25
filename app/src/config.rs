//! Common host configuration, independent of chain and database implementations.

use std::ffi::OsStr;
use std::fmt;
use std::path::{Path, PathBuf};

use sys::ini::{Ini, Section};
use sys::{errf, Error, Ret};

use crate::cli::Args;

/// Configuration file and environment variable names chosen by the host.
pub struct ConfigNames<'a> {
    pub file: &'a Path,
    pub data_dir_env: &'a str,
    pub small_machine_env: &'a str,
    pub sync_env: &'a str,
}

pub struct Config {
    pub storage: StorageConfig,
    pub runtime: RuntimeConfig,
    source: PathBuf,
    warnings: Vec<String>,
}

pub struct StorageConfig {
    pub data_dir: PathBuf,
    /// Requested backend, to be checked by the host's storage implementation.
    pub backend: Option<String>,
    pub small_machine: bool,
    pub sync: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct RuntimeConfig {
    pub(crate) worker_threads: usize,
    pub(crate) max_blocking_threads: usize,
}

impl Config {
    /// Read and validate common settings. Relative configuration paths resolve
    /// beside the executable, while relative data directories retain their
    /// working-directory-relative meaning.
    pub fn load(args: &Args, names: ConfigNames<'_>) -> Ret<Self> {
        Self::load_with(args, names, |_, _| Ok(())).map(|(config, ())| config)
    }

    /// Read common and host-provided settings before reporting unused sections.
    pub fn load_with<T>(
        args: &Args,
        names: ConfigNames<'_>,
        parse: impl FnOnce(&mut Ini<'_>, &mut Vec<String>) -> Ret<T>,
    ) -> Ret<(Self, T)> {
        let path = args.config.as_deref().unwrap_or(names.file);
        let executable = std::env::current_exe().ok();
        let source = resolve_config_path(path, executable.as_deref());
        let text = std::fs::read_to_string(&source)
            .map_err(|err| Error::fault(format!("read config {}: {err}", source.display())))?;
        let mut ini = Ini::parse(&text)?;
        let mut warnings = Vec::new();
        let mut storage = storage(ini.take("database"))?;
        let runtime = runtime(ini.take("runtime"), &mut warnings)?;
        let extra = parse(&mut ini, &mut warnings)?;
        storage.data_dir = args
            .data_dir
            .clone()
            .or_else(|| std::env::var_os(names.data_dir_env).map(PathBuf::from))
            .unwrap_or(storage.data_dir);
        if let Some(value) = std::env::var_os(names.small_machine_env) {
            storage.small_machine = boolean_env(names.small_machine_env, &value)?;
        }
        if let Some(value) = std::env::var_os(names.sync_env) {
            storage.sync = boolean_env(names.sync_env, &value)?;
        }
        ini.warn_unused(&mut warnings);
        Ok((
            Self {
                storage,
                runtime,
                source,
                warnings,
            },
            extra,
        ))
    }

    pub fn source(&self) -> &Path {
        &self.source
    }

    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    /// Display validated common settings plus the host-validated backend, if any.
    /// Unchecked values are omitted.
    pub fn supported<'a>(&'a self, backend: Option<&'a str>) -> impl fmt::Display + 'a {
        Supported(self, backend)
    }
}

struct Supported<'a>(&'a Config, Option<&'a str>);

impl fmt::Display for Supported<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let config = self.0;
        writeln!(f, "# Config file {:?}", config.source())?;
        writeln!(f, "# Validated settings")?;
        writeln!(f, "\n[database]")?;
        writeln!(f, "data_dir = {:?}", config.storage.data_dir)?;
        if let Some(backend) = self.1 {
            writeln!(f, "backend = {backend}")?;
        }
        writeln!(f, "small_machine = {}", config.storage.small_machine)?;
        writeln!(f, "sync = {}", config.storage.sync)?;
        writeln!(f, "\n[runtime]")?;
        writeln!(f, "worker_threads = {}", config.runtime.worker_threads())?;
        write!(
            f,
            "max_blocking_threads = {}",
            config.runtime.max_blocking_threads()
        )
    }
}

fn resolve_config_path(path: &Path, executable: Option<&Path>) -> PathBuf {
    if path.is_absolute() {
        return path.to_owned();
    }
    executable
        .and_then(Path::parent)
        .map_or_else(|| path.to_owned(), |base| base.join(path))
}

fn boolean_env(name: &str, value: &OsStr) -> Ret<bool> {
    match value
        .to_str()
        .map(|value| value.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("1" | "true" | "yes" | "on") => Ok(true),
        Some("0" | "false" | "no" | "off") => Ok(false),
        _ => Err(errf!(
            "{name} must be 1 or 0, true or false, yes or no, or on or off"
        )),
    }
}

fn storage(mut database: Section<'_>) -> Ret<StorageConfig> {
    let data_dir = database.take("data_dir").unwrap_or_default();
    let backend = database.take("backend").map(str::to_owned);
    let config = StorageConfig {
        data_dir: data_dir.into(),
        backend,
        small_machine: database.flag("small_machine", false)?,
        sync: database.flag("sync", false)?,
    };
    database.finish()?;
    Ok(config)
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self::new(4, 8)
    }
}

impl RuntimeConfig {
    pub fn new(worker_threads: usize, max_blocking_threads: usize) -> Self {
        Self {
            worker_threads: worker_threads.clamp(1, 32),
            max_blocking_threads: max_blocking_threads.clamp(1, 32),
        }
    }

    pub fn worker_threads(&self) -> usize {
        self.worker_threads
    }

    pub fn max_blocking_threads(&self) -> usize {
        self.max_blocking_threads
    }
}

fn runtime(mut section: Section<'_>, warnings: &mut Vec<String>) -> Ret<RuntimeConfig> {
    let defaults = RuntimeConfig::default();
    let worker_threads = section.value("worker_threads", defaults.worker_threads())?;
    let max_blocking_threads =
        section.value("max_blocking_threads", defaults.max_blocking_threads())?;
    section.finish()?;
    let config = RuntimeConfig::new(worker_threads, max_blocking_threads);
    if worker_threads != config.worker_threads()
        || max_blocking_threads != config.max_blocking_threads()
    {
        warnings.push("[runtime] thread counts are limited to 1–32".into());
    }
    Ok(config)
}
