//! Optional INI defaults for the standalone Hacash websites.
#![forbid(unsafe_code)]

use clap::{ArgAction, Args, Command, Parser, error::ErrorKind};
use hacash_sys::ini::{Ini, executable_path};
use std::{fs, io, path::PathBuf};

#[derive(Args)]
pub struct ConfigArgs {
    /// Optional INI path (equivalent to --config FILE).
    #[arg(value_name = "FILE", conflicts_with = "config")]
    config_path: Option<PathBuf>,

    /// Read an INI file instead of the optional file beside the executable.
    #[arg(long, value_name = "FILE")]
    config: Option<PathBuf>,

    /// Validate the effective settings and exit without starting the server.
    #[arg(long)]
    pub check_config: bool,
}

/// Map INI keys to clap field IDs. Only explicitly listed settings are configurable.
pub type Section = (&'static str, &'static [(&'static str, &'static str)]);

pub fn parse<T: Parser>(filename: &str, sections: &[Section]) -> T {
    // Let clap handle --help, --version, --config=... and non-UTF8 paths first.
    let mut matches = T::command().get_matches();
    let explicit = matches
        .get_one::<PathBuf>("config")
        .or_else(|| matches.get_one::<PathBuf>("config_path"));
    let path = match explicit {
        Some(file) => file.clone(),
        None => executable_path(filename).unwrap_or_else(|e| fail(e.to_string())),
    };
    match fs::read_to_string(&path) {
        Ok(text) => {
            let cmd = defaults(T::command(), &text, sections)
                .unwrap_or_else(|e| fail(format!("{}: {e}", path.display())));
            matches = cmd.try_get_matches().unwrap_or_else(|e| {
                eprintln!("Invalid settings in {}", path.display());
                e.exit()
            });
        }
        Err(e) if explicit.is_none() && e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => fail(format!("read config {}: {e}", path.display())),
    }
    T::from_arg_matches_mut(&mut matches).unwrap_or_else(|e| e.exit())
}

fn fail(message: String) -> ! {
    clap::Error::raw(ErrorKind::InvalidValue, format!("{message}\n")).exit()
}

fn defaults(mut cmd: Command, text: &str, sections: &[Section]) -> hacash_sys::Ret<Command> {
    let mut ini = Ini::parse(text.trim_start_matches('\u{feff}'))?;
    for &(name, fields) in std::iter::once(&SERVER).chain(sections) {
        let mut section = ini.take(name);
        for &(key, id) in fields {
            if let Some(value) = section.take(key) {
                if value.is_empty() {
                    return Err(section.invalid(key));
                }
                // File values replace built-in defaults only. Clap still applies
                // the same parsers, argument precedence and environment overrides.
                cmd = cmd.mut_arg(id, |arg| {
                    if matches!(arg.get_action(), ArgAction::Append) {
                        arg.default_values(value.split(',').map(|s| s.trim().to_owned()))
                    } else {
                        arg.default_value(value.to_owned())
                    }
                });
            }
        }
        section.finish()?;
    }
    ini.finish()?;
    Ok(cmd)
}

const SERVER: Section = ("server", &[("bind", "bind")]);
