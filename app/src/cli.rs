//! Common command-line options for node applications.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::path::PathBuf;

#[derive(Debug, Default, PartialEq, Eq)]
pub enum Mode {
    #[default]
    Run,
    Check,
    Print,
    Help,
    Version,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Args {
    pub mode: Mode,
    pub config: Option<PathBuf>,
    pub data_dir: Option<PathBuf>,
    pub memory: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ParseError(String);

impl ParseError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ParseError {}

impl Args {
    /// Parse arguments after the executable name.
    pub fn parse(values: impl IntoIterator<Item = OsString>) -> Result<Self, ParseError> {
        Self::parse_with(values, |_, _| Ok(false))
    }

    /// In addition to common options, handle host-specific options through
    /// `extension`. Return true after handling an option (and consuming any
    /// values), false for unknown options, or an error for invalid input.
    /// The extension is called only for options the common parser does not know.
    pub fn parse_with(
        values: impl IntoIterator<Item = OsString>,
        mut extension: impl FnMut(
            &OsStr,
            &mut dyn Iterator<Item = OsString>,
        ) -> Result<bool, ParseError>,
    ) -> Result<Self, ParseError> {
        let mut values = values.into_iter();
        let mut args = Self::default();
        while let Some(arg) = values.next() {
            match arg.to_str() {
                Some("--config") => {
                    set_path(&mut args.config, values.next(), "--config")?;
                }
                Some("--data-dir") => {
                    set_path(&mut args.data_dir, values.next(), "--data-dir")?;
                }
                Some("--check-config") => args.set_mode(Mode::Check)?,
                Some("--print-config") => args.set_mode(Mode::Print)?,
                Some("--help" | "-h") => args.set_mode(Mode::Help)?,
                Some("--version" | "-V") => args.set_mode(Mode::Version)?,
                Some("--memory") => {
                    if args.memory {
                        return Err(ParseError::new("repeated --memory"));
                    }
                    args.memory = true;
                }
                _ if arg.as_encoded_bytes().starts_with(b"-") => {
                    if !extension(&arg, &mut values)? {
                        return Err(ParseError::new(format!("unknown option {arg:?}")));
                    }
                }
                _ => set_path(&mut args.config, Some(arg), "configuration path")?,
            }
        }
        Ok(args)
    }

    fn set_mode(&mut self, mode: Mode) -> Result<(), ParseError> {
        if self.mode != Mode::Run {
            return Err(ParseError::new("choose one command"));
        }
        self.mode = mode;
        Ok(())
    }
}

fn set_path(
    path: &mut Option<PathBuf>,
    value: Option<OsString>,
    flag: &str,
) -> Result<(), ParseError> {
    if path.is_some() {
        return Err(ParseError::new(format!("repeated {flag}")));
    }
    let value = value
        .filter(|value| !value.is_empty() && !value.as_encoded_bytes().starts_with(b"-"))
        .ok_or_else(|| ParseError::new(format!("missing path for {flag}")))?;
    *path = Some(value.into());
    Ok(())
}
