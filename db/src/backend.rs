use std::fmt;
use std::str::FromStr;

use sys::{Error, Ret, errc};

/// Backend for both databases in the persistent layout.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Backend {
    LevelDb,
    Redb,
}

impl Backend {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::LevelDb => "leveldb",
            Self::Redb => "redb",
        }
    }

    pub fn require_available(self) -> Ret<()> {
        let available = match self {
            Self::LevelDb => cfg!(feature = "leveldb"),
            Self::Redb => cfg!(feature = "redb"),
        };
        if !available {
            return Err(errc(
                "database_backend_unavailable",
                format!(
                    "database backend {self} is unavailable in this build; enable the {self} feature"
                ),
            ));
        }
        Ok(())
    }
}

impl FromStr for Backend {
    type Err = Error;

    fn from_str(value: &str) -> Ret<Self> {
        match value {
            "leveldb" => Ok(Self::LevelDb),
            "redb" => Ok(Self::Redb),
            _ => Err(errc("database_backend_invalid", "expected leveldb or redb")),
        }
    }
}

impl fmt::Display for Backend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
