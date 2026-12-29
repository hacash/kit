//! Chain-specific selectors for the shared query parser.
use crate::Query;
use field::Hash;
use sys::{errf, Ret};

pub fn hash_from_hex(s: &str) -> Ret<Hash> {
    sys::fixed_from_hex(s.as_bytes()).map(Hash::from)
}

pub trait ChainQuery {
    fn coins(&self, default: &str) -> Ret<(String, Vec<u64>)>;
    fn unit(&self) -> Ret<&str>;
    fn tx_id(&self) -> Ret<Option<Hash>>;
    fn hash(&self) -> Ret<Option<Hash>>;
    fn scan_cursor(&self, height: Option<u64>) -> Ret<(u64, usize)>;
}

impl ChainQuery for Query {
    fn coins(&self, default: &str) -> Ret<(String, Vec<u64>)> {
        let mut coins = self.get("coinkind").unwrap_or(default).to_ascii_lowercase();
        if coins == "all" || coins.is_empty() {
            coins = "hsda".into();
        }
        let mut serials = Vec::new();
        if let Some((prefix, rest)) = coins.split_once("a(") {
            let (ids, suffix) = rest
                .split_once(')')
                .ok_or_else(|| errf!("invalid asset filter"))?;
            for id in ids.split(',') {
                serials.push(
                    id.trim()
                        .parse()
                        .map_err(|_| errf!("invalid asset serial"))?,
                );
            }
            coins = format!("{prefix}a{suffix}");
        }
        if !coins.chars().all(|c| "hsda,;| ".contains(c)) {
            return Err(errf!("invalid coinkind"));
        }
        Ok((coins, serials))
    }
    fn unit(&self) -> Ret<&str> {
        let u = self.get("unit").unwrap_or("fin");
        if matches!(u, "fin" | "mei" | "zhu" | "shuo" | "ai" | "miao")
            || u.parse::<u8>().is_ok_and(|v| v > 0)
        {
            Ok(u)
        } else {
            Err(errf!("invalid unit"))
        }
    }
    fn tx_id(&self) -> Ret<Option<Hash>> {
        if self.get("hash").is_some() {
            return Err(sys::errc("invalid_selector", "select a transaction by id"));
        }
        self.get("id").map(hash_from_hex).transpose()
    }

    fn hash(&self) -> Ret<Option<Hash>> {
        self.get("hash").map(hash_from_hex).transpose()
    }
    fn scan_cursor(&self, height: Option<u64>) -> Ret<(u64, usize)> {
        let Some(cursor) = self.get("cursor") else {
            return Ok((height.unwrap_or(1), 0));
        };
        let (h, i) = cursor.split_once(':').unwrap_or((cursor, "0"));
        Ok((
            h.parse().map_err(|_| errf!("invalid cursor height"))?,
            i.parse().map_err(|_| errf!("invalid cursor ordinal"))?,
        ))
    }
}
