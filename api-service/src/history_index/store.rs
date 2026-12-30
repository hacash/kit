//! The checkpoint and all reward postings through its height are one atomic
//! batch. A different chain, a shorter restore or a damaged checkpoint starts
//! a new generation, so stale postings cannot leak into a replacement prefix.
use super::*;
use field::{Decode, Encode};
use std::collections::BTreeMap;
use std::hash::{BuildHasher, RandomState};
use sys::kv::{DBWrite, StateDB};

const META: &[u8] = b"history.checkpoint.v1";

#[derive(Clone)]
pub(super) struct Prefix {
    pub height: u64,
    pub hash: Hash,
    pub fees: ExactFees,
    generation: [u8; 8],
}

impl Prefix {
    fn empty(genesis: Hash) -> Self {
        Self {
            height: 0,
            hash: genesis,
            fees: ExactFees::default(),
            generation: RandomState::new().hash_one(genesis).to_be_bytes(),
        }
    }

    fn encode(&self, identity: (u32, Hash)) -> Vec<u8> {
        let mut raw = Vec::new();
        raw.extend_from_slice(&identity.0.to_be_bytes());
        raw.extend_from_slice(identity.1.as_ref());
        raw.extend_from_slice(&self.generation);
        raw.extend_from_slice(&self.height.to_be_bytes());
        raw.extend_from_slice(self.hash.as_ref());
        for fee in [&self.fees.paid, &self.fees.received, &self.fees.legacy_burn] {
            fee.encode_to(&mut raw);
        }
        raw.extend_from_slice(&sys::calculate_hash(&raw));
        raw
    }

    fn decode(raw: &[u8], identity: (u32, Hash)) -> Option<Self> {
        if raw.len() < 84 + 32 {
            return None;
        }
        let (data, check) = raw.split_at(raw.len() - 32);
        if check != sys::calculate_hash(data)
            || data[..4] != identity.0.to_be_bytes()
            || &data[4..36] != identity.1.as_ref()
        {
            return None;
        }
        let mut tail = &data[84..];
        let mut amount = || {
            let (a, n) = Amount::decode(tail, ()).ok()?;
            tail = &tail[n..];
            (!a.is_negative()).then_some(a)
        };
        let fees = ExactFees {
            paid: amount()?,
            received: amount()?,
            legacy_burn: amount()?,
        };
        if !tail.is_empty() {
            return None;
        }
        Some(Self {
            generation: data[36..44].try_into().ok()?,
            height: u64::from_be_bytes(data[44..52].try_into().ok()?),
            hash: Hash::from(<[u8; 32]>::try_from(&data[52..84]).ok()?),
            fees,
        })
    }
}

// Only memory chains use the in-process map. Most rewards have one position.
pub(super) enum Positions {
    One(u64),
    Many(Vec<u64>),
}

pub(super) enum Rewards {
    Disk(Box<dyn StateDB>),
    Memory(std::sync::RwLock<BTreeMap<Hash, Positions>>),
}

impl Rewards {
    pub fn open<C: ChainConfig>(r: &ChainReader<C>) -> Ret<(Self, Prefix)> {
        let identity = r.codec().identity();
        let empty = Prefix::empty(identity.1);
        let Some(db) = r.open_history_cache()? else {
            return Ok((Self::Memory(Default::default()), empty));
        };
        if let Some(raw) = db.get(META)? {
            if let Some(saved) = Prefix::decode(&raw, identity) {
                let stable = r.stable_blocks()?;
                if saved.height > 0 && stable.hash(saved.height)? == Some(saved.hash) {
                    return Ok((Self::Disk(db), saved));
                }
            }
            sys::notice!(
                "History cache checkpoint is stale or invalid. Rebuilding from canonical blocks."
            );
        }
        Ok((Self::Disk(db), empty))
    }

    pub fn publish(
        &self,
        identity: (u32, Hash),
        prefix: &Prefix,
        mut rows: Vec<(Hash, u64)>,
    ) -> Rerr {
        match self {
            Self::Memory(map) => {
                let mut index = map
                    .write()
                    .map_err(|_| failed("reward cache unavailable"))?;
                for (id, h) in rows {
                    index
                        .entry(id)
                        .and_modify(|v| match v {
                            Positions::One(first) => *v = Positions::Many(vec![*first, h]),
                            Positions::Many(list) => list.push(h),
                        })
                        .or_insert(Positions::One(h));
                }
                Ok(())
            }
            Self::Disk(db) => {
                // One sorted posting per ID per batch. Avoid reading or
                // rewriting old heights, including heavily reused coinbases.
                rows.sort_unstable();
                let mut groups = Vec::new();
                for group in rows.chunk_by(|a, b| a.0 == b.0) {
                    let mut key = [0; 48];
                    key[..8].copy_from_slice(&prefix.generation);
                    key[8..40].copy_from_slice(group[0].0.as_ref());
                    key[40..].copy_from_slice(&group[0].1.to_be_bytes());
                    let mut rest = Vec::with_capacity((group.len() - 1) * 8);
                    for (_, h) in &group[1..] {
                        rest.extend_from_slice(&h.to_be_bytes());
                    }
                    groups.push((key, rest));
                }
                let meta = prefix.encode(identity);
                let mut writes: Vec<_> = groups
                    .iter()
                    .map(|(key, value)| DBWrite {
                        key,
                        value: Some(value),
                    })
                    .collect();
                writes.push(DBWrite {
                    key: META,
                    value: Some(&meta),
                });
                db.write_sync(&writes)
            }
        }
    }

    pub fn flush(&self) -> Rerr {
        if let Self::Disk(db) = self {
            db.flush()?;
        }
        Ok(())
    }

    pub fn heights(&self, prefix: &Prefix, id: &Hash) -> Ret<Vec<u64>> {
        let mut hits = vec![];
        match self {
            Self::Memory(map) => {
                let index = map.read().map_err(|_| failed("reward cache unavailable"))?;
                match index.get(id) {
                    Some(Positions::One(h)) if *h <= prefix.height => hits.push(*h),
                    Some(Positions::Many(list)) => hits
                        .extend_from_slice(&list[..list.partition_point(|h| *h <= prefix.height)]),
                    _ => {}
                }
            }
            Self::Disk(db) => {
                let mut key = [0; 40];
                key[..8].copy_from_slice(&prefix.generation);
                key[8..].copy_from_slice(id.as_ref());
                db.snapshot()?.try_scan_prefix(&key, &mut |k, v| {
                    if k.len() != 48 || v.len() % 8 != 0 || v.len() >= super::BATCH as usize * 8 {
                        return Err(failed("invalid reward posting"));
                    }
                    for bytes in std::iter::once(&k[40..]).chain(v.chunks_exact(8)) {
                        let h = u64::from_be_bytes(bytes.try_into().unwrap());
                        // The database may already have committed a newer prefix.
                        if h > prefix.height {
                            break;
                        }
                        if h <= hits.last().copied().unwrap_or(0) {
                            return Err(failed("invalid reward height"));
                        }
                        hits.push(h);
                    }
                    Ok(())
                })?;
            }
        }
        Ok(hits)
    }
}
