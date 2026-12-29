use std::collections::BTreeMap;
use std::sync::Mutex;

use base::types::BlockHeader;
use field::Hash;
use sys::{errc, Rerr, Ret};

use crate::state::ParentBind;
use crate::{codes, commit};

use super::{uncertain, BlockDB, DBRead, DBWrite, StateDB};

pub(super) mod checked;

const BLOCK: u8 = 1;
const INDEX: u8 = 2;
const CURSOR: &[u8] = b"_block.cursor";

pub struct KvBlockDB {
    db: Box<dyn StateDB>,
    writer: Mutex<()>,
}

impl KvBlockDB {
    pub fn new(db: Box<dyn StateDB>) -> Self {
        Self {
            db,
            writer: Mutex::new(()),
        }
    }

    fn write(
        &self,
        bodies: &[(u64, Hash, &[u8])],
        selection: Option<(ParentBind, &[(u64, Hash)], bool)>,
    ) -> Rerr {
        let _writer = self.writer.lock().map_err(|_| {
            errc(
                codes::COMMIT_UNCERTAIN,
                "block database writer failed; reopen storage",
            )
        })?;
        let mut unique = BTreeMap::new();
        for &(height, hash, body) in bodies {
            if height == 0 || header(body, codes::COMMIT_REJECTED)?.height != height {
                return Err(errc(codes::COMMIT_REJECTED, "block body has wrong height"));
            }
            if unique
                .insert(hash, (height, body))
                .is_some_and(|old| old != (height, body))
            {
                return Err(errc(
                    codes::STORAGE_CORRUPT,
                    "conflicting bodies for one block hash",
                ));
            }
        }
        let read = self.db.snapshot()?;
        let old_tip = cursor(read.as_ref())?;
        // Only the physical keys need ownership. The input and cursor bytes
        // remain live until the backend has consumed the entire batch.
        let mut rows = Vec::new();
        let tip_bytes;
        for (&hash, &(height, body)) in &unique {
            let key = block_key(&hash);
            if let Some(existing) = read.get(&key)? {
                let old_height = header(&existing, codes::STORAGE_CORRUPT)?.height;
                commit::check_body_conflict(Some((old_height, &existing)), height, body)?;
            } else {
                rows.push((key, Some(body)));
            }
        }
        if let Some((base, canonical, truncate)) = selection {
            if base.height > old_tip
                || (base.height != 0
                    && indexed_hash(read.as_ref(), base.height)? != Some(base.block_hash))
            {
                return Err(errc(
                    codes::STORAGE_CORRUPT,
                    "canonical block base does not match the index",
                ));
            }
            let mut previous = base;
            for &(height, ref hash) in canonical {
                if previous.height.checked_add(1) != Some(height) {
                    return Err(errc(
                        codes::COMMIT_REJECTED,
                        "noncontiguous canonical block path",
                    ));
                }
                let block_header = if let Some(&(_, body)) = unique.get(hash) {
                    header(body, codes::COMMIT_REJECTED)?
                } else if let Some(checked) = checked::take(self, hash) {
                    checked
                } else {
                    let body = read.get(&block_key(hash))?.ok_or_else(|| {
                        errc(codes::COMMIT_REJECTED, "canonical block body is missing")
                    })?;
                    header(&body, codes::STORAGE_CORRUPT)?
                };
                if block_header.height != height || block_header.prev_hash != previous.block_hash {
                    return Err(errc(
                        codes::COMMIT_REJECTED,
                        "canonical body does not extend the preceding block",
                    ));
                }
                let existing = indexed_hash(read.as_ref(), height)?;
                if height <= old_tip && !truncate && existing != Some(*hash) {
                    return Err(errc(
                        codes::STORAGE_CORRUPT,
                        "replayed block conflicts with canonical index",
                    ));
                }
                if existing != Some(*hash) {
                    rows.push((height_key(height), Some(hash.as_ref())));
                }
                previous = ParentBind {
                    height,
                    block_hash: *hash,
                };
            }
            let tip = if truncate {
                previous.height
            } else {
                old_tip.max(previous.height)
            };
            if tip < old_tip {
                for height in tip + 1..=old_tip {
                    if indexed_hash(read.as_ref(), height)?.is_none() {
                        return Err(errc(codes::STORAGE_CORRUPT, "gap in canonical block index"));
                    }
                    rows.push((height_key(height), None));
                }
            }
            if tip != old_tip {
                tip_bytes = tip.to_be_bytes();
                rows.push((CURSOR.to_vec(), Some(tip_bytes.as_slice())));
            }
        }
        if rows.is_empty() {
            return Ok(());
        }
        if read.get(CURSOR)?.is_none() && !rows.iter().any(|(key, _)| key.as_slice() == CURSOR) {
            rows.push((CURSOR.to_vec(), Some(&[0; 8])));
        }
        drop(read);
        let writes: Vec<_> = rows
            .iter()
            .map(|(key, value)| DBWrite { key, value: *value })
            .collect();
        self.db
            .write_sync(&writes)
            .map_err(|error| uncertain("block database sync", error))
    }
}

impl BlockDB for KvBlockDB {
    fn flush(&self) -> Rerr {
        self.db.flush()
    }

    fn get(&self, hash: &Hash) -> Ret<Option<(u64, Vec<u8>)>> {
        self.db
            .get(&block_key(hash))?
            .map(|body| {
                let intro = header(&body, codes::STORAGE_CORRUPT)?;
                checked::remember(self, *hash, intro);
                Ok((intro.height, body))
            })
            .transpose()
    }

    fn is_empty(&self) -> Ret<bool> {
        self.db.snapshot()?.is_empty()
    }

    fn write_sync(&self, bodies: &[(u64, Hash, &[u8])]) -> Rerr {
        self.write(bodies, None)
    }

    fn canonical_tip(&self) -> Ret<Option<u64>> {
        Ok(Some(cursor(self.db.snapshot()?.as_ref())?))
    }

    fn canonical_hash(&self, height: u64) -> Ret<Option<Hash>> {
        indexed_hash(self.db.snapshot()?.as_ref(), height)
    }

    fn load_canonical(&self, height: u64, hash: &Hash) -> Ret<Option<(u64, sys::Bytes)>> {
        let read = self.db.snapshot()?;
        if indexed_hash(read.as_ref(), height)? != Some(*hash) {
            return Err(errc(
                codes::STORAGE_CORRUPT,
                "replay hash does not match canonical index",
            ));
        }
        read.get(&block_key(hash))?
            .map(|body| {
                let stored = header(&body, codes::STORAGE_CORRUPT)?.height;
                Ok((stored, sys::Bytes::from_vec(body)))
            })
            .transpose()
    }

    fn write_canonical_sync(
        &self,
        bodies: &[(u64, Hash, &[u8])],
        base: ParentBind,
        canonical: &[(u64, Hash)],
        truncate: bool,
    ) -> Rerr {
        self.write(bodies, Some((base, canonical, truncate)))
    }
}

fn header(body: &[u8], code: &'static str) -> Ret<BlockHeader> {
    let (header, _) = BlockHeader::read_intro(body)
        .map_err(|error| errc(code, format!("invalid stored block intro: {error}")))?;
    if header.height == 0 {
        return Err(errc(code, "genesis must not be stored as a body"));
    }
    Ok(header)
}

fn block_key(hash: &Hash) -> Vec<u8> {
    let mut key = Vec::with_capacity(33);
    key.push(BLOCK);
    key.extend_from_slice(hash.as_ref());
    key
}

fn height_key(height: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(9);
    key.push(INDEX);
    key.extend_from_slice(&height.to_be_bytes());
    key
}

fn indexed_hash(read: &dyn DBRead, height: u64) -> Ret<Option<Hash>> {
    if height == 0 {
        return Ok(None);
    }
    read.get(&height_key(height))?
        .map(|bytes| {
            let value: [u8; 32] = bytes
                .try_into()
                .map_err(|_| errc(codes::STORAGE_CORRUPT, "malformed canonical block index"))?;
            Ok(Hash::from(value))
        })
        .transpose()
}

fn cursor(read: &dyn DBRead) -> Ret<u64> {
    let tip = match read.get(CURSOR)? {
        Some(bytes) => u64::from_be_bytes(
            bytes
                .try_into()
                .map_err(|_| errc(codes::STORAGE_CORRUPT, "malformed canonical block cursor"))?,
        ),
        None => {
            if !read.is_empty()? {
                return Err(errc(
                    codes::STORAGE_CORRUPT,
                    "missing canonical cursor in nonempty block store",
                ));
            }
            return Ok(0);
        }
    };
    if tip > field::Uint5::MAX {
        return Err(errc(
            codes::STORAGE_CORRUPT,
            "canonical block cursor exceeds wire height",
        ));
    }
    if tip == 0 {
        let mut indexed = false;
        read.scan_prefix(&[INDEX], &mut |_, _| indexed = true)?;
        if indexed {
            return Err(errc(
                codes::STORAGE_CORRUPT,
                "zero canonical cursor with indexed blocks",
            ));
        }
    } else if indexed_hash(read, tip)?.is_none() {
        return Err(errc(
            codes::STORAGE_CORRUPT,
            "canonical cursor has no indexed block",
        ));
    }
    Ok(tip)
}
