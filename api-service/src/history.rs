use std::sync::Arc;

use base::state::StateRead;
use chain::{ChainBlock, ChainConfig, ChainReader, ForkRead, StableBlocks};
use engine::receipts::BlockReceipts;
use hacash_api::{encoded_len, Output};
use serde_json::{json, Value};
use std::cell::{Cell, RefCell};
use sys::{errc, errf, Ret, ToHex};

use crate::{ChainQuery, Query};

enum Source<'a, C: ChainConfig> {
    Stable(&'a StableBlocks<'a, C>),
    Head(&'a ForkRead<'a, C::Engine>),
}

/// A stable scan holds the published prefix even if a new head arrives.
pub struct History<'a, C: ChainConfig> {
    source: Source<'a, C>,
    pub(crate) reader: &'a ChainReader<C>,
    revision: Cell<Option<([u8; 16], u64)>>,
    first_retained: Cell<Option<u64>>,
    extension: Option<ExtensionCheck>,
    policy: chain_policy::ChainPolicy,
    last_block: RefCell<Option<(u64, ChainBlock<C>)>>,
    recent: RefCell<Vec<(u64, Option<Arc<BlockReceipts>>)>>,
    pub latest: u64,
    pub stable: u64,
    pub end: u64,
}

#[derive(serde::Serialize)]
struct Anchor {
    height: u64,
    hash: String,
}

#[derive(serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum Coverage {
    Unstable,
    NotCollected,
    Collected,
    Declarations,
}

/// How the next page identifies the receipt whose generation must match.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ReceiptCursor {
    None,
    Height,
    Index,
}

pub struct ScanRange {
    pub start: u64,
    pub offset: usize,
    pub stop: u64,
    pub end: u64,
}

impl<C: ChainConfig> History<'_, C> {
    fn anchor(&self, h: u64) -> Ret<Anchor> {
        let hash = match &self.source {
            Source::Stable(view) => view.hash(h)?,
            Source::Head(view) => view.block_hash_at_height(h)?,
        }
        .ok_or_else(|| errc("not_found", format!("block {h} unavailable")))?;
        Ok(Anchor {
            height: h,
            hash: hash.as_ref().to_hex(),
        })
    }
    pub(crate) fn context(&self) -> Ret<Value> {
        // A stable view does not claim a tip from another canonical snapshot.
        let mut context = json!({"stable":self.anchor(self.stable)?});
        if matches!(self.source, Source::Head(_)) {
            context["head"] = json!(self.anchor(self.end)?);
        }
        Ok(context)
    }
    /// Attach an optional view to a single result, including unstable reads
    /// which returned before a requested scan could validate its marker.
    pub fn single(&self, q: &Query, route: &str, mut v: Value) -> Ret<Output> {
        if q.get("resume").is_some() {
            return Err(errc(
                "cursor_invalidated",
                "the requested scan cannot be resumed",
            ));
        }
        if q.include("context") {
            let mut context = self.context()?;
            let available = v["available"]
                .as_bool()
                .or_else(|| v["receipt"]["available"].as_bool());
            let coverage = match (v["unstable"].as_bool(), available) {
                (Some(true), _) => Some(Coverage::Unstable),
                (_, Some(true)) => Some(Coverage::Collected),
                (_, Some(false)) => Some(Coverage::NotCollected),
                _ if route == "/transfer" => Some(Coverage::Declarations),
                _ => None,
            };
            if let Some(c) = coverage {
                context["coverage"] = json!(c);
            }
            v["context"] = context;
        }
        Ok(Output::Json(v))
    }
    // Bound sparse scans even when no rows match. A selected block outside
    // the confirmed prefix is distinct from an empty result.
    pub fn scan_range(&self, q: &Query, single: Option<u64>) -> Ret<Option<ScanRange>> {
        let (start, offset) = q.scan_cursor(single)?;
        if single.is_some_and(|h| h != start || h > self.latest) {
            if q.get("resume").is_some() {
                return Err(errc("cursor_invalidated", "scan position changed"));
            }
            return Err(errf!("invalid block height or cursor"));
        }
        if single.is_some() && q.flag("confirm")? && start > self.stable {
            return Ok(None);
        }
        let end = single.unwrap_or(q.parse("end_height")?.unwrap_or(self.end).min(self.end));
        Ok(Some(ScanRange {
            start,
            offset,
            stop: end.min(start.saturating_add(511)),
            end,
        }))
    }

    pub fn block(&self, h: u64) -> Ret<ChainBlock<C>> {
        if let Some((height, block)) = self.last_block.borrow().as_ref() {
            if *height == h {
                return Ok(block.clone());
            }
        }
        let block = match &self.source {
            Source::Stable(view) => view.block(h)?,
            Source::Head(view) => view.typed_block_at_height(h)?,
        }
        .ok_or_else(|| errf!("block {h} unavailable"))?;
        self.last_block.replace(Some((h, block.clone())));
        Ok(block)
    }
    // A pinned chain view does not freeze the separately prunable receipt DB.
    // Check once per request, including continuations, without pinning a writer.
    fn finish<T>(&self, result: Ret<T>) -> Ret<T> {
        if let Some((rev, floor)) = self.revision.get() {
            let (now, next) = self.reader.receipt_revision()?;
            if now != rev
                || next < floor
                || self.first_retained.get().is_some_and(|first| first <= next)
            {
                return Err(errc(
                    chain::codes::READ_ROOT_CHANGED,
                    "receipt data changed during read",
                ));
            }
        }
        result
    }
    pub fn receipts(&self, h: u64) -> Ret<Option<Arc<BlockReceipts>>> {
        // Keep the current and previous record so a continuation is bound to
        // the same ordinal space as the emitted rows, even during log pruning.
        let mut recent = self.recent.borrow_mut();
        if let Some((_, record)) = recent.iter().find(|(height, _)| *height == h) {
            return Ok(record.clone());
        }
        let corrupt =
            |e: sys::Error| errc("receipt_corrupt", format!("receipt at height {h}: {e}"));
        if h <= self.stable && h != 0 {
            let (_, floor) = match self.revision.get() {
                Some(stamp) => stamp,
                None => {
                    let stamp = self.reader.receipt_revision()?;
                    self.revision.set(Some(stamp));
                    stamp
                }
            };
            // Storage may already have rolled its window before the new stable
            // root is published. A stamp taken in that gap cannot detect it
            // by comparing revisions at the end of the request.
            if let Source::Stable(view) = &self.source {
                if h <= floor {
                    view.check_receipt_window(h)?;
                }
            }
            if h > floor {
                self.first_retained
                    .set(Some(self.first_retained.get().unwrap_or(h).min(h)));
            }
        }
        let record = match &self.source {
            Source::Stable(view) => view.receipts(h),
            Source::Head(view) => view.receipts_at_height(h),
        }
        .map_err(|e| {
            if e.is(engine::codes::STORAGE_CORRUPT) || e.is(sys::codes::INVALID_FORMAT) {
                corrupt(e)
            } else {
                e
            }
        })?;
        if let Some(r) = &record {
            let block = self.block(h)?;
            crate::receipt_check::validate_with_extensions(
                block.hash(),
                &block.block().txs,
                r,
                self.policy.context(),
                self.extension,
            )
            .map_err(corrupt)?;
        }
        if recent.len() >= 2 {
            recent.remove(0);
        }
        recent.push((h, record.clone()));
        Ok(record)
    }
}

/// Return true for a recognized extension version after checking its payload.
pub type ExtensionCheck =
    fn(&engine::receipts::Event, chain_policy::DecodeContext<'_>) -> Ret<bool>;

pub fn read_history<C: ChainConfig, T>(
    r: &ChainReader<C>,
    stable: bool,
    read: impl FnOnce(&History<'_, C>, &dyn StateRead) -> Ret<T>,
) -> Ret<T> {
    read_history_checked(r, stable, None, read)
}

pub fn read_history_checked<C: ChainConfig, T>(
    r: &ChainReader<C>,
    stable: bool,
    extension: Option<ExtensionCheck>,
    read: impl FnOnce(&History<'_, C>, &dyn StateRead) -> Ret<T>,
) -> Ret<T> {
    if stable {
        let view = r.stable_blocks()?;
        let end = view.tip().height;
        let history = History {
            reader: r,
            revision: Cell::new(None),
            first_retained: Cell::new(None),
            extension,
            recent: RefCell::default(),
            policy: r.codec().address_policy(),
            last_block: RefCell::default(),
            source: Source::Stable(&view),
            latest: r.head()?.height,
            stable: end,
            end,
        };
        let result = view.with_state(|state| read(&history, state));
        history.finish(result)
    } else {
        r.read_canonical(|head, state| {
            let latest = head.tip().height;
            let history = History {
                reader: r,
                revision: Cell::new(None),
                first_retained: Cell::new(None),
                extension,
                recent: RefCell::default(),
                policy: r.codec().address_policy(),
                last_block: RefCell::default(),
                source: Source::Head(head),
                latest,
                stable: head.stable_height(),
                end: latest,
            };
            history.finish(read(&history, state))
        })
    }
}

impl<C: ChainConfig> History<'_, C> {
    /// Opt in with include=context. The original cursor continues to be the
    /// position. The resume marker binds that position to a particular view.
    pub fn paged(
        &self,
        q: &Query,
        route: &str,
        end: u64,
        receipts: ReceiptCursor,
        size: usize,
        scan: impl FnOnce(u64, crate::PageBudget) -> Ret<Output>,
    ) -> Ret<Output> {
        if !q.include("context") && q.get("resume").is_none() {
            return scan(end, size.into());
        }
        let invalid = || {
            errc(
                "cursor_invalidated",
                "scan context changed; restart from the affected height",
            )
        };
        let supplied = q.get("resume");
        let anchor = if let Some(token) = supplied {
            let (h, _) = token.split_once('.').ok_or_else(invalid)?;
            h.parse::<u64>()
                .ok()
                .filter(|h| *h <= end)
                .ok_or_else(invalid)?
        } else {
            end
        };
        let hash = self.anchor(anchor)?.hash;
        let filters =
            q.0.iter()
                .filter(|(k, _)| {
                    !matches!(k.as_str(), "cursor" | "index" | "limit" | "size" | "resume")
                })
                .collect::<std::collections::BTreeMap<_, _>>();
        let fingerprint = sys::calculate_hash(json!([route, filters]).to_string()).to_hex();
        let cursor_key = if receipts == ReceiptCursor::Index {
            "index"
        } else {
            "cursor"
        };
        let token = |position: &str| -> Ret<String> {
            let generation = if receipts != ReceiptCursor::None {
                let h = if receipts == ReceiptCursor::Index {
                    anchor
                } else {
                    position
                        .split(':')
                        .next()
                        .and_then(|n| n.parse().ok())
                        .ok_or_else(invalid)?
                };
                if h > anchor {
                    return Err(invalid());
                }
                self.receipts(h)?
                    .map(|r| sys::calculate_hash(r.encode()).to_hex())
            } else {
                None
            };
            Ok(resume_marker(
                anchor,
                &hash,
                &fingerprint,
                position,
                generation.as_deref(),
            ))
        };
        if let Some(expected) = supplied {
            if token(q.get(cursor_key).ok_or_else(invalid)?)? != expected {
                return Err(invalid());
            }
        }
        let mut context = json!({"target_height":anchor,"anchor_hash":hash,"filter_id":fingerprint,
            "order":if route=="/block/list" {q.get("order").unwrap_or("asc")}else{"asc"}, "start":q.get(cursor_key),
            "resume":null});
        context["view"] = self.context()?;
        if matches!(route, "/transfer" | "/diamond/inscription") {
            context["coverage"] = json!(Coverage::Declarations);
        }
        let overhead = encoded_len(&context) + r#","scan":"#.len();
        // Replace JSON null with the quoted token only when the page
        // actually has a successor. The token is height + dot + 64 hex digits.
        let budget = crate::PageBudget::with_continuation(
            size.checked_sub(overhead)
                .ok_or_else(|| errf!("size too small"))?,
            anchor.to_string().len() + 1 + 64 + 2 - 4,
        );
        let out = scan(anchor, budget)?;
        let Output::Json(mut page) = out else {
            return Ok(out);
        };
        context["resume"] = match &page["next_cursor"] {
            Value::Null => Value::Null,
            Value::String(position) => json!(token(position)?),
            n => json!(token(&n.to_string())?),
        };
        page["scan"] = context;
        Ok(Output::Json(page))
    }
}

fn resume_marker(
    anchor: u64,
    hash: &str,
    filter: &str,
    cursor: &str,
    generation: Option<&str>,
) -> String {
    let digest = sys::calculate_hash(json!([anchor, hash, filter, cursor, generation]).to_string());
    format!("{anchor}.{}", digest.to_hex())
}
