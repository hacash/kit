//! Derived from canonical bodies, independent of receipt collection and retention.
//! Share one instance among a node's routes. Only the immutable prefix is cached.
use base::types::{TxProtocol, TxRef, TxSign, TX_TYPE_3};
use base::ActionConf;
use chain::{ChainConfig, ChainReader, ForkRead};
use field::{Amount, Hash};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use sys::{errc, errf, Rerr, Ret};

#[derive(Clone, Default)]
pub struct ExactFees {
    pub paid: Amount,
    pub received: Amount,
    pub legacy_burn: Amount,
}

impl ExactFees {
    /// Use each execution position, including historical repeated IDs.
    pub fn with_block<A: ActionConf, P: TxSign>(&self, txs: &[TxRef<A, P>]) -> Ret<Self> {
        let mut next = self.clone();
        for t in txs.iter().skip(1) {
            let tx = t.tx();
            let paid = tx.fee();
            let got = tx.fee_got();
            next.paid = next.paid.add_exact(paid)?;
            next.received = next.received.add_exact(&got)?;
            if tx.ty() != TX_TYPE_3 && paid > &got {
                next.legacy_burn = next.legacy_burn.add_exact(&paid.sub_exact(&got)?)?;
            }
        }
        Ok(next)
    }
}

mod store;
use chain::indexer::{StableSubscription, StableWait};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use store::{Prefix, Rewards};

const BATCH: u64 = 8192;
// Only a bounded live tail may be read on the caller. No cache mutex is
// held while reading, decoding, joining a worker or doing database I/O.
const TAIL: u64 = 4;

fn failed(why: impl std::fmt::Display) -> sys::Error {
    errc("history_index_failed", why.to_string())
}

struct Published {
    prefix: Prefix,
    error: Option<String>,
}
struct Service {
    rewards: Rewards,
    state: Mutex<Published>,
    changes: StableSubscription,
    stopping: AtomicBool,
}

impl Service {
    fn publish_error(&self, error: impl std::fmt::Display) {
        if let Ok(mut state) = self.state.lock() {
            state.error = Some(error.to_string());
        }
    }

    fn catch_up<C: ChainConfig>(&self, r: &ChainReader<C>, from: &Prefix) -> Ret<Prefix> {
        let view = r.stable_blocks()?;
        let end = view.tip().height.min(from.height.saturating_add(BATCH));
        let mut next = from.clone();
        let mut rows = Vec::with_capacity((end - from.height) as usize);
        for h in from.height + 1..=end {
            if self.stopping.load(Ordering::Relaxed) {
                return Ok(from.clone());
            }
            let b = view
                .block(h)?
                .ok_or_else(|| errf!("missing stable block {h}"))?;
            if b.block().header.prev_hash != next.hash {
                return Err(errf!("disconnected stable block {h}"));
            }
            let txs = &b.block().txs;
            let reward = txs.first().ok_or_else(|| errf!("missing reward at {h}"))?;
            if txs.len() > 1 {
                next.fees = next.fees.with_block(txs)?;
            }
            rows.push((reward.id(), h));
            next.height = h;
            next.hash = b.hash();
        }
        if next.height > from.height {
            self.rewards.publish(r.codec().identity(), &next, rows)?;
        }
        if next.height == view.tip().height {
            self.rewards.flush()?;
        }
        Ok(next)
    }

    fn run<C: ChainConfig>(&self, r: ChainReader<C>, mut prefix: Prefix) {
        let mut retry = Duration::from_secs(1);
        while !self.stopping.load(Ordering::Relaxed) {
            if matches!(
                self.changes.wait_after(prefix.height, None),
                StableWait::Closed
            ) {
                break;
            }
            match self.catch_up(&r, &prefix) {
                Ok(next) => {
                    prefix = next;
                    retry = Duration::from_secs(1);
                    let Ok(mut state) = self.state.lock() else {
                        break;
                    };
                    state.prefix = prefix.clone();
                    state.error = None;
                }
                Err(e) => {
                    self.publish_error(format!("history after height {}: {e}", prefix.height));
                    // All queries see the same failure. Only the worker retries,
                    // independent of traffic, with a cancellable delay.
                    self.changes.wait_after(u64::MAX, Some(retry));
                    retry = (retry * 2).min(Duration::from_secs(60));
                }
            }
        }
    }
}

pub struct HistoryIndex<C: ChainConfig> {
    reader: ChainReader<C>,
    service: Result<Arc<Service>, String>,
    worker: Option<JoinHandle<()>>,
    genesis_reward: std::sync::OnceLock<Option<Hash>>,
    extension: Option<crate::ExtensionCheck>,
}

impl<C: ChainConfig> Drop for HistoryIndex<C> {
    fn drop(&mut self) {
        if let Ok(s) = &self.service {
            s.stopping.store(true, Ordering::Relaxed);
            s.changes.close();
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl<C: ChainConfig + 'static> HistoryIndex<C> {
    pub fn new(reader: ChainReader<C>) -> Arc<Self> {
        Self::start(reader, None)
    }

    pub fn with_extensions(reader: ChainReader<C>, check: crate::ExtensionCheck) -> Arc<Self> {
        Self::start(reader, Some(check))
    }

    pub fn read_history<T>(
        &self,
        stable: bool,
        read: impl FnOnce(&crate::History<'_, C>, &dyn base::state::StateRead) -> Ret<T>,
    ) -> Ret<T> {
        crate::read_history_checked(&self.reader, stable, self.extension, read)
    }

    fn start(reader: ChainReader<C>, extension: Option<crate::ExtensionCheck>) -> Arc<Self> {
        let mut worker = None;
        let service = (|| -> Ret<_> {
            let changes = reader.stable_changes()?.subscribe();
            let (rewards, prefix) = Rewards::open(&reader)?;
            let svc = Arc::new(Service {
                changes,
                rewards,
                stopping: AtomicBool::new(false),
                state: Mutex::new(Published {
                    prefix: prefix.clone(),
                    error: None,
                }),
            });
            let task = svc.clone();
            let r = reader.clone();
            worker = Some(
                std::thread::Builder::new()
                    .name("history-index".into())
                    .spawn(move || {
                        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            task.run(r, prefix)
                        }))
                        .is_err()
                        {
                            task.publish_error("history worker stopped");
                        }
                    })
                    .map_err(failed)?,
            );
            Ok(svc)
        })()
        .map_err(|e| e.to_string());
        Arc::new(Self {
            reader,
            service,
            worker,
            genesis_reward: Default::default(),
            extension,
        })
    }

    pub fn reader(&self) -> &ChainReader<C> {
        &self.reader
    }

    fn through(&self, stable: u64) -> Ret<(&Service, Prefix)> {
        let service = self.service.as_ref().map_err(failed)?;
        let state = service
            .state
            .lock()
            .map_err(|_| failed("history index unavailable"))?;
        if state.prefix.height > stable {
            return Err(errc(
                chain::codes::READ_ROOT_CHANGED,
                "stable history advanced",
            ));
        }
        if state.prefix.height < stable {
            if let Some(reason) = &state.error {
                return Err(failed(reason));
            }
            if stable - state.prefix.height > TAIL {
                return Err(errc(
                    "history_index_building",
                    "building the stable history index, retry later",
                ));
            }
        }
        Ok((service, state.prefix.clone()))
    }

    pub fn reward_heights(&self, view: &crate::History<'_, C>, id: &Hash) -> Ret<Vec<u64>> {
        if !self.reader.same_tree(view.reader) {
            return Err(failed("history view belongs to another chain"));
        }
        let (service, prefix) = self.through(view.stable)?;
        let mut hits = service.rewards.heights(&prefix, id).map_err(failed)?;
        // Height zero is the empty checkpoint sentinel on disk. Match the
        // configured prelude separately, preserving any later repeated IDs.
        if self.genesis_reward.get().is_none() {
            let genesis = view.block(0).map_err(history_error)?;
            let _ = self
                .genesis_reward
                .set(genesis.block().txs.first().map(|t| t.id()));
        }
        if self.genesis_reward.get() == Some(&Some(*id)) {
            hits.insert(0, 0);
        }
        for h in prefix.height + 1..=view.end {
            let b = view.block(h).map_err(history_error)?;
            if b.block().txs.first().is_some_and(|t| t.id() == *id) {
                hits.push(h);
            }
        }
        Ok(hits)
    }

    pub fn exact_fees(&self, head: &ForkRead<'_, C::Engine>) -> Ret<ExactFees> {
        if !self.reader.owns_view(head) {
            return Err(failed("fee view belongs to another chain"));
        }
        let (_, prefix) = self.through(head.stable_height())?;
        let mut fees = prefix.fees;
        for h in prefix.height + 1..=head.tip().height {
            let block = head
                .typed_block_at_height(h)
                .map_err(history_error)?
                .ok_or_else(|| failed(format!("missing block {h}")))?;
            fees = fees.with_block(&block.block().txs).map_err(failed)?;
        }
        Ok(fees)
    }
}

fn history_error(e: sys::Error) -> sys::Error {
    if chain::codes::is_read_race(&e) {
        e
    } else {
        failed(e)
    }
}
