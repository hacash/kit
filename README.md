# Hacash node toolkit

The host passes a [runtime](runtime/README.md) to `App::new`. The [transport](transport/README.md) owns framing, connection slots and backpressure. [hacash-net](net/src/lib.rs) uses the supplied network driver for listening, dialing and handshakes. Select the executor, timers and TCP implementation once for each app. The default mainnet binary and the [independent example](adapters/runtime-async/src/lib.rs) make this choice outside the toolkit.

To check these boundaries run `bash ../fullnodetest/scripts/verify-runtime.sh`. It copies just the library sources into an isolated directory, checks their dependency trees, then adds the external tests with the alternate runtime.

[api-service](api-service/src/lib.rs) shares chain queries, history, transaction input and event helpers between node and HVM routes. Import `ChainQuery` for chain-specific methods on `Query`. The [node-api](api/src/lib.rs) package owns node routes.

[Page](api-service/src/page.rs) supplies the chain height to the generic page budget.
Start with `node_api::routes()` to install the [node response policy](api/src/response.rs)
for transaction errors, v2 HTTP statuses, recovery hints and `x-next-height`.
The policy also applies to extension routes registered on that router.

Start with [Node::open_with_pool](node/src/node/mod.rs) to see how a local chain, transaction pool and head notifications fit together. Compare the generic interfaces with the [mainnet bindings](../fullnode/mainnet/src/lib.rs). Import `node::Node`, `chain::Chain` and `engine::Engine` from their respective crates. Enable `execute` for live execution.

| Layer | Interfaces | Implementation |
| --- | --- | --- |
| Node | [NodeConfig](node/src/node/config.rs) · [Network interfaces](node/src/network/interface.rs) | [LocalChain](node/src/node/local_chain.rs) shares read views and serializes writes. [Submission](node/src/node/submit/mod.rs) coordinates pool updates and broadcasts. |
| Chain | [ChainConfig and ChainApi](chain/src/chain/config.rs) · [BlockValidator](chain/src/validation/validator.rs) · [AdmissionHooks](chain/src/validation/admission.rs) | [Candidate evaluation](chain/src/chain/evaluate.rs) checks validity and admission. [Fork selection](chain/src/fork_tree/selection.rs) chooses the head. [History](chain/src/fork_tree/history.rs) reads from the captured branch. |
| Engine | [EngineConfig and ExecutionConfig](engine/src/config/mod.rs) · [State views](engine/src/state/mod.rs) · [Storage](engine/src/storage/mod.rs) | [Engine](engine/src/engine/mod.rs) verifies storage identity. [execute_block](engine/src/engine/block.rs) derives candidate state from the parent snapshot. |

Generic chains can use `engine/execute` without enabling `protocol/mainnet`. From this directory, inspect the selected protocol features with `cargo tree -p node --features execute -e features -i protocol`. [ExecutionConfig::tx_rules](engine/src/config/mod.rs) supplies chain-specific standard transaction rules. The engine retains the shared transaction accounting and rollback flow.

## Why a pooled transaction leaves balances unchanged

1. [HTTP operations](api/src/operations/routes.rs) read [TxInput](api-service/src/input.rs) and decode it through [ChainCodec](chain/src/chain/codec.rs). [TxPrecheck](chain/src/chain/config.rs) tracks transaction identity separately from the fee-inclusive relay identity.
2. [NodeTransactions::submit_transaction](node/src/transactions/submit.rs) applies [PoolPolicy](node/src/transactions/policy.rs). The [chain reader](chain/src/chain/reader/trial.rs) pins the parent and [Trial](engine/src/engine/trial.rs) accumulates successful transactions in temporary state. That state is discarded when the trial ends.
3. [TxPool](txpool/src/lib.rs) defines storage. [MemTxPool](txpool/src/memory.rs) orders, limits and replaces entries. [Relay](node/src/network/relay.rs) makes a separate forwarding decision.
4. [Packing](node/src/transactions/packing.rs) selects candidates. [Maintenance](node/src/transactions/maintenance.rs) revisits the pool after head changes. The [trial tests](../fullnode/mainnet/tests/trial/execution.rs) cover rollback and draft invalidation.

## From block submission to confirmation

1. [Chain::submit_and_checkpoint](chain/src/sync/mod.rs) coordinates [static checks](chain/src/chain/prepare.rs) and [parent selection and admission](chain/src/chain/submit.rs).
2. [evaluate_candidate](chain/src/chain/evaluate.rs) pins parent state and history for [validation](chain/src/validation/mod.rs) and [block execution](engine/src/engine/block.rs). The engine owns [transaction rollback](engine/src/overlay/transaction.rs). The chain selects [block lifecycle hooks](engine/src/config/mod.rs).
3. Valid blocks join a [branch](chain/src/fork_tree/branch.rs) before [head selection](chain/src/fork_tree/selection.rs). Compare the [head, stable block and checkpoint](chain/src/fork_tree/positions.rs). [Checkpointing](chain/src/chain/checkpoint.rs) prepares, writes and publishes state. [Commit receipts](chain/src/checkpoint_commit.rs) identify storage jobs. [Transaction receipts](engine/src/receipts.rs) describe execution.
4. [Finality policy](chain/src/chain/boot.rs) advances the stable root. [Stable readers](chain/src/chain/reader/stable.rs) pin the published prefix. [Publication tests](../fullnodetest/kit-tests/chain/tests/fork_tree/publication.rs) cover concurrent reads, failed commits, reopening and pruning.

[Local admission](chain/src/validation/admission.rs) can delay a candidate. Follow the [deferral data](chain/src/validation/deferred.rs) into the [retry path](chain/src/chain/deferred.rs). The [block validator](chain/src/validation/validator.rs) enforces consensus.

## Simulate a signed transaction

With `execute` enabled, [engine::simulation::execute_tx](engine/src/simulation.rs) runs a sealed transaction on a caller-owned overlay with normal pending validation. An applied attempt returns the draft, logs and gas usage. A rejected attempt returns the original `sys::Error` with its full `u16` code and any logs that survived nested rollbacks. A fatal error invalidates the draft.

For an isolated in-memory chain, call `Memory::fork` to open each draft. Settle block budgets and fees before calling `Memory::publish`. Cloning the head pins a read view. Publication returns ordered changes with old and new values, leaving pinned views unchanged.

## Source map

| Task | Reading order |
| --- | --- |
| Service lifecycle | [App](app/src/app.rs) → [ServiceTask](app/src/service.rs) → [Shutdown](app/src/shutdown.rs) |
| Recovery | [Backend selection](db/src/storage.rs) → [Version directories](db/src/persistent/mod.rs) → [BootStore](db/src/persistent/boot.rs) → [Branch recovery](chain/src/chain/recovery/mod.rs) |
| Key-value storage | [Shared contracts](../base/sys/src/kv.rs) · [Engine re-exports](engine/src/storage/mod.rs) · [LevelDB](db/leveldb/src/lib.rs) · [redb](db/src/redb_backend.rs) · [Backend tests](../fullnodetest/kit-tests/db/src/persistent/tests.rs) |
| Persistence | [Delta](engine/src/state/delta.rs) → [Version step](engine/src/state/version/mod.rs) → [Batch](engine/src/storage/batch.rs) → [Publication](engine/src/persistence/publish.rs) → [Split storage](engine/src/storage/split/commit_batch.rs) |
| Online snapshot | [State export](engine/src/storage/split/snapshot.rs) → [Local stream](db/src/online.rs) → [HCS1 fields](db/src/online/fields.rs) · [Streaming tests](../fullnodetest/kit-tests/db/src/online/tests.rs) |
| Peer discovery | [Address exchange](net/src/peers/discovery.rs) → [Candidate indexes](net/src/peers/candidates.rs) → [Handshake admission](net/src/peers/admission.rs) · [Selection tests](../fullnodetest/kit-tests/net/src/peers/tests.rs) |
| Message delivery | [Handshake](net/src/handshake.rs) → [Queue](net/src/workers/queue.rs) → [Session codec](net/src/message_codec/session.rs) → [Message](node/src/network/message.rs) → [Ingress](node/src/network/inbox/ingress.rs) → [Event loop](node/src/network/router/event_loop.rs) → [Routing](node/src/network/router/routing.rs) |
| Connection retirement | [Inbox](node/src/network/inbox/mod.rs) removes queued work in order and releases [capacity](node/src/network/inbox/capacity.rs) after unlocking. [Tests](../fullnodetest/kit-tests/node/src/network/inbox/tests.rs) cover source ID reuse and in-flight messages. |
| Synchronization | [Common ancestor](node/src/network/router/ancestor.rs) → [Download](node/src/network/router/download/mod.rs) → [Ordered application](node/src/network/router/apply.rs) → [Parallel checks](chain/src/sync/pipeline.rs) → [Scheduling](chain/src/sync/scheduler.rs) |
| Indexing | [Indexer](chain/src/indexer/mod.rs) → [Startup](chain/src/indexer/service.rs) → [Subscriptions](chain/src/indexer/subscription.rs) |
| HTTP queries | [Routes](../base/api/src/http/mod.rs) → [Pagination](../base/api/src/query.rs) → [Node queries](api/src/node_routes.rs) → [Events](api/src/events.rs) |
| Custom chains | [Sample actions](../fullnodetest/kit-tests/chain/tests/leaf/mod.rs) → [Configuration](../fullnodetest/kit-tests/chain/tests/leaf/config.rs) → [Validation probes](../fullnodetest/kit-tests/chain/tests/leaf/probes.rs) → [Node extensions](../fullnodetest/kit-tests/node/tests/local_extensions.rs) |

## In-memory data structures

| Path | Ownership and ordering | Regression tests |
| --- | --- | --- |
| [Transaction pool](txpool/src/memory.rs) | One lock covers the transaction ID index and each group's priority list. Equal bids stay in arrival order. [Maintenance](node/src/transactions/maintenance.rs) checks the fee-inclusive hash before deleting a version. | [Replacement, capacity and pagination](../fullnodetest/kit-tests/node/tests/txpool.rs) |
| [Fork statistics](chain/src/fork_tree/stats.rs) | Recent blocks and fee samples share one newest-first range. A cache hit on a live branch must match the block hash. Publication rechecks the head and stable root. | [Reselection and recovery](../fullnodetest/kit-tests/chain/tests/fork_tree/submission.rs) |
| [In-memory commits](engine/src/commit.rs) | A batch starts from a shared [ordered tree](engine/src/persist_map.rs). Inserts reuse exclusive nodes and copy the path through shared subtrees. Older snapshots keep their own view. | [Pinned generations](../fullnodetest/kit-tests/engine/tests/persist_map.rs) |
| [Simulation](engine/src/simulation.rs) | A [nested scope](engine/src/state/memory.rs) can move its entire map into an empty parent. Publishing the final delta returns the replaced values in key order, including deletions. | [Checkpoint and rollback](../fullnodetest/kit-tests/engine/tests/version_chain.rs) |

## Configuring a chain

Select the action set in `ProtocolTypes` and bind its transaction extension in `ExecutionConfig`. The engine calls `bind_execution` once on startup and `new_extension` once per transaction. Use `begin_block` for block and trial drafts and `end_block` for settlement on full blocks. A detached `Trial::with_draft` call drops all changes after the closure returns.

The [Leaf chain](../fullnodetest/kit-tests/chain/tests/leaf/config.rs) uses `()` for both shared resources and transaction extensions. Its engine accepts version 0. Mainnet binds HVM and accepts versions 0, 1 and 5.

Implement `EngineConfig::address_policy` on the chain configuration. Each bit enables one literal address version from 0 through 19. `ChainPolicy::from_bits(9, Signer::Version(0)).unwrap()` admits versions 0 and 3 and assigns signing to version 0. Applications can inject a custom `SignerPolicy` and bind their own execution extension. Opening the engine captures one immutable snapshot for genesis validation, execution and codecs. The engine includes admission, signer and extension identities in `params_digest()`. The digest does not change block hashes, the genesis identity or the peer handshake.

Use the engine or `ChainCodec` for network input. For local transactions call `builder.finalize(codec.address_policy().context())?` and handle the result of `codec.bind_tx(tx)?`. Sealed transactions cache signer-dependent fee calculations. When policies differ, decode their wire bytes again with the receiving chain’s codec. The [two-engine test](../fullnodetest/kit-tests/chain/tests/exec_leaf.rs) covers decoding, local admission and execution.

Derived fields and actions propagate the context automatically. For custom codecs containing addresses, implement `Decode<DecodeContext>` (both `decode` and `validate`) and `FromJSON<DecodeContext>`. Pass the context through nested readers and JSON values. Only policy-independent values can use `()`.

When the prelude is known, use `NodeTransactions::pack_with_prelude` and reserve its slot and bytes. Put that same prelude at index zero. Ordinary pool admission and `pack_with` do not anticipate its effects.

Pass a confirmation depth to `Chain::boot` or use `Finality::External(ParentBind)` with a verified local height and hash. On a fresh chain use genesis. Retain or reload the latest valid anchor across rebuilds. A new state version cannot detect a stale canonical anchor alone.

After verifying settlement, call `Node::confirm_external` once the target is canonical. Duplicate confirmations are safe. Confirmation does not select a branch. Fixed-depth nodes reject this call.

Chain ID zero uses a v2 handshake. Nonzero IDs require v3 with a big-endian u32 ID appended to VERSION. Peers advertising kind 255 in both VERSION frames exchange a fixed [80-byte Status](node/src/network/status.rs). The [TCP adapter](net/src/message_codec/status.rs) handles legacy queries and 78-byte (v2) or 82-byte (v3) replies for all other sessions. Custom transports set both the genesis hash and `Status.chain_id`.

### Node message interface

The [messaging layer](node/src/network/mod.rs) serves Hacash and structurally compatible sidechains and L2s. Each Node binds to one chain with single-parent blocks, consecutive heights and a canonical head selected by Chain. The object layer defines `Message`, `MessageCodec` and `NodeHandler`. The TCP adapter implements `MessageCodec` and `Network` and owns connection management, scheduling and per-source deduplication.

The [transport contracts](node/src/network/interface.rs) use a fresh `SourceId` for each connection. Call `on_connected(source, capabilities)` first and `on_disconnected` on close. Pass an optional borrowed `IngressLease` to `on_notice` and `on_request`. On `IngressError::Full`, retry the original notice or returned reply handle with the same lease. Bind incoming sealed bytes to the receiving chain's codec.

Each endpoint sends one `Notice::Status` on connection. Node drops earlier business messages. It disconnects incompatible peers and waits up to 10 seconds by default for the first Status. A validated Status lasts until disconnect. There is no periodic refresh.

`Network::request` returns a [future](node/src/network/request.rs) on admission. The future distinguishes `RequestError::Remote(Failure)` from `RequestError::Transport(NetworkError)`. Dropping the future cancels the wait. Node retries `SendError::Full` without penalizing the source. Progress deadlines apply while waiting for an admitted request. The receiver gets a `ReplyOnce` that is consumed on successful admission. Each download range has its own future and budget. Ranges may complete out of order and are applied in chain order. The [TCP session](net/src/message_codec/calls.rs) owns request IDs, unnumbered replies and zero-ID parent lookups.

Ancestor discovery requests the inclusive range from head to stable root in descending order. Negotiated limits or short replies can require additional pages. A node at genesis starts downloading at height 1.

[Messages](node/src/network/message.rs) supply priority, retained size and an optional deduplication key. `Network::broadcast` accepts only a checked `Broadcast` containing a transaction or block. The transport chooses recipients, respects negotiated capabilities and remembers the source before invoking the callback. Use `Network::send` for directed messages. `disconnect` ends one session. The TCP adapter resolves `ban` to the handshake key and keeps it in memory for the requested duration.

The [shared contract](../fullnodetest/kit-tests/node/tests/support/network_contract.rs) runs against both the memory transport and a loopback TCP session. Run it with `python3 ../fullnodetest/scripts/test-workspace.py kit test --locked -p node -p hacash-net network_contract`.

The [memory transport](../fullnodetest/kit-tests/node/tests/local_extensions/memory.rs) runs the production router against independent in-memory chains and pools. Run it from this workspace with `python3 ../fullnodetest/scripts/test-workspace.py kit test --offline --locked -p node --features execute --test local_extensions memory`.

Implement [WireExtension](net/src/message_codec/mod.rs) with unique chain-wide kinds in `101..=254`. Peers negotiate their intersection. Assign a new kind for incompatible payloads. Use `Service::send_extension` and `NetworkPolicy::receive_extension`.

## Tests

Run from this workspace with sibling dependencies checked out. The last command builds native LevelDB support.

```sh
python3 ../fullnodetest/scripts/test-workspace.py kit test --locked --workspace
python3 ../fullnodetest/scripts/test-workspace.py kit test --locked -p engine -p chain -p node --features execute
python3 ../fullnodetest/scripts/test-workspace.py kit test --locked -p engine -p chain -p node --no-default-features
cargo test --locked --manifest-path ../fullnodetest/Cargo.toml -p fullnode-tests --test suite
python3 ../fullnodetest/scripts/test-workspace.py kit test --locked --workspace --all-features
```

## Running a full node

Enable [app/full-node](app/README.md) for shared recovery, index readiness, networking, service supervision and shutdown. The [kit-only integration test](../fullnodetest/kit-tests/app/tests/full_node.rs) runs two independently persisted peers and exercises startup failure cleanup.
