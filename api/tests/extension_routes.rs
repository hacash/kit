//! Compile check: all shared routes must accept the same arbitrary network extension.
use api::{EventProfile, TxInput, Wallet};
use base::{action::ActionDescribe, ActionOf};
use chain::ChainConfig;
use node::{
    network::{BlockAnnouncements, ExtensionObject},
    transactions::NodeTransactions,
    LocalChain, Node, NodeConfig,
};
use std::sync::Arc;

#[allow(dead_code)]
fn register<C, N, X>(
    node: Arc<Node<N>>,
    txs: Arc<NodeTransactions<C, X>>,
    blocks: BlockAnnouncements<LocalChain<C, X>>,
    input: Arc<TxInput<C>>,
    wallet: Wallet<C, X>,
) where
    C: ChainConfig + 'static,
    ActionOf<C::Engine>: ActionDescribe,
    X: ExtensionObject,
    N: NodeConfig<Chain = LocalChain<C, X>> + 'static,
{
    let mut routes = api::routes();
    let events = EventProfile::default();
    api::status(
        &mut routes,
        node.clone(),
        1,
        events,
        100,
        || 0,
        |_, _, _| Ok(Default::default()),
    );
    api::pool(&mut routes, txs.clone(), 100);
    api::submit_block(&mut routes, node.clone(), Some(blocks), None);
    api::transactions::register(
        &mut routes,
        node.reader().clone(),
        txs.clone(),
        |_| None,
        100,
        events,
    );
    api::operations::register(&mut routes, node, txs, input, wallet, events, |_| None);
}
