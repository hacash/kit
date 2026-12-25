//! Persistent ordered map with structural sharing (safe Rust, no extra
//! crate). Clone is an `Arc` root bump; insert/delete path-copy O(log n)
//! nodes. Used by the incremental delta backend so a commit never clones
//! the live row map.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Node allocations performed by insert/delete (diagnostics / tests).
#[doc(hidden)]
pub static PERSIST_NODE_ALLOCS: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug)]
struct Node {
    key: Vec<u8>,
    val: Vec<u8>,
    left: Option<Arc<Node>>,
    right: Option<Arc<Node>>,
    height: u32,
}

impl Node {
    fn new(
        key: Vec<u8>,
        val: Vec<u8>,
        left: Option<Arc<Node>>,
        right: Option<Arc<Node>>,
    ) -> Arc<Self> {
        PERSIST_NODE_ALLOCS.fetch_add(1, Ordering::Relaxed);
        let height = 1 + height_of(&left).max(height_of(&right));
        Arc::new(Node {
            key,
            val,
            left,
            right,
            height,
        })
    }
}

fn height_of(node: &Option<Arc<Node>>) -> u32 {
    node.as_ref().map(|n| n.height).unwrap_or(0)
}

fn balance_of(node: &Node) -> i32 {
    height_of(&node.left) as i32 - height_of(&node.right) as i32
}

fn rotate_right(node: &Node) -> Arc<Node> {
    let left = node.left.as_ref().expect("rotate_right needs left");
    let new_right = Node::new(
        node.key.clone(),
        node.val.clone(),
        left.right.clone(),
        node.right.clone(),
    );
    Node::new(
        left.key.clone(),
        left.val.clone(),
        left.left.clone(),
        Some(new_right),
    )
}

fn rotate_left(node: &Node) -> Arc<Node> {
    let right = node.right.as_ref().expect("rotate_left needs right");
    let new_left = Node::new(
        node.key.clone(),
        node.val.clone(),
        node.left.clone(),
        right.left.clone(),
    );
    Node::new(
        right.key.clone(),
        right.val.clone(),
        Some(new_left),
        right.right.clone(),
    )
}

fn rebalance(node: Arc<Node>) -> Arc<Node> {
    let bal = balance_of(&node);
    if bal > 1 {
        let left = node.left.as_ref().unwrap();
        if balance_of(left) < 0 {
            let new_left = rotate_left(left);
            let rebuilt = Node::new(
                node.key.clone(),
                node.val.clone(),
                Some(new_left),
                node.right.clone(),
            );
            return rotate_right(&rebuilt);
        }
        return rotate_right(&node);
    }
    if bal < -1 {
        let right = node.right.as_ref().unwrap();
        if balance_of(right) > 0 {
            let new_right = rotate_right(right);
            let rebuilt = Node::new(
                node.key.clone(),
                node.val.clone(),
                node.left.clone(),
                Some(new_right),
            );
            return rotate_left(&rebuilt);
        }
        return rotate_left(&node);
    }
    node
}

fn insert_node(
    node: &Option<Arc<Node>>,
    key: &[u8],
    val: &[u8],
    grew: &mut bool,
) -> Option<Arc<Node>> {
    match node {
        None => {
            *grew = true;
            Some(Node::new(key.to_vec(), val.to_vec(), None, None))
        }
        Some(n) => {
            if key < n.key.as_slice() {
                let left = insert_node(&n.left, key, val, grew);
                Some(rebalance(Node::new(
                    n.key.clone(),
                    n.val.clone(),
                    left,
                    n.right.clone(),
                )))
            } else if key > n.key.as_slice() {
                let right = insert_node(&n.right, key, val, grew);
                Some(rebalance(Node::new(
                    n.key.clone(),
                    n.val.clone(),
                    n.left.clone(),
                    right,
                )))
            } else {
                *grew = false;
                Some(Node::new(
                    n.key.clone(),
                    val.to_vec(),
                    n.left.clone(),
                    n.right.clone(),
                ))
            }
        }
    }
}

fn min_node(node: &Arc<Node>) -> &Arc<Node> {
    let mut cur = node;
    while let Some(left) = cur.left.as_ref() {
        cur = left;
    }
    cur
}

fn remove_node(node: &Option<Arc<Node>>, key: &[u8], shrank: &mut bool) -> Option<Arc<Node>> {
    let Some(n) = node else {
        *shrank = false;
        return None;
    };
    if key < n.key.as_slice() {
        let left = remove_node(&n.left, key, shrank);
        if !*shrank {
            return Some(n.clone());
        }
        return Some(rebalance(Node::new(
            n.key.clone(),
            n.val.clone(),
            left,
            n.right.clone(),
        )));
    }
    if key > n.key.as_slice() {
        let right = remove_node(&n.right, key, shrank);
        if !*shrank {
            return Some(n.clone());
        }
        return Some(rebalance(Node::new(
            n.key.clone(),
            n.val.clone(),
            n.left.clone(),
            right,
        )));
    }
    *shrank = true;
    match (&n.left, &n.right) {
        (None, None) => None,
        (Some(left), None) => Some(left.clone()),
        (None, Some(right)) => Some(right.clone()),
        (Some(_), Some(right)) => {
            let succ = min_node(right);
            let mut dummy = false;
            let new_right = remove_node(&n.right, &succ.key, &mut dummy);
            Some(rebalance(Node::new(
                succ.key.clone(),
                succ.val.clone(),
                n.left.clone(),
                new_right,
            )))
        }
    }
}

fn get_node<'a>(node: &'a Option<Arc<Node>>, key: &[u8]) -> Option<&'a [u8]> {
    let mut cur = node.as_ref();
    while let Some(n) = cur {
        if key < n.key.as_slice() {
            cur = n.left.as_ref();
        } else if key > n.key.as_slice() {
            cur = n.right.as_ref();
        } else {
            return Some(n.val.as_slice());
        }
    }
    None
}

fn visit_node(node: &Option<Arc<Node>>, f: &mut dyn FnMut(&[u8], &[u8])) {
    let Some(n) = node else { return };
    visit_node(&n.left, f);
    f(n.key.as_slice(), n.val.as_slice());
    visit_node(&n.right, f);
}

/// Immutable ordered map. `Clone` shares the root.
#[derive(Clone, Debug, Default)]
pub struct PersistMap {
    root: Option<Arc<Node>>,
    len: usize,
}

impl PersistMap {
    pub fn new() -> Self {
        PersistMap { root: None, len: 0 }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        get_node(&self.root, key).map(|v| v.to_vec())
    }

    pub fn insert(&self, key: Vec<u8>, val: Vec<u8>) -> Self {
        let mut grew = false;
        let root = insert_node(&self.root, &key, &val, &mut grew);
        PersistMap {
            root,
            len: if grew { self.len + 1 } else { self.len },
        }
    }

    pub fn remove(&self, key: &[u8]) -> Self {
        let mut shrank = false;
        let root = remove_node(&self.root, key, &mut shrank);
        PersistMap {
            root,
            len: if shrank {
                self.len.saturating_sub(1)
            } else {
                self.len
            },
        }
    }

    pub fn apply(&self, key: Vec<u8>, val: Option<Vec<u8>>) -> Self {
        match val {
            Some(v) => self.insert(key, v),
            None => self.remove(&key),
        }
    }

    pub fn visit(&self, f: &mut dyn FnMut(&[u8], &[u8])) {
        visit_node(&self.root, f);
    }

    pub fn from_rows(rows: impl IntoIterator<Item = (Vec<u8>, Vec<u8>)>) -> Self {
        let mut map = PersistMap::new();
        for (k, v) in rows {
            map = map.insert(k, v);
        }
        map
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn persist_map_matches_btreemap_and_shares_unmodified_nodes() {
        let mut oracle = BTreeMap::new();
        let mut map = PersistMap::new();
        for i in 0..64u32 {
            let k = i.to_be_bytes().to_vec();
            let v = vec![i as u8; 3];
            oracle.insert(k.clone(), v.clone());
            map = map.insert(k, v);
        }
        let before = map.clone();
        let allocs_before = PERSIST_NODE_ALLOCS.load(Ordering::Relaxed);
        map = map.insert(7u32.to_be_bytes().to_vec(), b"xyz".to_vec());
        let allocs = PERSIST_NODE_ALLOCS.load(Ordering::Relaxed) - allocs_before;
        assert!(allocs < 32, "one update path-copied {allocs} nodes");
        oracle.insert(7u32.to_be_bytes().to_vec(), b"xyz".to_vec());
        map = map.remove(&3u32.to_be_bytes());
        oracle.remove(3u32.to_be_bytes().as_slice());

        let mut seen = BTreeMap::new();
        map.visit(&mut |k, v| {
            seen.insert(k.to_vec(), v.to_vec());
        });
        assert_eq!(seen, oracle);
        assert_eq!(
            before.get(&7u32.to_be_bytes()).as_deref(),
            Some(&[7u8, 7, 7][..])
        );
        assert_eq!(map.len(), oracle.len());
    }
}
