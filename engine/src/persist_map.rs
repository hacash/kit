//! Persistent ordered map with structural sharing (safe Rust, no extra
//! crate). Clone is an `Arc` root bump; insert/delete path-copy O(log n)
//! nodes. Used by the incremental delta backend so a commit never clones
//! the live row map. Within a batch, writes reuse exclusive paths.

use std::cmp::Ordering as KeyOrder;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Node allocations performed by insert/delete (diagnostics / tests).
#[doc(hidden)]
pub static PERSIST_NODE_ALLOCS: AtomicU64 = AtomicU64::new(0);

/// A copied search path shares the original rows, including large values.
/// The key and value occupy one allocation with an explicit split point.
#[derive(Clone, Debug)]
struct Row {
    bytes: Arc<[u8]>,
    split: usize,
}

impl Row {
    fn new(key: &[u8], value: &[u8]) -> Self {
        Self {
            bytes: [key, value].concat().into(),
            split: key.len(),
        }
    }

    fn key(&self) -> &[u8] {
        &self.bytes[..self.split]
    }

    fn value(&self) -> &[u8] {
        &self.bytes[self.split..]
    }
}

#[derive(Debug)]
struct Node {
    row: Row,
    left: Option<Arc<Node>>,
    right: Option<Arc<Node>>,
    height: u32,
}

impl Node {
    fn new(row: Row, left: Option<Arc<Node>>, right: Option<Arc<Node>>) -> Arc<Self> {
        PERSIST_NODE_ALLOCS.fetch_add(1, Ordering::Relaxed);
        let height = 1 + height_of(&left).max(height_of(&right));
        Arc::new(Node {
            row,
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
    let new_right = Node::new(node.row.clone(), left.right.clone(), node.right.clone());
    Node::new(left.row.clone(), left.left.clone(), Some(new_right))
}

fn rotate_left(node: &Node) -> Arc<Node> {
    let right = node.right.as_ref().expect("rotate_left needs right");
    let new_left = Node::new(node.row.clone(), node.left.clone(), right.left.clone());
    Node::new(right.row.clone(), Some(new_left), right.right.clone())
}

fn rebalance(node: Arc<Node>) -> Arc<Node> {
    let bal = balance_of(&node);
    if bal > 1 {
        let left = node.left.as_ref().unwrap();
        if balance_of(left) < 0 {
            let new_left = rotate_left(left);
            let rebuilt = Node::new(node.row.clone(), Some(new_left), node.right.clone());
            return rotate_right(&rebuilt);
        }
        return rotate_right(&node);
    }
    if bal < -1 {
        let right = node.right.as_ref().unwrap();
        if balance_of(right) > 0 {
            let new_right = rotate_right(right);
            let rebuilt = Node::new(node.row.clone(), node.left.clone(), Some(new_right));
            return rotate_left(&rebuilt);
        }
        return rotate_left(&node);
    }
    node
}

// Once a path reaches a shared subtree, every node below it belongs to
// the old version too. Copy only the search path, borrowing the rest.
fn copy_insert(node: Option<&Node>, key: &[u8], val: &[u8]) -> (Arc<Node>, bool) {
    let Some(node) = node else {
        return (Node::new(Row::new(key, val), None, None), true);
    };
    let (left, right, grew) = match key.cmp(node.row.key()) {
        KeyOrder::Less => {
            let (left, grew) = copy_insert(node.left.as_deref(), key, val);
            (Some(left), node.right.clone(), grew)
        }
        KeyOrder::Greater => {
            let (right, grew) = copy_insert(node.right.as_deref(), key, val);
            (node.left.clone(), Some(right), grew)
        }
        KeyOrder::Equal => {
            let updated = Node::new(Row::new(key, val), node.left.clone(), node.right.clone());
            return (updated, false);
        }
    };
    let updated = Node::new(node.row.clone(), left, right);
    (if grew { rebalance(updated) } else { updated }, grew)
}

// Within a batch, ancestors already copied by an earlier write can be
// edited directly. Return whether this write added a new key.
fn insert_in_place(slot: &mut Option<Arc<Node>>, key: &[u8], val: &[u8]) -> bool {
    let Some(node) = slot.as_mut().and_then(Arc::get_mut) else {
        let (root, grew) = copy_insert(slot.as_deref(), key, val);
        *slot = Some(root);
        return grew;
    };
    let branch = match key.cmp(node.row.key()) {
        KeyOrder::Less => &mut node.left,
        KeyOrder::Greater => &mut node.right,
        KeyOrder::Equal => {
            node.row = Row::new(key, val);
            return false;
        }
    };
    if !insert_in_place(branch, key, val) {
        return false;
    }
    node.height = 1 + height_of(&node.left).max(height_of(&node.right));
    *slot = slot.take().map(rebalance);
    true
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
    if key < n.row.key() {
        let left = remove_node(&n.left, key, shrank);
        if !*shrank {
            return Some(n.clone());
        }
        return Some(rebalance(Node::new(n.row.clone(), left, n.right.clone())));
    }
    if key > n.row.key() {
        let right = remove_node(&n.right, key, shrank);
        if !*shrank {
            return Some(n.clone());
        }
        return Some(rebalance(Node::new(n.row.clone(), n.left.clone(), right)));
    }
    *shrank = true;
    match (&n.left, &n.right) {
        (None, None) => None,
        (Some(left), None) => Some(left.clone()),
        (None, Some(right)) => Some(right.clone()),
        (Some(_), Some(right)) => {
            let succ = min_node(right);
            let mut dummy = false;
            let new_right = remove_node(&n.right, succ.row.key(), &mut dummy);
            Some(rebalance(Node::new(
                succ.row.clone(),
                n.left.clone(),
                new_right,
            )))
        }
    }
}

fn get_node<'a>(node: &'a Option<Arc<Node>>, key: &[u8]) -> Option<&'a [u8]> {
    let mut cur = node.as_ref();
    while let Some(n) = cur {
        match key.cmp(n.row.key()) {
            KeyOrder::Less => cur = n.left.as_ref(),
            KeyOrder::Greater => cur = n.right.as_ref(),
            KeyOrder::Equal => return Some(n.row.value()),
        }
    }
    None
}

fn visit_node(node: &Option<Arc<Node>>, f: &mut dyn FnMut(&[u8], &[u8])) {
    let Some(n) = node else { return };
    visit_node(&n.left, f);
    f(n.row.key(), n.row.value());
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
        let (root, grew) = copy_insert(self.root.as_deref(), &key, &val);
        Self {
            root: Some(root),
            len: self.len + usize::from(grew),
        }
    }

    pub(crate) fn insert_slices(&mut self, key: &[u8], val: &[u8]) {
        if insert_in_place(&mut self.root, key, val) {
            self.len += 1;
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
            map.insert_slices(&k, &v);
        }
        map
    }
}
