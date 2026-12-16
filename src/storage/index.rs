//! Byte-ordered B+ tree. Internal fences are owned copies of the smallest
//! key in each non-first child. Values exist only in the leaves. Interval
//! traversal prunes whole subtrees and continues in order via the parent stack.
const FANOUT: usize = 32;
const MIN: usize = FANOUT / 2;

enum Node<V> {
    Leaf(Vec<(Vec<u8>, V)>),
    Branch {
        fences: Vec<Vec<u8>>,
        children: Vec<Node<V>>,
    },
}

impl<V> Node<V> {
    fn first(&self) -> &[u8] {
        match self {
            Self::Leaf(items) => &items[0].0,
            Self::Branch { children, .. } => children[0].first(),
        }
    }

    fn width(&self) -> usize {
        match self {
            Self::Leaf(items) => items.len(),
            Self::Branch { children, .. } => children.len(),
        }
    }

    fn fences(children: &[Self]) -> Vec<Vec<u8>> {
        children
            .iter()
            .skip(1)
            .map(|child| child.first().to_vec())
            .collect()
    }

    fn branch(children: Vec<Self>) -> Self {
        Self::Branch {
            fences: Self::fences(&children),
            children,
        }
    }

    fn split_if_full(&mut self, splits: &mut u64) -> Option<Self> {
        if self.width() <= FANOUT {
            return None;
        }
        *splits += 1;
        let cut = self.width() / 2;
        Some(match self {
            Self::Leaf(items) => Self::Leaf(items.split_off(cut)),
            Self::Branch { children, fences } => {
                let right = children.split_off(cut);
                *fences = Self::fences(children);
                Self::branch(right)
            }
        })
    }

    fn get(&self, key: &[u8]) -> Option<&V> {
        match self {
            Self::Leaf(items) => items
                .binary_search_by(|(k, _)| k.as_slice().cmp(key))
                .ok()
                .map(|i| &items[i].1),
            Self::Branch { children, fences } => {
                children[fences.partition_point(|k| k.as_slice() <= key)].get(key)
            }
        }
    }

    fn insert(&mut self, key: Vec<u8>, value: V, splits: &mut u64) -> (bool, Option<Self>) {
        let added = match self {
            Self::Leaf(items) => match items.binary_search_by(|(k, _)| k.cmp(&key)) {
                Ok(i) => {
                    items[i].1 = value;
                    false
                }
                Err(i) => {
                    items.insert(i, (key, value));
                    true
                }
            },
            Self::Branch { children, fences } => {
                let i = fences.partition_point(|k| k <= &key);
                let (added, sibling) = children[i].insert(key, value, splits);
                if let Some(sibling) = sibling {
                    fences.insert(i, sibling.first().to_vec());
                    children.insert(i + 1, sibling);
                }
                // A new key smaller than the parent fence would have been
                // routed to the previous child, so existing fences stay valid.
                added
            }
        };
        (added, self.split_if_full(splits))
    }

    fn remove(&mut self, key: &[u8], merges: &mut u64) -> bool {
        match self {
            Self::Leaf(items) => match items.binary_search_by(|(k, _)| k.as_slice().cmp(key)) {
                Ok(i) => {
                    items.remove(i);
                    true
                }
                Err(_) => false,
            },
            Self::Branch { children, fences } => {
                let i = fences.partition_point(|k| k.as_slice() <= key);
                if !children[i].remove(key, merges) {
                    return false;
                }
                if children[i].width() < MIN && children.len() > 1 {
                    let left = i.saturating_sub(1);
                    let sibling = children.remove(left + 1);
                    match (&mut children[left], sibling) {
                        (Self::Leaf(a), Self::Leaf(mut b)) => a.append(&mut b),
                        (
                            Self::Branch {
                                children: a,
                                fences: af,
                            },
                            Self::Branch {
                                children: mut b, ..
                            },
                        ) => {
                            a.append(&mut b);
                            *af = Self::fences(a);
                        }
                        _ => unreachable!("all leaves have the same depth"),
                    }
                    // If the sibling was too full for a merge, redistribute.
                    let mut redistribution = 0;
                    if let Some(right) = children[left].split_if_full(&mut redistribution) {
                        children.insert(left + 1, right);
                    } else {
                        *merges += 1;
                    }
                }
                *fences = Self::fences(children);
                true
            }
        }
    }

    fn visit<E>(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        f: &mut impl FnMut(&[u8], &V) -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            Self::Leaf(items) => {
                let first = items.partition_point(|(k, _)| k.as_slice() < start);
                for (key, value) in &items[first..] {
                    if end.is_some_and(|upper| key.as_slice() >= upper) {
                        break;
                    }
                    f(key, value)?;
                }
            }
            Self::Branch { children, fences } => {
                let first = fences.partition_point(|k| k.as_slice() <= start);
                for (i, child) in children.iter().enumerate().skip(first) {
                    if i > 0 && end.is_some_and(|upper| fences[i - 1].as_slice() >= upper) {
                        break;
                    }
                    child.visit(start, end, f)?;
                }
            }
        }
        Ok(())
    }
}

pub(super) struct Tree<V> {
    root: Node<V>,
    pub len: usize,
    /// Sum over live leaf keys, maintained without an extra tree walk.
    pub key_bytes: usize,
    pub splits: u64,
    pub merges: u64,
}

impl<V> Tree<V> {
    pub fn new() -> Self {
        Self {
            root: Node::Leaf(Vec::new()),
            len: 0,
            key_bytes: 0,
            splits: 0,
            merges: 0,
        }
    }

    pub fn get(&self, key: &[u8]) -> Option<&V> {
        self.root.get(key)
    }

    pub fn put(&mut self, key: Vec<u8>, value: V) {
        let key_len = key.len();
        let (added, sibling) = self.root.insert(key, value, &mut self.splits);
        if added {
            self.len += 1;
            self.key_bytes += key_len;
        }
        if let Some(sibling) = sibling {
            let left = std::mem::replace(&mut self.root, Node::Leaf(Vec::new()));
            self.root = Node::branch(vec![left, sibling]);
        }
    }

    pub fn delete(&mut self, key: &[u8]) {
        if !self.root.remove(key, &mut self.merges) {
            return;
        }
        self.len -= 1;
        self.key_bytes -= key.len();
        if let Node::Branch { children, .. } = &mut self.root {
            if children.len() == 1 {
                self.root = children.remove(0);
            }
        }
    }

    pub fn visit<E>(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        mut f: impl FnMut(&[u8], &V) -> Result<(), E>,
    ) -> Result<(), E> {
        self.root.visit(start, end, &mut f)
    }
}

impl<V> Tree<V> {
    pub fn layout(&self, limit: usize) -> Vec<super::IndexNode> {
        fn walk<V>(node: &Node<V>, level: usize, limit: usize, out: &mut Vec<super::IndexNode>) {
            if out.len() >= limit {
                return;
            }
            let id = out.len();
            out.push(super::IndexNode {
                id,
                level,
                leaf: matches!(node, Node::Leaf(_)),
                children: vec![],
                used: node.width(),
                capacity: FANOUT,
            });
            if let Node::Branch { children, .. } = node {
                for child in children {
                    let child_id = out.len();
                    if child_id >= limit {
                        break;
                    }
                    out[id].children.push(child_id);
                    walk(child, level + 1, limit, out);
                }
            }
        }
        let mut out = vec![];
        walk(&self.root, 0, limit, &mut out);
        out
    }
}
