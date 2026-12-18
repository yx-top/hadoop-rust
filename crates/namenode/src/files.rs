//! Mutations record the original value on first write. No mutable deref is
//! exposed, so inserts, removals and in-place updates share the same undo log.
use crate::namespace::Inode;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

type Inodes = BTreeMap<String, Inode>;
pub(crate) type Changes = BTreeMap<String, Option<Inode>>;

#[derive(Default, Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct Files {
    map: Inodes,
    #[serde(skip)]
    undo: Option<Changes>,
}

impl From<Inodes> for Files {
    fn from(map: Inodes) -> Self {
        Self { map, undo: None }
    }
}
impl std::ops::Deref for Files {
    type Target = Inodes;
    fn deref(&self) -> &Inodes {
        &self.map
    }
}
impl<'a> IntoIterator for &'a Files {
    type Item = (&'a String, &'a Inode);
    type IntoIter = std::collections::btree_map::Iter<'a, String, Inode>;
    fn into_iter(self) -> Self::IntoIter {
        self.map.iter()
    }
}
impl Files {
    pub fn begin(&mut self) {
        assert!(self.undo.is_none(), "nested namespace transaction");
        self.undo = Some(BTreeMap::new());
    }
    pub fn before(&self) -> &Changes {
        self.undo.as_ref().expect("namespace transaction required")
    }
    pub fn finish(&mut self, committed: bool) {
        let undo = self.undo.take().expect("namespace transaction required");
        if !committed {
            self.install(undo);
        }
    }
    pub fn install(&mut self, changes: Changes) {
        assert!(self.undo.is_none());
        for (path, value) in changes {
            if let Some(i) = value {
                self.map.insert(path, i);
            } else {
                self.map.remove(&path);
            }
        }
    }
    fn remember(&mut self, path: &str) {
        if let Some(undo) = &mut self.undo
            && !undo.contains_key(path)
        {
            undo.insert(path.to_owned(), self.map.get(path).cloned());
        }
    }
    pub fn get_mut(&mut self, path: &str) -> Option<&mut Inode> {
        self.remember(path);
        self.map.get_mut(path)
    }
    pub fn insert(&mut self, path: String, value: Inode) -> Option<Inode> {
        self.remember(&path);
        self.map.insert(path, value)
    }
    pub fn remove(&mut self, path: &str) -> Option<Inode> {
        self.remember(path);
        self.map.remove(path)
    }
    pub fn extend(&mut self, entries: impl IntoIterator<Item = (String, Inode)>) {
        for (path, i) in entries {
            self.insert(path, i);
        }
    }
    pub fn retain(&mut self, mut retain: impl FnMut(&String, &Inode) -> bool) {
        self.map.retain(|p, i| {
            if retain(p, i) {
                return true;
            }
            if let Some(undo) = &mut self.undo {
                undo.entry(p.clone()).or_insert_with(|| Some(i.clone()));
            }
            false
        });
    }
}
