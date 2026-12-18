//! Explicit server-owned user to group mapping; no process-global effective user.
//! Scope must surround a synchronous request dispatch, never an async suspension.
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    io,
    path::Path,
    rc::Rc,
};
#[derive(Clone, Debug, Default)]
pub struct Groups {
    users: BTreeMap<String, BTreeSet<String>>,
}
#[derive(Clone)]
struct Subject {
    user: String,
    groups: BTreeSet<String>,
}
thread_local! {static SUBJECT:RefCell<Option<Subject>>=const{RefCell::new(None)};}
struct Scope {
    previous: Option<Subject>,
    _thread: std::marker::PhantomData<Rc<()>>,
}
impl Drop for Scope {
    fn drop(&mut self) {
        SUBJECT.with(|s| *s.borrow_mut() = self.previous.take());
    }
}
fn valid(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 255
        && !value
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || matches!(c, ':' | ',' | '#'))
}
fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "invalid explicit user/group mapping",
    )
}
impl Groups {
    pub fn from_map(users: BTreeMap<String, Vec<String>>) -> io::Result<Self> {
        if users.len() > 100_000 {
            return Err(invalid());
        }
        let mut result = BTreeMap::new();
        for (user, groups) in users {
            if !valid(&user) || groups.len() > 256 || groups.iter().any(|g| !valid(g)) {
                return Err(invalid());
            }
            let len = groups.len();
            let groups: BTreeSet<_> = groups.into_iter().collect();
            if groups.len() != len {
                return Err(invalid());
            }
            result.insert(user, groups);
        }
        Ok(Self { users: result })
    }
    /// UTF-8 lines `USER GROUP1 GROUP2 ...`. `USER` alone gives no groups.
    /// Empty lines and whole-line # comments are ignored. Duplicates fail closed.
    pub fn from_file(path: impl AsRef<Path>) -> io::Result<Self> {
        use io::Read;
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take((8 << 20) + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > 8 << 20 {
            return Err(invalid());
        }
        let source = String::from_utf8(bytes).map_err(|_| invalid())?;
        let mut users = BTreeMap::new();
        for line in source.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let mut parts = line.split_whitespace();
            let user = parts.next().ok_or_else(invalid)?.to_owned();
            let groups = parts.map(str::to_owned).collect();
            if users.insert(user, groups).is_some() {
                return Err(invalid());
            }
        }
        Self::from_map(users)
    }
    /// Missing users have no group memberships. Nested calls and panic unwinding
    /// restore the previous subject. Invalid user strings receive no memberships.
    pub fn with_user<R>(&self, user: &str, f: impl FnOnce() -> R) -> R {
        let subject = Subject {
            user: user.into(),
            groups: self.users.get(user).cloned().unwrap_or_default(),
        };
        let previous = SUBJECT.with(|s| s.replace(Some(subject)));
        let _scope = Scope {
            previous,
            _thread: std::marker::PhantomData,
        };
        f()
    }
}
pub(crate) fn is_member(user: &str, group: &str) -> bool {
    SUBJECT.with(|s| {
        s.borrow()
            .as_ref()
            .is_some_and(|s| s.user == user && s.groups.contains(group))
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn nested_scope_panic_and_threads_do_not_leak() {
        let groups = Groups::from_map(BTreeMap::from([
            ("alice".into(), vec!["staff".into(), "ops".into()]),
            ("bob".into(), vec!["users".into()]),
        ]))
        .unwrap();
        assert!(!is_member("alice", "staff"));
        groups.with_user("alice", || {
            assert!(is_member("alice", "staff"));
            assert!(!is_member("bob", "staff"));
            groups.with_user("bob", || {
                assert!(is_member("bob", "users"));
                assert!(!is_member("alice", "staff"));
            });
            assert!(is_member("alice", "staff"));
            std::thread::spawn(|| assert!(!is_member("alice", "staff")))
                .join()
                .unwrap();
        });
        let _ = std::panic::catch_unwind(|| groups.with_user("alice", || panic!("unwind")));
        assert!(!is_member("alice", "staff"));
        groups.with_user("unknown", || assert!(!is_member("unknown", "staff")));
    }
    #[test]
    fn malformed_mapping_rejected() {
        for groups in [
            vec!["staff".into(), "staff".into()],
            vec!["bad:group".into()],
        ] {
            assert!(Groups::from_map(BTreeMap::from([("alice".into(), groups)])).is_err());
        }
    }
}
