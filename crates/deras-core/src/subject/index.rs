// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The patterns each stream captures, as a token trie.

use deras_proto::subject::{ONE, Pattern, REST, Subject};

/// The patterns the streams of one namespace capture, and which stream owns
/// each.
///
/// Two owners may never capture the same subject (PLAN 3): a pattern that
/// overlaps another owner's is refused with [`Overlap`]. One owner's own
/// patterns may overlap, as `orders.>` and `orders.eu` do. So every subject
/// has at most one owner, and [`capture`](Self::capture) finds it.
///
/// The patterns form a trie with one level per token. A capture walks the
/// subject's tokens once, takes a `>` it meets at once, and otherwise tries the
/// literal token before `*`. It visits each trie node at most once, does not
/// allocate, and its cost does not grow with the number of patterns that
/// cannot match: a namespace with thousands of patterns under distinct first
/// tokens costs one binary search per level. Literal children are kept in a
/// sorted vector rather than a hash map, so the index needs no random hash
/// seed (ADR 0002) and its order is the same on every node.
///
/// Changes are rare and run on the control plane, so inserting or removing
/// may take time linear in the size of the index.
///
/// ```
/// use deras_core::subject::SubjectIndex;
/// use deras_proto::subject::{Pattern, Subject};
///
/// let p = |name| Pattern::new(name).unwrap();
/// let mut streams = SubjectIndex::new();
/// streams.insert("orders", &[p("orders.>")]).unwrap();
/// streams.insert("metrics", &[p("metrics.*.cpu"), p("metrics.*.mem")]).unwrap();
///
/// assert_eq!(streams.capture(Subject::new("orders.eu.created")?), Some(&"orders"));
/// assert_eq!(streams.capture(Subject::new("metrics.h1.cpu")?), Some(&"metrics"));
/// assert_eq!(streams.capture(Subject::new("metrics.h1.disk")?), None);
///
/// // Another stream cannot take subjects the orders stream captures.
/// let overlap = streams.insert("audit", &[p("orders.eu.>")]).unwrap_err();
/// assert_eq!(overlap.existing, p("orders.>"));
/// assert_eq!(overlap.owner, "orders");
/// # Ok::<(), deras_proto::subject::SubjectError>(())
/// ```
#[derive(Debug)]
pub struct SubjectIndex<T> {
    root: Node<T>,
    len: usize,
}

/// A pattern that overlaps one another owner already captures.
///
/// The protocol reports it as `subject_overlap` (code 28).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "subject pattern {pattern} overlaps {existing}, which another stream captures; \
     two streams cannot capture the same subject, so narrow one of the patterns"
)]
#[non_exhaustive]
pub struct Overlap<T> {
    /// The pattern that was refused.
    pub pattern: Pattern,
    /// The pattern it overlaps.
    pub existing: Pattern,
    /// The owner of `existing`.
    pub owner: T,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Entry<T> {
    pattern: Pattern,
    owner: T,
}

#[derive(Debug)]
struct Node<T> {
    /// Children by literal token, sorted by token.
    literals: Vec<(Box<str>, Self)>,
    /// The child for `*`.
    one: Option<Box<Self>>,
    /// The pattern that ends at this node.
    end: Option<Entry<T>>,
    /// The pattern that ends with `>` after this node.
    rest: Option<Entry<T>>,
}

/// Splits off the first token of a name.
///
/// Tokens are short, so a plain scan beats the general searcher behind
/// `split_once`.
fn first_token(name: &str) -> (&str, Option<&str>) {
    match name.bytes().position(|b| b == b'.') {
        Some(dot) => (&name[..dot], Some(&name[dot + 1..])),
        None => (name, None),
    }
}

impl<T> Node<T> {
    const fn new() -> Self {
        Self {
            literals: Vec::new(),
            one: None,
            end: None,
            rest: None,
        }
    }

    fn is_empty(&self) -> bool {
        self.literals.is_empty() && self.one.is_none() && self.end.is_none() && self.rest.is_none()
    }

    fn literal(&self, token: &str) -> Option<&Self> {
        self.literals
            .binary_search_by(|(key, _)| (**key).cmp(token))
            .ok()
            .map(|i| &self.literals[i].1)
    }

    fn children(&self) -> impl Iterator<Item = &Self> {
        self.literals
            .iter()
            .map(|(_, child)| child)
            .chain(self.one.as_deref())
    }

    /// The entry that captures the rest of a subject from this node, where
    /// `rest` is `None` once every token is used.
    fn capture(&self, rest: Option<&str>) -> Option<&Entry<T>> {
        let Some(rest) = rest else {
            return self.end.as_ref();
        };
        // Every pattern that matches has the same owner, so the first one found
        // answers; `>` is found without going further.
        if let Some(entry) = &self.rest {
            return Some(entry);
        }
        let (token, tail) = first_token(rest);
        if let Some(entry) = self.literal(token).and_then(|child| child.capture(tail)) {
            return Some(entry);
        }
        self.one.as_deref().and_then(|child| child.capture(tail))
    }

    /// An entry of another owner that overlaps the rest of a pattern from
    /// this node.
    fn overlap(&self, rest: Option<&str>, owner: &T) -> Option<&Entry<T>>
    where
        T: Eq,
    {
        let Some(rest) = rest else {
            return foreign(self.end.as_ref(), owner);
        };
        // A `>` here overlaps anything with at least one more token.
        if let Some(entry) = foreign(self.rest.as_ref(), owner) {
            return Some(entry);
        }
        let (token, tail) = first_token(rest);
        match token {
            REST => self.children().find_map(|child| child.any(owner)),
            ONE => self.children().find_map(|child| child.overlap(tail, owner)),
            literal => self
                .literal(literal)
                .and_then(|child| child.overlap(tail, owner))
                .or_else(|| {
                    self.one
                        .as_deref()
                        .and_then(|child| child.overlap(tail, owner))
                }),
        }
    }

    /// Any entry of another owner at or below this node.
    fn any(&self, owner: &T) -> Option<&Entry<T>>
    where
        T: Eq,
    {
        foreign(self.end.as_ref(), owner)
            .or_else(|| foreign(self.rest.as_ref(), owner))
            .or_else(|| self.children().find_map(|child| child.any(owner)))
    }

    /// Puts `entry` in the slot for the rest of its pattern, and returns
    /// whether the slot was empty. The caller checked that a filled slot holds
    /// the same owner, which then keeps it.
    fn insert(&mut self, rest: Option<&str>, entry: Entry<T>) -> bool {
        let Some(rest) = rest else {
            return fill(&mut self.end, entry);
        };
        let (token, tail) = first_token(rest);
        let child = match token {
            REST => return fill(&mut self.rest, entry),
            ONE => self.one.get_or_insert_with(|| Box::new(Self::new())),
            literal => {
                let i = match self
                    .literals
                    .binary_search_by(|(key, _)| (**key).cmp(literal))
                {
                    Ok(i) => i,
                    Err(i) => {
                        self.literals.insert(i, (literal.into(), Self::new()));
                        i
                    }
                };
                &mut self.literals[i].1
            }
        };
        child.insert(tail, entry)
    }

    /// Removes every entry of `owner` at or below this node, prunes the
    /// children left empty, and returns how many entries it removed.
    fn remove(&mut self, owner: &T) -> usize
    where
        T: Eq,
    {
        let mut removed = usize::from(take_if(&mut self.end, owner))
            + usize::from(take_if(&mut self.rest, owner));
        self.literals.retain_mut(|(_, child)| {
            removed += child.remove(owner);
            !child.is_empty()
        });
        if let Some(child) = &mut self.one {
            removed += child.remove(owner);
            if child.is_empty() {
                self.one = None;
            }
        }
        removed
    }

    fn visit<'a>(&'a self, out: &mut Vec<(&'a Pattern, &'a T)>) {
        for entry in [&self.end, &self.rest].into_iter().flatten() {
            out.push((&entry.pattern, &entry.owner));
        }
        for child in self.children() {
            child.visit(out);
        }
    }
}

fn foreign<'a, T: Eq>(entry: Option<&'a Entry<T>>, owner: &T) -> Option<&'a Entry<T>> {
    entry.filter(|entry| entry.owner != *owner)
}

fn fill<T>(slot: &mut Option<Entry<T>>, entry: Entry<T>) -> bool {
    if slot.is_some() {
        return false;
    }
    *slot = Some(entry);
    true
}

fn take_if<T: Eq>(slot: &mut Option<Entry<T>>, owner: &T) -> bool {
    slot.take_if(|entry| entry.owner == *owner).is_some()
}

impl<T> SubjectIndex<T> {
    /// An index with no patterns.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            root: Node::new(),
            len: 0,
        }
    }

    /// How many patterns the index holds.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Whether the index holds no patterns.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The owner that captures `subject`, if any.
    ///
    /// The server rejects a publish to a subject no stream captures with
    /// `subject_not_captured` (code 27), so a message is never dropped
    /// silently (PLAN 3).
    #[must_use]
    pub fn capture(&self, subject: Subject<'_>) -> Option<&T> {
        self.root
            .capture(Some(subject.as_str()))
            .map(|entry| &entry.owner)
    }

    /// Every pattern with its owner, in an order that depends only on the
    /// patterns.
    #[must_use]
    pub fn patterns(&self) -> Vec<(&Pattern, &T)> {
        let mut out = Vec::with_capacity(self.len);
        self.root.visit(&mut out);
        out
    }
}

impl<T: Clone + Eq> SubjectIndex<T> {
    /// A pattern of another owner that `pattern` overlaps, if any.
    #[must_use]
    pub fn overlap(&self, pattern: &Pattern, owner: &T) -> Option<(&Pattern, &T)> {
        self.root
            .overlap(Some(pattern.as_str()), owner)
            .map(|entry| (&entry.pattern, &entry.owner))
    }

    /// Adds `patterns` to the ones `owner` captures, all or none.
    ///
    /// A pattern `owner` already has is kept once.
    ///
    /// # Errors
    ///
    /// [`Overlap`] for the first pattern that overlaps another owner's. The
    /// index is unchanged then.
    pub fn insert(&mut self, owner: T, patterns: &[Pattern]) -> Result<(), Overlap<T>> {
        self.check(&owner, patterns)?;
        self.add(owner, patterns);
        Ok(())
    }

    /// Makes `patterns` the only ones `owner` captures, all or none: what
    /// altering a stream's subjects does.
    ///
    /// # Errors
    ///
    /// [`Overlap`] for the first pattern that overlaps another owner's. The
    /// index is unchanged then.
    pub fn replace(&mut self, owner: T, patterns: &[Pattern]) -> Result<(), Overlap<T>> {
        self.check(&owner, patterns)?;
        self.remove(&owner);
        self.add(owner, patterns);
        Ok(())
    }

    /// Removes every pattern `owner` captures, and returns how many there were.
    pub fn remove(&mut self, owner: &T) -> usize {
        let removed = self.root.remove(owner);
        self.len -= removed;
        removed
    }

    fn check(&self, owner: &T, patterns: &[Pattern]) -> Result<(), Overlap<T>> {
        for pattern in patterns {
            if let Some((existing, other)) = self.overlap(pattern, owner) {
                return Err(Overlap {
                    pattern: pattern.clone(),
                    existing: existing.clone(),
                    owner: other.clone(),
                });
            }
        }
        Ok(())
    }

    fn add(&mut self, owner: T, patterns: &[Pattern]) {
        let Some((last, others)) = patterns.split_last() else {
            return;
        };
        for pattern in others {
            self.put(pattern, owner.clone());
        }
        self.put(last, owner);
    }

    fn put(&mut self, pattern: &Pattern, owner: T) {
        let entry = Entry {
            pattern: pattern.clone(),
            owner,
        };
        self.len += usize::from(self.root.insert(Some(pattern.as_str()), entry));
    }
}

impl<T> Default for SubjectIndex<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests;
